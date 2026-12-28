use super::super::{
    Entry, LayoutLimit, MAX_PENDING_BYTES, Pack, Snapshot, Tree, encode_tree, preceding_span,
    same_entry, validate_tree,
};
use super::{
    DecodedPage, MAX_PAGE_BYTES, PageDescriptor, PageRoot, append_root, check_snapshot,
    consolidate_sources, invalid_data, invalid_input, pack_pages, write_metadata,
};
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry as MapEntry};
use std::io;

struct Edit<'a> {
    path: &'a str,
    before: Option<&'a Entry>,
    after: Option<&'a Entry>,
}

pub(super) enum PayloadOrder {
    SmallFilesFirst,
    Path,
}

/// Encodes a paged revision from a projection of the paths affected by an edit.
///
/// Both projections include their paths' ancestors. A path present only in the
/// base is removed. The loader must verify the origin of each requested page.
pub fn splice_revision(
    previous: &PageRoot,
    base: &Tree,
    snapshot: &Snapshot,
    load: impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<(Vec<u8>, PageRoot)> {
    splice(
        previous,
        base,
        snapshot,
        PayloadOrder::SmallFilesFirst,
        load,
    )
}

/// Checks the observed root against the complete splice using each publication layout.
pub fn matches_spliced_revision(
    previous: &PageRoot,
    base: &Tree,
    snapshot: &Snapshot,
    observed: [u8; 32],
    mut load: impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<bool> {
    matches_layouts(observed, |order| {
        let (_, root) = splice(previous, base, snapshot, order, &mut load)?;
        Ok(root.fingerprint())
    })
}

pub(super) fn matches_layouts(
    observed: [u8; 32],
    mut expected: impl FnMut(PayloadOrder) -> io::Result<[u8; 32]>,
) -> io::Result<bool> {
    let current_limit = match expected(PayloadOrder::SmallFilesFirst) {
        Ok(fingerprint) if fingerprint == observed => return Ok(true),
        Ok(_) => None,
        Err(error) if is_layout_limit(&error) => Some(error),
        Err(error) => return Err(error),
    };
    match expected(PayloadOrder::Path) {
        Ok(fingerprint) if fingerprint == observed => Ok(true),
        Ok(_) => current_limit.map_or(Ok(false), Err),
        Err(error) if is_layout_limit(&error) => Err(current_limit.unwrap_or(error)),
        Err(error) => Err(error),
    }
}

fn is_layout_limit(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::InvalidInput
        && error
            .get_ref()
            .is_some_and(|cause| cause.is::<LayoutLimit>())
}

pub(super) fn splice(
    previous: &PageRoot,
    base: &Tree,
    snapshot: &Snapshot,
    order: PayloadOrder,
    mut load: impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<(Vec<u8>, PageRoot)> {
    let revision = snapshot.revision;
    if previous.revision().checked_add(1) != Some(revision) {
        return Err(invalid_input(
            "project patch revision does not follow its base",
        ));
    }
    check_snapshot(revision, &snapshot.author, false, false).map_err(invalid_input)?;
    for tree in [base, &snapshot.tree] {
        validate_tree(tree).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    }

    let changes = changes(previous.pages(), base, &snapshot.tree);
    let mut pack = Pack::new(MAX_PENDING_BYTES);
    if let PayloadOrder::SmallFilesFirst = order {
        let entries = changes.values().flatten().filter_map(|edit| edit.after);
        pack.prioritize_small_files(revision, entries)?;
    }
    let mut metadata = Vec::new();
    let mut pages = Vec::with_capacity(previous.pages().len());
    let mut removed_directories = Vec::new();
    let mut required_directories = BTreeSet::new();
    for (index, previous_page) in previous
        .pages()
        .iter()
        .map(Some)
        .enumerate()
        .chain(previous.is_empty().then_some((0, None)))
    {
        let Some(edits) = changes.get(&index) else {
            pages.extend(previous_page.cloned());
            continue;
        };
        let mut entries = previous_page
            .map(|page| checked_page(page, &mut load))
            .transpose()?
            .map_or_else(Tree::new, |page| page.entries().iter().cloned().collect());
        for edit in edits {
            if edit.before == Some(&Entry::Directory) && edit.after != Some(&Entry::Directory) {
                removed_directories.push(edit.path);
            }
            if edit.after.is_some() {
                let mut path = edit.path;
                while let Some((parent, _)) = path.rsplit_once('/') {
                    if !required_directories.insert(parent) {
                        break;
                    }
                    path = parent;
                }
            }
            apply_edit(&mut entries, edit)?;
        }
        let wire = encode_tree(&entries, |blob| pack.revision_span(blob, revision))?;
        pages.extend(pack_pages(&wire, revision, &mut metadata, Some(previous))?);
    }

    let payload_size = pack.data.len();
    pack.data.append(&mut metadata);
    for page in pages.iter_mut().filter(|page| page.revision == revision) {
        page.offset += payload_size as u64;
    }
    consolidate_sources(
        &mut pages,
        revision,
        &mut pack.data,
        payload_size,
        |descriptor, data| {
            let decoded = checked_page(descriptor, &mut load)?;
            let entries = decoded.entries().iter().cloned().collect();
            let wire = encode_tree(&entries, |blob| preceding_span(blob, revision))?;
            write_metadata(data, &wire, MAX_PAGE_BYTES)
        },
    )?;
    let root = append_root(&mut pack.data, snapshot, payload_size as u64, pages)?;
    check_required_directories(&root, &pack.data, required_directories, &mut load)?;
    for directory in removed_directories {
        check_removed_directory(&root, &pack.data, directory, &mut load)?;
    }
    Ok((pack.data, root))
}

fn changes<'a>(
    pages: &[PageDescriptor],
    base: &'a Tree,
    next: &'a Tree,
) -> BTreeMap<usize, Vec<Edit<'a>>> {
    let mut changes = BTreeMap::<_, Vec<_>>::new();
    let mut previous = base.iter().peekable();
    let mut add = |edit: Edit<'a>| {
        let index = pages
            .partition_point(|page| page.first() <= edit.path)
            .saturating_sub(1);
        changes.entry(index).or_default().push(edit);
    };

    for (path, entry) in next {
        while let Some((removed, entry)) = previous.next_if(|(removed, _)| *removed < path) {
            add(Edit {
                path: removed,
                before: Some(entry),
                after: None,
            });
        }
        let before = previous
            .next_if(|(previous_path, _)| *previous_path == path)
            .map(|(_, entry)| entry);
        if !before.is_some_and(|before| same_entry(before, entry)) {
            add(Edit {
                path,
                before,
                after: Some(entry),
            });
        }
    }
    for (path, entry) in previous {
        add(Edit {
            path,
            before: Some(entry),
            after: None,
        });
    }
    changes
}

fn checked_page(
    descriptor: &PageDescriptor,
    load: &mut impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<DecodedPage> {
    let page = load(descriptor)?;
    if page.descriptor() != descriptor {
        return Err(invalid_data(
            "loaded page differs from the requested descriptor",
        ));
    }
    Ok(page)
}

fn apply_edit(entries: &mut Tree, edit: &Edit<'_>) -> io::Result<()> {
    let entry = entries.entry(edit.path.to_owned());
    let mismatch = || invalid_input("project patch base differs from its source page");
    match (entry, edit.before, edit.after) {
        (MapEntry::Vacant(slot), None, Some(after)) => {
            slot.insert(after.clone());
        }
        (MapEntry::Occupied(mut slot), Some(before), Some(after))
            if same_entry(slot.get(), before) =>
        {
            slot.insert(after.clone());
        }
        (MapEntry::Occupied(slot), Some(before), None) if same_entry(slot.get(), before) => {
            slot.remove();
        }
        _ => return Err(mismatch()),
    }
    Ok(())
}

fn check_required_directories(
    root: &PageRoot,
    data: &[u8],
    directories: BTreeSet<&str>,
    load: &mut impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<()> {
    let mut loaded = None;
    for directory in directories {
        let missing = || invalid_input("project patch depends on a missing directory");
        let pages = root.pages();
        let index = pages.partition_point(|page| page.last() < directory);
        let descriptor = pages
            .get(index)
            .filter(|page| page.first() <= directory)
            .ok_or_else(missing)?;
        if loaded
            .as_ref()
            .is_none_or(|page: &DecodedPage| page.descriptor() != descriptor)
        {
            loaded = Some(result_page(root, data, descriptor, load)?);
        }
        let entries = loaded.as_ref().expect("directory page loaded").entries();
        let index = entries
            .binary_search_by(|(path, _)| path.as_str().cmp(directory))
            .map_err(|_| missing())?;
        if entries[index].1 != Entry::Directory {
            return Err(missing());
        }
    }
    Ok(())
}

fn result_page(
    root: &PageRoot,
    data: &[u8],
    descriptor: &PageDescriptor,
    load: &mut impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<DecodedPage> {
    if descriptor.revision == root.revision() {
        let offset = descriptor.offset as usize;
        root.decode_page(descriptor, &data[offset..offset + descriptor.size as usize])
    } else {
        checked_page(descriptor, load)
    }
}

fn check_removed_directory(
    root: &PageRoot,
    data: &[u8],
    directory: &str,
    load: &mut impl FnMut(&PageDescriptor) -> io::Result<DecodedPage>,
) -> io::Result<()> {
    let prefix = format!("{directory}/");
    let pages = root.pages();
    let start = pages.partition_point(|page| page.last() < prefix.as_str());
    let Some(descriptor) = pages.get(start) else {
        return Ok(());
    };
    let orphan = || invalid_input("project patch leaves descendants of a removed directory");
    if descriptor.first() >= prefix.as_str() {
        return if descriptor.first().starts_with(&prefix) {
            Err(orphan())
        } else {
            Ok(())
        };
    }
    if descriptor.last().starts_with(&prefix) {
        return Err(orphan());
    }
    let page = result_page(root, data, descriptor, load)?;
    let entries = page.entries();
    let first = entries.partition_point(|(path, _)| path < &prefix);
    if entries
        .get(first)
        .is_some_and(|(path, _)| path.starts_with(&prefix))
    {
        return Err(orphan());
    }
    Ok(())
}
