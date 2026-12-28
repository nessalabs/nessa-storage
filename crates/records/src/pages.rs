use super::{
    Blob, Entry, LayoutLimit, MAX_CHUNKS, MAX_ENTRIES, MAX_INDEX_BYTES, MAX_PATH_BYTES,
    MAX_PENDING_BYTES, Snapshot, TRAILER_BYTES, Tree, WireEntry, WireTree, check_snapshot, decode,
    decode_entry, decode_snapshot, digest, encode, hex_digest, index_trailer, invalid_data,
    invalid_input, pack_revision, read_entries_bounded, read_index, revision_span, validate_tree,
    write_metadata,
};
use nessa_storage_project::{MAX_PAGED_ENTRIES, validate_path};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io;
use std::sync::Arc;

mod splice;
pub use splice::{matches_spliced_revision, splice_revision};

const FLAT_ENTRY_LIMIT: usize = 512;
const MIN_PAGE_ENTRIES: usize = 16;
const MAX_PAGE_ENTRIES: usize = 256;
const MAX_HISTORICAL_SOURCES: usize = 16;
pub const MAX_PAGE_BYTES: usize = 1024 * 1024;
const MAX_METADATA_BYTES: usize = 384 * 1024 * 1024;
const MAX_PAGED_CHUNKS: usize = 262_144;
const MAX_PAGES: usize =
    MAX_PAGED_ENTRIES / MIN_PAGE_ENTRIES + 2 * MAX_METADATA_BYTES / (MAX_PAGE_BYTES - 2) + 2;
pub const MAX_ROOT_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_RECORD_BYTES: usize =
    MAX_PENDING_BYTES + MAX_METADATA_BYTES + MAX_ROOT_BYTES + TRAILER_BYTES;
const PAGED_TRAILER_BIT: u64 = 1 << 63;

#[derive(Debug)]
pub enum RevisionIndex {
    Flat(Snapshot),
    Paged(PageRoot),
}

#[derive(Clone, Debug)]
pub struct PageRoot(WireRoot, [u8; 32]);

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WireRoot {
    revision: u64,
    author: String,
    payload_size: u64,
    entries: usize,
    chunks: usize,
    metadata_bytes: u64,
    #[serde(deserialize_with = "read_descriptors")]
    pages: Vec<PageDescriptor>,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PageDescriptor {
    first: String,
    last: String,
    entries: usize,
    chunks: usize,
    revision: u64,
    offset: u64,
    size: u64,
    #[serde(with = "hex_digest")]
    digest: [u8; 32],
}

impl PageDescriptor {
    pub fn first(&self) -> &str {
        &self.first
    }

    pub fn last(&self) -> &str {
        &self.last
    }

    pub fn entry_count(&self) -> usize {
        self.entries
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.first.capacity() + self.last.capacity()
    }
}

#[derive(Clone, Debug)]
pub struct DecodedPage {
    descriptor: PageDescriptor,
    entries: Arc<[(String, Entry)]>,
    retained_bytes: usize,
}

impl DecodedPage {
    pub fn entries(&self) -> &[(String, Entry)] {
        &self.entries
    }

    pub fn descriptor(&self) -> &PageDescriptor {
        &self.descriptor
    }

    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }
}

impl PageRoot {
    pub fn author(&self) -> &str {
        &self.0.author
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        self.1
    }

    pub fn len(&self) -> usize {
        self.0.entries
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn check_materializable(&self) -> io::Result<()> {
        if self.len() > MAX_ENTRIES || self.0.chunks > MAX_CHUNKS {
            return Err(invalid_data("project root exceeds full tree limits"));
        }
        Ok(())
    }

    pub fn revision(&self) -> u64 {
        self.0.revision
    }

    pub fn payload_size(&self) -> u64 {
        self.0.payload_size
    }

    pub fn pages(&self) -> &[PageDescriptor] {
        &self.0.pages
    }

    fn page_starting_at(&self, first: &str) -> Option<&PageDescriptor> {
        let pages = self.pages();
        pages
            .binary_search_by(|page| page.first.as_str().cmp(first))
            .ok()
            .map(|index| &pages[index])
    }

    pub fn contains_local_page(&self, descriptor: &PageDescriptor) -> bool {
        descriptor.revision == self.revision()
            && self.page_starting_at(&descriptor.first) == Some(descriptor)
    }

    pub fn decode_page(
        &self,
        descriptor: &PageDescriptor,
        bytes: &[u8],
    ) -> io::Result<DecodedPage> {
        self.page_source(descriptor)?.decode(bytes)
    }

    pub fn page_source(&self, descriptor: &PageDescriptor) -> io::Result<PageSource> {
        if !self.contains_local_page(descriptor) {
            return Err(invalid_data("project page is not local to its source root"));
        }
        Ok(PageSource {
            descriptor: descriptor.clone(),
            payload_size: self.payload_size(),
        })
    }

    /// Reconstructs this revision from verified pages in descriptor order.
    pub fn assemble(&self, pages: impl IntoIterator<Item = DecodedPage>) -> io::Result<Snapshot> {
        self.check_materializable()?;
        let mut pages = pages.into_iter();
        let mut tree = Tree::new();
        for expected in self.pages() {
            let page = pages
                .next()
                .filter(|page| expected == page.descriptor())
                .ok_or_else(|| invalid_data("missing or unexpected project page"))?;
            for (path, entry) in page.entries.iter() {
                if tree.insert(path.clone(), entry.clone()).is_some() {
                    return Err(invalid_data("duplicate project path"));
                }
            }
        }
        if pages.next().is_some() || tree.len() != self.0.entries {
            return Err(invalid_data(
                "project pages have an unexpected entry or page count",
            ));
        }
        validate_tree(&tree).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        Ok(Snapshot {
            revision: self.revision(),
            author: self.0.author.clone(),
            tree,
        })
    }
}

#[derive(Clone, Debug)]
pub struct PageSource {
    descriptor: PageDescriptor,
    payload_size: u64,
}

impl PageSource {
    pub fn decode(&self, bytes: &[u8]) -> io::Result<DecodedPage> {
        let descriptor = &self.descriptor;
        if bytes.len() as u64 != descriptor.size || digest(bytes) != descriptor.digest {
            return Err(invalid_data("project page length or digest mismatch"));
        }

        #[derive(Deserialize)]
        struct WirePage(
            #[serde(deserialize_with = "read_entries_bounded::<MAX_PAGE_ENTRIES, _>")] WireTree,
        );

        let WirePage(wire) = serde_json::from_slice(bytes)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
        if wire.len() != descriptor.entries
            || wire.first().map(|entry| &entry.0) != Some(&descriptor.first)
            || wire.last().map(|entry| &entry.0) != Some(&descriptor.last)
            || wire.windows(2).any(|pair| pair[0].0 >= pair[1].0)
            || wire
                .iter()
                .map(|entry| chunk_count(&entry.1))
                .sum::<usize>()
                != descriptor.chunks
        {
            return Err(invalid_data("project page differs from its descriptor"));
        }

        let mut entries = Vec::with_capacity(wire.len());
        let mut retained_bytes = size_of::<DecodedPage>()
            + descriptor.retained_bytes()
            + arc_allocation::<(String, Entry)>(wire.len());
        for (path, entry) in wire {
            validate_path(&path)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            let entry = decode_entry(entry, |span| {
                revision_span(span, descriptor.revision, self.payload_size)
            })?;
            retained_bytes += path.capacity();
            if let Entry::File {
                blob: Blob::Chunks { parts, .. },
                ..
            } = &entry
            {
                retained_bytes += arc_allocation::<Blob>(parts.len());
            }
            entries.push((path, entry));
        }
        Ok(DecodedPage {
            descriptor: descriptor.clone(),
            entries: entries.into(),
            retained_bytes,
        })
    }
}

fn arc_allocation<T>(length: usize) -> usize {
    2 * size_of::<usize>() + length * size_of::<T>()
}

pub fn index_size(tail: &[u8]) -> io::Result<usize> {
    read_trailer(tail).map(|(size, _)| size)
}

pub fn is_paged(tail: &[u8]) -> io::Result<bool> {
    read_trailer(tail).map(|(_, paged)| paged)
}

fn read_trailer(tail: &[u8]) -> io::Result<(usize, bool)> {
    let trailer = index_trailer(tail)?;
    let paged = trailer & PAGED_TRAILER_BIT != 0;
    let length = trailer & !PAGED_TRAILER_BIT;
    let limit = if paged {
        MAX_ROOT_BYTES
    } else {
        MAX_INDEX_BYTES
    };
    if length == 0 || length > limit as u64 {
        return Err(invalid_data("invalid project index length"));
    }
    Ok((length as usize + TRAILER_BYTES, paged))
}

pub fn decode_revision(tail: &[u8], object_size: u64, revision: u64) -> io::Result<RevisionIndex> {
    let (size, paged) = read_trailer(tail)?;
    if !paged {
        return decode(tail, object_size, revision).map(RevisionIndex::Flat);
    }
    if revision == 0 || object_size > MAX_RECORD_BYTES as u64 || object_size < tail.len() as u64 {
        return Err(invalid_data("invalid revision record size or number"));
    }
    let root_start = object_size
        .checked_sub(size as u64)
        .ok_or_else(|| invalid_data("project root exceeds record size"))?;
    let root: WireRoot = read_index(tail, size)?;
    if root.revision != revision {
        return Err(invalid_data("revision record number mismatch"));
    }
    check_root(&root, root_start, io::ErrorKind::InvalidData)?;
    let root_bytes = &tail[tail.len() - size..tail.len() - TRAILER_BYTES];
    Ok(RevisionIndex::Paged(PageRoot(root, digest(root_bytes))))
}

fn check_root(root: &WireRoot, root_start: u64, kind: io::ErrorKind) -> io::Result<()> {
    let invalid = |message: &'static str| io::Error::new(kind, message);
    let limit = |message| io::Error::new(kind, LayoutLimit(message));
    check_snapshot(root.revision, &root.author, false, false).map_err(invalid)?;
    if root.metadata_bytes > MAX_METADATA_BYTES as u64 || root.pages.len() > MAX_PAGES {
        return Err(limit("project root exceeds metadata limits"));
    }
    if root.payload_size > MAX_PENDING_BYTES as u64
        || root.payload_size > root_start
        || root.entries > MAX_PAGED_ENTRIES
        || root.chunks > MAX_PAGED_CHUNKS
        || (root.pages.is_empty() && root.payload_size != 0)
    {
        return Err(invalid("project root exceeds structural limits"));
    }

    let mut entries = 0;
    let mut chunks = 0;
    let mut metadata_bytes = 0;
    let mut next_offset = root.payload_size;
    let mut previous_last = None;
    let mut sources = BTreeSet::new();
    for page in &root.pages {
        if !(1..=MAX_PAGE_ENTRIES).contains(&page.entries)
            || page.chunks > MAX_CHUNKS
            || !(1..=MAX_PAGE_BYTES as u64).contains(&page.size)
            || !(1..=root.revision).contains(&page.revision)
            || validate_path(&page.first).is_err()
            || validate_path(&page.last).is_err()
            || (page.entries == 1 && page.first != page.last)
            || (page.entries > 1 && page.first >= page.last)
            || previous_last.is_some_and(|last| last >= page.first.as_str())
        {
            return Err(invalid("project page descriptor exceeds structural limits"));
        }
        let end = page
            .offset
            .checked_add(page.size)
            .ok_or_else(|| invalid("project page offset overflows"))?;
        if end > (MAX_PENDING_BYTES + MAX_METADATA_BYTES) as u64 {
            return Err(limit("project page lies outside the metadata budget"));
        }
        if page.revision == root.revision {
            if page.offset != next_offset {
                return Err(invalid(
                    "project pages do not cover local metadata in order",
                ));
            }
            next_offset = end;
        } else if sources.insert(page.revision) && sources.len() > MAX_HISTORICAL_SOURCES {
            return Err(invalid(
                "project root references too many historical page sources",
            ));
        }
        entries += page.entries;
        chunks += page.chunks;
        metadata_bytes += page.size;
        if entries > root.entries || chunks > root.chunks || metadata_bytes > root.metadata_bytes {
            return Err(invalid("project page totals exceed the root totals"));
        }
        previous_last = Some(page.last.as_str());
    }
    if entries != root.entries
        || chunks != root.chunks
        || metadata_bytes != root.metadata_bytes
        || next_offset != root_start
    {
        return Err(invalid(
            "project root totals or local metadata range do not match",
        ));
    }
    Ok(())
}

fn read_descriptors<'a, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<Vec<PageDescriptor>, D::Error> {
    struct Descriptors;

    impl<'a> serde::de::Visitor<'a> for Descriptors {
        type Value = Vec<PageDescriptor>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "a list of up to {MAX_PAGES} project pages")
        }

        fn visit_seq<A: serde::de::SeqAccess<'a>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut descriptors = Vec::new();
            while let Some(descriptor) = seq.next_element::<PageDescriptor>()? {
                if descriptors.len() == MAX_PAGES {
                    return Err(serde::de::Error::invalid_length(
                        descriptors.len() + 1,
                        &self,
                    ));
                }
                if descriptor.first.len() > MAX_PATH_BYTES || descriptor.last.len() > MAX_PATH_BYTES
                {
                    return Err(serde::de::Error::custom(
                        "project page path exceeds size limit",
                    ));
                }
                descriptors.push(descriptor);
            }
            Ok(descriptors)
        }
    }
    deserializer.deserialize_seq(Descriptors)
}

/// Encodes a revision with an optional root from confirmed storage in the same project.
pub fn encode_revision(
    snapshot: &Snapshot,
    previous: Option<&PageRoot>,
) -> io::Result<(Vec<u8>, Snapshot, Option<PageRoot>)> {
    if snapshot.tree.len() <= FLAT_ENTRY_LIMIT {
        let (bytes, snapshot) = encode(snapshot)?;
        return Ok((bytes, snapshot, None));
    }
    let previous = previous.filter(|root| root.revision() < snapshot.revision);
    let (mut pack, index) = pack_revision(snapshot)?;
    let payload_size = pack.data.len() as u64;
    let mut pages = pack_pages(&index.entries, snapshot.revision, &mut pack.data, previous)?;
    consolidate_sources(
        &mut pages,
        snapshot.revision,
        &mut pack.data,
        payload_size as usize,
        |page, data| {
            let start = index
                .entries
                .partition_point(|(path, _)| path.as_str() < page.first());
            let end = start + page.entries;
            write_metadata(data, &index.entries[start..end], MAX_PAGE_BYTES)
        },
    )?;
    let root = append_root(&mut pack.data, snapshot, payload_size, pages)?;
    let normalized = decode_snapshot(index, false, |span| Ok(Blob::Stored(span)))?;
    Ok((pack.data, normalized, Some(root)))
}

fn append_root(
    data: &mut Vec<u8>,
    snapshot: &Snapshot,
    payload_size: u64,
    pages: Vec<PageDescriptor>,
) -> io::Result<PageRoot> {
    let root = WireRoot {
        revision: snapshot.revision,
        author: snapshot.author.clone(),
        payload_size,
        entries: pages.iter().map(|page| page.entries).sum(),
        chunks: pages.iter().map(|page| page.chunks).sum(),
        metadata_bytes: pages.iter().map(|page| page.size).sum(),
        pages,
    };
    let root_start = data.len();
    check_root(&root, root_start as u64, io::ErrorKind::InvalidInput)?;
    write_metadata(data, &root, MAX_ROOT_BYTES)?;
    let root_bytes = &data[root_start..];
    let size = root_bytes.len() as u64 | PAGED_TRAILER_BIT;
    let fingerprint = digest(root_bytes);
    data.extend_from_slice(&size.to_le_bytes());
    Ok(PageRoot(root, fingerprint))
}

fn pack_pages(
    entries: &WireTree,
    revision: u64,
    data: &mut Vec<u8>,
    previous: Option<&PageRoot>,
) -> io::Result<Vec<PageDescriptor>> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let mut pages = Vec::new();
    let mut page = vec![b'['];
    let mut entry_bytes = Vec::new();
    let mut start = 0;
    for (index, entry) in entries.iter().enumerate() {
        entry_bytes.clear();
        write_metadata(&mut entry_bytes, entry, MAX_PAGE_BYTES - 2)?;
        let len = index - start;
        let anchored = len >= MIN_PAGE_ENTRIES && digest(entry.0.as_bytes())[0] < 2;
        if len > 0
            && (anchored
                || len == MAX_PAGE_ENTRIES
                || page.len() + entry_bytes.len() + 2 > MAX_PAGE_BYTES)
        {
            pages.push(pack_page(
                &entries[start..index],
                &mut page,
                revision,
                data,
                previous,
            ));
            page.truncate(1);
            start = index;
        }
        if index > start {
            page.push(b',');
        }
        page.extend_from_slice(&entry_bytes);
    }
    pages.push(pack_page(
        &entries[start..],
        &mut page,
        revision,
        data,
        previous,
    ));
    Ok(pages)
}

fn consolidate_sources(
    pages: &mut [PageDescriptor],
    revision: u64,
    data: &mut Vec<u8>,
    payload_size: usize,
    mut relocate_page: impl FnMut(&PageDescriptor, &mut Vec<u8>) -> io::Result<()>,
) -> io::Result<()> {
    let mut sources = BTreeMap::<_, u64>::new();
    for page in pages.iter().filter(|page| page.revision < revision) {
        *sources.entry(page.revision).or_default() += page.size;
    }
    if sources.len() <= MAX_HISTORICAL_SOURCES {
        return Ok(());
    }
    let mut sources: Vec<_> = sources.into_iter().collect();
    sources.sort_unstable_by_key(|&(origin, bytes)| (bytes, origin));
    let (relocate, bytes) = sources[0];
    let (next_origin, next_bytes) = sources[1];
    let also_relocate = (bytes > MAX_PAGE_BYTES as u64 && next_bytes <= bytes.saturating_mul(2))
        .then_some(next_origin);

    let local_metadata = data.split_off(payload_size);
    for page in pages {
        let offset = data.len();
        if page.revision == revision {
            let old = page.offset as usize - payload_size;
            data.extend_from_slice(&local_metadata[old..old + page.size as usize]);
            page.offset = offset as u64;
        } else if page.revision == relocate || Some(page.revision) == also_relocate {
            relocate_page(page, data)?;
            let packed = &data[offset..];
            page.revision = revision;
            page.offset = offset as u64;
            page.size = packed.len() as u64;
            page.digest = digest(packed);
        }
    }
    Ok(())
}

fn pack_page(
    entries: &[(String, WireEntry)],
    page: &mut Vec<u8>,
    revision: u64,
    data: &mut Vec<u8>,
    previous: Option<&PageRoot>,
) -> PageDescriptor {
    page.push(b']');
    let first = &entries[0].0;
    let last = &entries[entries.len() - 1].0;
    let chunks = entries.iter().map(|entry| chunk_count(&entry.1)).sum();
    let size = page.len() as u64;
    let hash = digest(page);
    if let Some(old) = previous.and_then(|root| root.page_starting_at(first))
        && &old.last == last
        && old.entries == entries.len()
        && old.chunks == chunks
        && old.size == size
        && old.digest == hash
    {
        return old.clone();
    }

    let offset = data.len() as u64;
    data.extend_from_slice(page);
    PageDescriptor {
        first: first.clone(),
        last: last.clone(),
        entries: entries.len(),
        chunks,
        revision,
        offset,
        size,
        digest: hash,
    }
}

fn chunk_count(entry: &WireEntry) -> usize {
    match entry {
        WireEntry::Chunks { spans, .. } => spans.len(),
        _ => 0,
    }
}

#[cfg(test)]
mod tests;
