use std::collections::BTreeSet;
use std::io::{self, ErrorKind};
use std::sync::Arc;

use crate::merge_with_occupancy;
use crate::{
    Blob, Entry, MAX_ENTRIES, MAX_PAGED_ENTRIES, ProjectError, ProjectIndex, ProjectRoot,
    ProjectView, Snapshot, Tree, merge, validate_path, validate_tree,
};

use super::{State, StoredSnapshot, invalid_data, invalid_input, merge_error, prefer_stored};

const SCAN_WINDOW: usize = 256;

impl State {
    pub(super) fn seed<'a>(
        &mut self,
        paths: impl IntoIterator<Item = &'a str>,
        subtrees: &[&'a str],
    ) -> io::Result<()> {
        let Some(index) = &self.base.index else {
            return Ok(());
        };
        let mut names = BTreeSet::new();
        for name in paths.into_iter().chain(subtrees.iter().copied()) {
            validate_path(name).map_err(invalid_input)?;
            include_ancestors(&mut names, name);
            check_count(names.len())?;
        }
        let mut scanned = Tree::new();
        for subtree in outermost(subtrees.iter().copied()) {
            scan_descendants(index.as_ref(), subtree, |name, entry| {
                include_ancestors(&mut names, &name);
                check_count(names.len())?;
                scanned.insert(name, entry);
                Ok(())
            })?;
        }
        let mut fetched = Tree::new();
        for name in names {
            if self.base.tree.contains_key(&name)
                || self.local.contains_key(&name)
                || self
                    .attempt
                    .as_ref()
                    .is_some_and(|attempt| attempt.snapshot.tree.contains_key(&name))
            {
                continue;
            }
            let entry = match scanned.remove(&name) {
                Some(entry) => Some(entry),
                None => index.get(&name)?,
            };
            if let Some(entry) = entry {
                fetched.insert(name, entry);
            }
        }
        if fetched.is_empty() {
            return Ok(());
        }
        let mut base = (*self.base.tree).clone();
        base.extend(fetched.clone());
        let mut local = (*self.local).clone();
        local.extend(fetched.clone());
        validate_tree(&base).map_err(invalid_input)?;
        validate_tree(&local).map_err(invalid_input)?;
        if let Some(attempt) = &mut self.attempt {
            let snapshot = Arc::make_mut(&mut attempt.snapshot);
            snapshot.tree.extend(fetched);
            validate_tree(&snapshot.tree).map_err(invalid_input)?;
        }
        self.base = Arc::new(self.base.with_tree(base));
        self.local = Arc::new(local);
        self.check_projection(&self.local)
    }

    pub(super) fn check_projection(&self, local: &Tree) -> io::Result<()> {
        let Some(index) = &self.base.index else {
            return Ok(());
        };
        let attempt = self.attempt.as_ref().map(|attempt| &attempt.snapshot.tree);
        if index.len() < self.base.tree.len() {
            return Err(invalid_data("projection exceeds paged root size"));
        }
        let working_len = local.len().max(attempt.map_or(0, Tree::len));
        if crate::view::effective_len(Some(index.as_ref()), self.base.tree.len(), working_len)
            > MAX_PAGED_ENTRIES
        {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "paged project exceeds entry capacity",
            ));
        }
        if self.base.tree.len() + local.len() + attempt.map_or(0, Tree::len) > MAX_ENTRIES {
            let names: BTreeSet<_> = self
                .base
                .tree
                .keys()
                .chain(local.keys())
                .chain(attempt.into_iter().flat_map(Tree::keys))
                .collect();
            check_count(names.len())?;
        }
        Ok(())
    }

    pub(super) fn compact(&mut self) {
        if self.base.index.is_none() {
            return;
        }
        let versions = std::iter::once(self.local.as_ref())
            .chain(self.attempt.iter().map(|attempt| &attempt.snapshot.tree));
        let names = affected(&self.base.tree, versions);
        if self.base.tree.keys().any(|name| !names.contains(name)) {
            self.base = Arc::new(self.base.with_tree(select(&self.base.tree, &names)));
        }
        if self.local.keys().any(|name| !names.contains(name)) {
            Arc::make_mut(&mut self.local).retain(|name, _| names.contains(name));
        }
        if let Some(attempt) = &mut self.attempt
            && attempt
                .snapshot
                .tree
                .keys()
                .any(|name| !names.contains(name))
        {
            Arc::make_mut(&mut attempt.snapshot)
                .tree
                .retain(|name, _| names.contains(name));
        }
    }
}

pub(super) fn check_edit(
    state: &State,
    local: &Tree,
    paths: &[&str],
    subtrees: &[&str],
) -> io::Result<()> {
    let prefixes: Vec<_> = subtrees.iter().map(|name| format!("{name}/")).collect();
    for name in differences(&state.local, local) {
        let subtree =
            subtrees.contains(&name) || prefixes.iter().any(|prefix| name.starts_with(prefix));
        if !(subtree || paths.contains(&name)) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "edit changed an undeclared path",
            ));
        }
        if state.local.get(name) == Some(&Entry::Directory)
            && local.get(name) != Some(&Entry::Directory)
            && !subtree
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "directory edit requires subtree",
            ));
        }
    }
    Ok(())
}

pub(super) fn check_recovery(state: &State) -> io::Result<()> {
    let Some(index) = &state.base.index else {
        return Ok(());
    };
    for path in state.base.tree.keys().chain(state.local.keys()).chain(
        state
            .attempt
            .iter()
            .flat_map(|attempt| attempt.snapshot.tree.keys()),
    ) {
        let actual = index.get(path)?;
        let expected = state.base.tree.get(path);
        if !same_entry(expected, actual.as_ref()) {
            return Err(invalid_data(
                "pending projection differs from its paged root",
            ));
        }
    }
    state.check_projection(&state.local)?;
    let revisions = std::iter::once(state.local.as_ref())
        .chain(state.attempt.iter().map(|attempt| &attempt.snapshot.tree));
    for local in revisions {
        require_covered(&state.base, &state.base.tree, local).map_err(|error| {
            if error.kind() == ErrorKind::InvalidInput {
                invalid_data(error)
            } else {
                error
            }
        })?;
    }
    Ok(())
}

pub(super) fn accept(
    base: &StoredSnapshot,
    attempt: &Snapshot,
    root: ProjectRoot,
) -> io::Result<StoredSnapshot> {
    let accepted = StoredSnapshot::open(root)?;
    if base.index.is_none() && accepted.index.is_none() {
        return Ok(accepted);
    }

    let published = affected(&base.tree, [&attempt.tree]);
    let projected = collect(&accepted, &published)?;
    if published
        .iter()
        .any(|path| projected.get(path) != attempt.tree.get(path))
    {
        return Err(invalid_data(
            "published snapshot differs from attempted revision",
        ));
    }
    if accepted.index.is_some() {
        Ok(accepted.with_tree(projected))
    } else {
        Ok(accepted)
    }
}

pub(super) fn collect(base: &StoredSnapshot, names: &BTreeSet<String>) -> io::Result<Tree> {
    let Some(index) = &base.index else {
        return Ok(select(&base.tree, names));
    };
    let mut tree = Tree::new();
    for name in names {
        let entry = match base.tree.get(name) {
            Some(entry) => Some(entry.clone()),
            None => index.get(name)?,
        };
        if let Some(entry) = entry {
            tree.insert(name.clone(), entry);
        }
    }
    Ok(tree)
}

pub(super) fn affected<'a>(
    base: &Tree,
    versions: impl IntoIterator<Item = &'a Tree>,
) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    for tree in versions {
        for name in differences(base, tree) {
            include_ancestors(&mut names, name);
        }
    }
    names
}

pub(super) fn materialize(view: &ProjectView) -> io::Result<Tree> {
    check_count(view.len())?;
    let mut tree = Tree::new();
    let mut start = String::new();
    loop {
        let entries = view.scan(&start, SCAN_WINDOW)?;
        let Some((last, _)) = entries.last_key_value() else {
            validate_tree(&tree).map_err(invalid_data)?;
            return Ok(tree);
        };
        start = after(last);
        tree.extend(entries);
        check_count(tree.len())?;
    }
}

pub(super) fn matches_flat(candidate: &Snapshot, observed: &ProjectRoot) -> io::Result<bool> {
    match observed {
        ProjectRoot::Flat(snapshot) => Ok(candidate == snapshot),
        ProjectRoot::Paged(index) => {
            if candidate.revision != index.revision()
                || candidate.author != index.author()
                || candidate.tree.len() != index.len()
            {
                return Ok(false);
            }
            let view = ProjectView::new(Some(index.clone()), Arc::default(), Arc::default());
            Ok(candidate.tree == materialize(&view)?)
        }
    }
}

pub(super) fn rebase(
    old: &StoredSnapshot,
    original: &Tree,
    desired: &Tree,
    head: Arc<StoredSnapshot>,
    author: &str,
) -> io::Result<(Arc<StoredSnapshot>, Tree, Vec<String>)> {
    if original == desired {
        let local = (*head.tree).clone();
        return Ok((head, local, Vec::new()));
    }
    if old.index.is_none() && head.index.is_none() {
        let merged = merge(&old.tree, desired, &head.tree, author).map_err(invalid_input)?;
        return Ok((head, merged.tree, merged.conflicts));
    }

    let names = affected(original, [desired]);
    check_count(names.len())?;
    let origin = collect(old, &names)?;
    let mut local = apply_changes(original, desired, origin.clone());
    prefer_stored(&mut local, &old.tree, &old.parts);
    let remote = if head.index.is_some() {
        collect(&head, &names)?
    } else {
        (*head.tree).clone()
    };
    require_covered(&head, &origin, &local)?;
    let merged = merge_with_occupancy(&origin, &local, &remote, author, |name| {
        Ok(contains(old, name)? || contains(&head, name)?)
    })
    .map_err(merge_error)?;
    let base = if head.index.is_some() {
        Arc::new(head.with_tree(remote))
    } else {
        head
    };
    Ok((base, merged.tree, merged.conflicts))
}

fn contains(root: &StoredSnapshot, name: &str) -> io::Result<bool> {
    if root.tree.contains_key(name) {
        return Ok(true);
    }
    match &root.index {
        Some(index) => index.get(name).map(|entry| entry.is_some()),
        None => Ok(false),
    }
}

fn require_covered(root: &StoredSnapshot, original: &Tree, local: &Tree) -> io::Result<()> {
    let Some(index) = &root.index else {
        return Ok(());
    };
    let removed = original
        .iter()
        .filter(|(name, entry)| {
            **entry == Entry::Directory && local.get(*name) != Some(&Entry::Directory)
        })
        .map(|(name, _)| name.as_str());
    for name in outermost(removed) {
        scan_descendants(index.as_ref(), name, |descendant, _| {
            if original.contains_key(&descendant) {
                Ok(())
            } else {
                Err(invalid_input(ProjectError::StructuralConflict(descendant)))
            }
        })?;
    }
    Ok(())
}

fn scan_descendants(
    index: &dyn ProjectIndex,
    directory: &str,
    mut visit: impl FnMut(String, Entry) -> io::Result<()>,
) -> io::Result<()> {
    let prefix = format!("{directory}/");
    let mut start = prefix.clone();
    loop {
        let entries = index.scan(&start, SCAN_WINDOW)?;
        if entries.is_empty() {
            return Ok(());
        }
        if entries.len() > SCAN_WINDOW
            || entries
                .first_key_value()
                .is_some_and(|(first, _)| *first < start)
        {
            return Err(invalid_data("invalid index scan window"));
        }
        for (name, entry) in entries {
            if !name.starts_with(&prefix) {
                return Ok(());
            }
            start = after(&name);
            visit(name, entry)?;
        }
    }
}

fn outermost<'a>(names: impl IntoIterator<Item = &'a str>) -> Vec<&'a str> {
    let names: BTreeSet<_> = names.into_iter().collect();
    names
        .iter()
        .copied()
        .filter(|name| {
            !name
                .match_indices('/')
                .any(|(split, _)| names.contains(&name[..split]))
        })
        .collect()
}

fn after(name: &str) -> String {
    let mut cursor = name.to_owned();
    cursor.push('\0');
    cursor
}

fn check_count(count: usize) -> io::Result<()> {
    if count > MAX_ENTRIES {
        Err(io::Error::new(
            ErrorKind::StorageFull,
            ProjectError::TooManyEntries,
        ))
    } else {
        Ok(())
    }
}

pub(super) fn apply_changes(original: &Tree, desired: &Tree, mut local: Tree) -> Tree {
    for name in differences(original, desired) {
        match desired.get(name) {
            Some(entry) => {
                local.insert(name.to_owned(), entry.clone());
            }
            None => {
                local.remove(name);
            }
        }
    }
    local
}

fn differences<'a>(base: &'a Tree, local: &'a Tree) -> impl Iterator<Item = &'a str> {
    base.iter()
        .filter(|(name, entry)| local.get(*name) != Some(*entry))
        .map(|(name, _)| name.as_str())
        .chain(
            local
                .keys()
                .filter(|name| !base.contains_key(*name))
                .map(String::as_str),
        )
}

fn include_ancestors(names: &mut BTreeSet<String>, path: &str) {
    names.insert(path.to_owned());
    for (split, _) in path.match_indices('/') {
        names.insert(path[..split].to_owned());
    }
}

fn select(tree: &Tree, names: &BTreeSet<String>) -> Tree {
    names
        .iter()
        .filter_map(|name| tree.get(name).map(|entry| (name.clone(), entry.clone())))
        .collect()
}

fn same_entry(expected: Option<&Entry>, actual: Option<&Entry>) -> bool {
    match (expected, actual) {
        (Some(Entry::File { blob: left, executable: left_mode }),
         Some(Entry::File { blob: right, executable: right_mode })) => {
            left_mode == right_mode
                && left.parts().len() == right.parts().len()
                && left.parts().iter().zip(right.parts()).all(|(left, right)| {
                    matches!((left, right), (Blob::Stored(left), Blob::Stored(right)) if left == right)
                })
        }
        _ => expected == actual,
    }
}
