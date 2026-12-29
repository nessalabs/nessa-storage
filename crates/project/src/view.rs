use std::io;
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, Weak};

use crate::{Entry, MAX_ENTRIES, MAX_PAGED_ENTRIES, Snapshot, Tree, validate_path};

#[derive(Clone)]
pub enum ProjectRoot {
    Flat(Snapshot),
    Paged(Arc<dyn ProjectIndex>),
}

pub enum IndexPublish {
    Created(ProjectRoot),
    Occupied,
}

/// Retains index entries until the last guard is dropped.
pub trait IndexPin: Send + Sync {}

pub trait ProjectIndex: Send + Sync {
    fn revision(&self) -> u64;
    fn author(&self) -> &str;
    fn fingerprint(&self) -> [u8; 32];
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Looks up an exact key. Ancestor checks belong to the project view.
    fn get(&self, path: &str) -> io::Result<Option<Entry>>;

    /// Retains an exact entry and its ancestors when the index supports pins.
    fn pin(&self, _path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        Ok(None)
    }

    /// Returns up to the requested limit from the inclusive key. An empty
    /// result means exhaustion. The start key may contain a NUL.
    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree>;

    /// Uses an exclusive upper bound to limit traversal when supported.
    /// A returned window may include boundary entries at or beyond the end.
    fn scan_before(&self, start: &str, _end: &str, limit: usize) -> io::Result<Tree> {
        self.scan(start, limit)
    }

    /// Publishes a projection relative to this pinned root.
    fn publish(&self, base: &Tree, candidate: &Snapshot) -> io::Result<IndexPublish>;

    /// Compares the complete expected root to the observed revision.
    fn matches(
        &self,
        base: &Tree,
        candidate: &Snapshot,
        observed: &ProjectRoot,
    ) -> io::Result<bool>;
}

impl ProjectRoot {
    pub fn revision(&self) -> u64 {
        match self {
            Self::Flat(snapshot) => snapshot.revision,
            Self::Paged(index) => index.revision(),
        }
    }

    pub fn author(&self) -> &str {
        match self {
            Self::Flat(snapshot) => &snapshot.author,
            Self::Paged(index) => index.author(),
        }
    }

    pub fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        lookup(path, |key| match self {
            Self::Flat(snapshot) => Ok(snapshot.tree.get(key).cloned()),
            Self::Paged(index) => index.get(key),
        })
    }
}

#[derive(Clone)]
pub struct ProjectView {
    index: Option<Arc<dyn ProjectIndex>>,
    base: Arc<Tree>,
    local: Arc<Tree>,
}

pub(crate) struct VisibleDirectory {
    view: WeakProjectView,
    path: Arc<str>,
}

pub(crate) struct WeakProjectView {
    index: Option<Weak<dyn ProjectIndex>>,
    base: Weak<Tree>,
    local: Weak<Tree>,
}

#[derive(PartialEq, Eq)]
struct ViewIdentity {
    index: Option<*const ()>,
    base: *const Tree,
    local: *const Tree,
}

impl ViewIdentity {
    fn new(index: Option<*const dyn ProjectIndex>, base: *const Tree, local: *const Tree) -> Self {
        Self {
            index: index.map(|index| index.cast()),
            base,
            local,
        }
    }
}

impl WeakProjectView {
    pub(crate) fn matches(&self, view: &ProjectView) -> bool {
        ViewIdentity::new(
            self.index.as_ref().map(Weak::as_ptr),
            self.base.as_ptr(),
            self.local.as_ptr(),
        ) == view.identity()
    }
}

impl ProjectView {
    pub(crate) fn downgrade(&self) -> WeakProjectView {
        WeakProjectView {
            index: self.index.as_ref().map(Arc::downgrade),
            base: Arc::downgrade(&self.base),
            local: Arc::downgrade(&self.local),
        }
    }

    /// For a paged root, supply the original values for the projected paths
    /// and their current values. Include descendants affected by structural
    /// edits. Without an index, the local tree is the entire view.
    pub fn new(index: Option<Arc<dyn ProjectIndex>>, base: Arc<Tree>, local: Arc<Tree>) -> Self {
        Self { index, base, local }
    }

    pub fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        lookup(path, |key| self.entry(key))
    }

    pub(crate) fn resolve_metadata(
        &self,
        path: &Arc<str>,
        parent: Option<&VisibleDirectory>,
    ) -> io::Result<Option<(Entry, Option<VisibleDirectory>)>> {
        let entry = if parent.is_some_and(|parent| {
            !path.is_empty()
                && parent.view.matches(self)
                && &*parent.path == path.rsplit_once('/').map_or("", |(parent, _)| parent)
        }) {
            self.entry(path)?
        } else {
            self.get(path)?
        };
        Ok(entry.map(|entry| {
            let directory = matches!(entry, Entry::Directory).then(|| VisibleDirectory {
                view: self.downgrade(),
                path: path.clone(),
            });
            (entry, directory)
        }))
    }

    /// Retains metadata for an untouched path in the paged root.
    pub fn pin(&self, path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        validate_path(path).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        match &self.index {
            Some(index) if !self.local.contains_key(path) && !self.base.contains_key(path) => {
                index.pin(path)
            }
            _ => Ok(None),
        }
    }

    pub fn len(&self) -> usize {
        effective_len(self.index.as_deref(), self.base.len(), self.local.len())
    }

    pub fn capacity(&self) -> usize {
        if self.index.is_some() {
            MAX_PAGED_ENTRIES
        } else {
            MAX_ENTRIES
        }
    }

    pub fn same_snapshot(&self, other: &Self) -> bool {
        self.identity() == other.identity()
    }

    fn identity(&self) -> ViewIdentity {
        ViewIdentity::new(
            self.index.as_ref().map(Arc::as_ptr),
            Arc::as_ptr(&self.base),
            Arc::as_ptr(&self.local),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        self.scan_entries(start, None, limit)
    }

    pub(crate) fn scan_prefix(&self, start: &str, prefix: &str, limit: usize) -> io::Result<Tree> {
        self.scan_entries(start, directory_end(prefix).as_deref(), limit)
    }

    fn scan_entries(&self, start: &str, end: Option<&str>, limit: usize) -> io::Result<Tree> {
        let mut entries = Tree::new();
        let mut start = start.to_owned();
        let mut previous_parent = String::new();
        let mut parent_visible = true;
        while entries.len() < limit {
            let (window, next) = self.window(&start, end, limit - entries.len())?;
            for (path, entry) in window {
                let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
                if parent != previous_parent {
                    parent_visible = matches!(self.get(parent)?, Some(Entry::Directory));
                    previous_parent.clear();
                    previous_parent.push_str(parent);
                }
                if parent_visible {
                    entries.insert(path, entry);
                }
            }
            let Some(next) = next else {
                break;
            };
            start = next;
        }
        Ok(entries)
    }

    /// Lists immediate basenames in order after the exclusive basename.
    pub fn children(
        &self,
        dir: &str,
        after: Option<&str>,
        limit: usize,
    ) -> io::Result<Vec<(String, Entry)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        match self.get(dir)? {
            Some(Entry::Directory) => {}
            Some(Entry::File { .. }) => return Err(io::ErrorKind::NotADirectory.into()),
            None => return Err(io::ErrorKind::NotFound.into()),
        }

        let prefix = if dir.is_empty() {
            String::new()
        } else {
            format!("{dir}/")
        };
        let end = directory_end(&prefix);
        let mut start = prefix.clone();
        if let Some(name) = after {
            start.push_str(name);
            start = exclusive_start(start);
        }

        let mut entries = Vec::new();
        while entries.len() < limit {
            let (window, next) = self.window(&start, end.as_deref(), limit - entries.len())?;
            for (path, entry) in window {
                if path < start {
                    continue;
                }
                let Some(name) = path.strip_prefix(&prefix) else {
                    return Ok(entries);
                };
                if let Some((child, _)) = name.split_once('/') {
                    let past_separator = char::from(b'/' + 1);
                    start = format!("{prefix}{child}{past_separator}");
                } else {
                    entries.push((name.to_owned(), entry));
                }
            }
            let Some(next) = next else {
                break;
            };
            start = start.max(next);
        }
        Ok(entries)
    }

    fn entry(&self, path: &str) -> io::Result<Option<Entry>> {
        let local = self.local.get(path);
        match &self.index {
            Some(index) if local.is_none() && !self.base.contains_key(path) => index.get(path),
            _ => Ok(local.cloned()),
        }
    }

    fn window(
        &self,
        start: &str,
        end: Option<&str>,
        limit: usize,
    ) -> io::Result<(Tree, Option<String>)> {
        if end.is_some_and(|end| start >= end) {
            return Ok((Tree::new(), None));
        }
        let mut entries = match (&self.index, end) {
            (Some(index), Some(end)) => index.scan_before(start, end, limit)?,
            (Some(index), None) => index.scan(start, limit)?,
            (None, _) => Tree::new(),
        };
        let remote_last = entries.last_key_value().map(|(last, _)| last.clone());
        if entries.len() > limit
            || entries
                .first_key_value()
                .is_some_and(|(first, _)| first.as_str() < start)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid index scan window",
            ));
        }

        entries.retain(|path, _| {
            end.is_none_or(|end| path.as_str() < end) && !self.base.contains_key(path)
        });
        let end_reached = end
            .zip(remote_last.as_deref())
            .is_some_and(|(end, last)| last >= end);
        let local_end = match remote_last.as_deref() {
            Some(last) if !end_reached => Included(last),
            _ => end.map_or(Unbounded, Excluded),
        };
        let local = self.local.range::<str, _>((Included(start), local_end));
        entries.extend(
            local
                .take(limit)
                .map(|(path, entry)| (path.clone(), entry.clone())),
        );

        while entries.len() > limit {
            entries.pop_last();
        }
        let next = if entries.len() == limit {
            entries.last_key_value().map(|(last, _)| last.clone())
        } else {
            remote_last.filter(|_| !end_reached)
        };
        Ok((entries, next.map(exclusive_start)))
    }
}

pub(crate) fn effective_len(
    index: Option<&dyn ProjectIndex>,
    base_len: usize,
    local_len: usize,
) -> usize {
    index.map_or(0, |index| index.len().saturating_sub(base_len)) + local_len
}

fn directory_end(prefix: &str) -> Option<String> {
    let past_separator = char::from(b'/' + 1);
    prefix
        .strip_suffix('/')
        .map(|dir| format!("{dir}{past_separator}"))
}

pub(crate) fn exclusive_start(mut path: String) -> String {
    path.push('\0');
    path
}

fn lookup(
    path: &str,
    mut get: impl FnMut(&str) -> io::Result<Option<Entry>>,
) -> io::Result<Option<Entry>> {
    if path.is_empty() {
        return Ok(Some(Entry::Directory));
    }
    for (separator, _) in path.match_indices("/") {
        if !matches!(get(&path[..separator])?, Some(Entry::Directory)) {
            return Ok(None);
        }
    }
    get(path)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::local_blob;

    struct Pin;

    impl IndexPin for Pin {}

    struct Pages {
        entries: Tree,
        window: usize,
        scans: Mutex<Vec<String>>,
        pins: Mutex<Vec<String>>,
        fail_at: Option<String>,
        fail_get: Option<String>,
    }

    impl Pages {
        fn new(entries: Tree) -> Self {
            Self {
                entries,
                window: 1,
                scans: Mutex::default(),
                pins: Mutex::default(),
                fail_at: None,
                fail_get: None,
            }
        }
    }

    impl ProjectIndex for Pages {
        fn revision(&self) -> u64 {
            7
        }

        fn author(&self) -> &str {
            "alice"
        }

        fn fingerprint(&self) -> [u8; 32] {
            [7; 32]
        }

        fn len(&self) -> usize {
            self.entries.len()
        }

        fn get(&self, path: &str) -> io::Result<Option<Entry>> {
            if self.fail_get.as_deref() == Some(path) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Ok(self.entries.get(path).cloned())
        }

        fn pin(&self, path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
            self.pins.lock().unwrap().push(path.to_owned());
            Ok(self.entries.contains_key(path).then(|| Arc::new(Pin) as _))
        }

        fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
            self.scans.lock().unwrap().push(start.to_owned());
            if self.fail_at.as_deref() == Some(start) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Ok(self
                .entries
                .range::<str, _>((Included(start), Unbounded))
                .take(limit.min(self.window))
                .map(|(path, entry)| (path.clone(), entry.clone()))
                .collect())
        }

        fn publish(&self, _: &Tree, _: &Snapshot) -> io::Result<IndexPublish> {
            panic!("read-only fixture");
        }

        fn matches(&self, _: &Tree, _: &Snapshot, _: &ProjectRoot) -> io::Result<bool> {
            panic!("read-only fixture");
        }
    }

    fn directories(names: &[&str]) -> Tree {
        names
            .iter()
            .map(|name| (String::from(*name), Entry::Directory))
            .collect()
    }

    #[test]
    fn weak_view_identity_requires_all_components_without_retaining_them() {
        let index: Arc<dyn ProjectIndex> = Arc::new(Pages::new(Tree::new()));
        let base = Arc::new(Tree::new());
        let local = Arc::new(Tree::new());
        let view = ProjectView::new(Some(index.clone()), base.clone(), local.clone());
        let cached = view.downgrade();
        assert!(cached.matches(&view));
        assert!(!cached.matches(&ProjectView::new(
            Some(Arc::new(Pages::new(Tree::new()))),
            base.clone(),
            local.clone(),
        )));
        assert!(!cached.matches(&ProjectView::new(
            Some(index.clone()),
            Arc::default(),
            local.clone(),
        )));
        assert!(!cached.matches(&ProjectView::new(
            Some(index.clone()),
            base.clone(),
            Arc::default(),
        )));
        drop(view);
        assert_eq!(Arc::strong_count(&index), 1);
        assert_eq!(Arc::strong_count(&base), 1);
        assert_eq!(Arc::strong_count(&local), 1);
    }

    #[test]
    fn directory_proof_rejects_different_parents_and_views() {
        let index = Arc::new(Pages::new(directories(&[
            "dir",
            "dir/child",
            "dir/missing/child",
        ])));
        let view = ProjectView::new(Some(index.clone()), Arc::default(), Arc::default());
        let (_, proof) = view
            .resolve_metadata(&Arc::from("dir"), None)
            .unwrap()
            .unwrap();
        let proof = proof.unwrap();

        assert!(
            view.resolve_metadata(&Arc::from("dir/child"), Some(&proof))
                .unwrap()
                .is_some()
        );
        assert!(
            view.resolve_metadata(&Arc::from("dir/missing/child"), Some(&proof))
                .unwrap()
                .is_none()
        );
        let replaced =
            ProjectView::new(Some(index), Arc::new(directories(&["dir"])), Arc::default());
        assert!(
            replaced
                .resolve_metadata(&Arc::from("dir/child"), Some(&proof))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn spec_lazy_003_window() {
        let index = Arc::new(Pages::new(directories(&[
            "dir",
            "dir!",
            "dir/100",
            "dir/100/nested",
            "dir/200",
            "dir0",
            "z",
        ])));
        let view = ProjectView::new(Some(index.clone()), Arc::default(), Arc::default());
        assert_eq!(
            view.children("", Some("dir"), 2).unwrap(),
            [
                ("dir!".into(), Entry::Directory),
                ("dir0".into(), Entry::Directory)
            ]
        );
        assert_eq!(*index.scans.lock().unwrap(), ["dir\0", "dir!\0", "dir0"]);
        assert_eq!(
            view.children("dir", Some("100"), 2).unwrap(),
            [("200".into(), Entry::Directory)]
        );
        assert!(view.children("dir", Some("200"), 2).unwrap().is_empty());
    }

    #[test]
    fn spec_lazy_003_overlay() {
        let index = Arc::new(Pages::new(directories(&["a", "b", "d", "e", "t", "t/x"])));
        let replacement = Entry::File {
            blob: local_blob(b"changed".to_vec()),
            executable: false,
        };
        let original = directories(&["a", "b", "d", "t", "t/x"]);
        let mut local = directories(&["c", "z"]);
        local.insert("d".into(), replacement.clone());
        let view = ProjectView::new(Some(index.clone()), Arc::new(original), Arc::new(local));
        assert!(view.pin("a").unwrap().is_none());
        assert!(view.pin("d").unwrap().is_none());
        assert!(view.pin("z").unwrap().is_none());
        assert!(view.pin("e").unwrap().is_some());
        assert_eq!(
            view.pin("/e").err().unwrap().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(*index.pins.lock().unwrap(), ["e"]);
        let mut expected = directories(&["c", "e"]);
        expected.insert("d".into(), replacement.clone());
        assert_eq!(view.len(), 4);
        assert_eq!(view.get("d").unwrap(), Some(replacement));
        assert_eq!(view.get("t/x").unwrap(), None);
        assert_eq!(view.get("").unwrap(), Some(Entry::Directory));
        assert_eq!(view.scan("", 3).unwrap(), expected);
        assert_eq!(view.scan("e\0", 4).unwrap(), directories(&["z"]));
        assert_eq!(
            view.children("", Some("d"), 3).unwrap(),
            [
                ("e".into(), Entry::Directory),
                ("z".into(), Entry::Directory)
            ]
        );
    }

    #[test]
    fn scoped_scan_stops_at_first_outside_entry() {
        let mut index = Pages::new(directories(&["d", "d/file", "z/first", "z/later"]));
        index.window = 2;
        index.fail_at = Some("z/first\0".into());
        index.fail_get = Some("z".into());
        let index = Arc::new(index);
        let view = ProjectView::new(
            Some(index.clone()),
            Arc::new(directories(&["z/first"])),
            Arc::new(directories(&["d/pending"])),
        );
        assert_eq!(
            view.scan_prefix("d/", "d/", 16).unwrap(),
            directories(&["d/file", "d/pending"]),
        );
        assert_eq!(*index.scans.lock().unwrap(), ["d/"]);
        assert_eq!(
            view.scan("d/", 16).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }

    #[test]
    fn spec_lazy_003_failure() {
        let mut index = Pages::new(directories(&["a", "b"]));
        index.fail_at = Some("a\0".into());
        let view = ProjectView::new(
            Some(Arc::new(index)),
            Arc::new(directories(&["a"])),
            Arc::default(),
        );
        assert_eq!(
            view.scan("", 1).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            view.children("", None, 1).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }
}
