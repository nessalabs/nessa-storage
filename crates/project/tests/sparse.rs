use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use nessa_storage_project::{
    Blob, Entry, IndexPin, IndexPublish, Journal, MAX_ENTRIES, MAX_PAGED_ENTRIES, Pending,
    ProjectError, ProjectIndex, ProjectRoot, Publish, Snapshot, Span, Store, Tree, Workspace,
    digest, local_blob,
};

const WAIT: Duration = Duration::from_secs(5);

#[path = "sparse/coordinated.rs"]
mod coordinated;

#[derive(Default)]
struct JournalFixture {
    pending: Mutex<Option<Pending>>,
    saves: AtomicUsize,
}

impl Journal for JournalFixture {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        *self.pending.lock().unwrap() = Some(pending.clone());
        self.saves.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        *self.pending.lock().unwrap() = None;
        Ok(())
    }
}

#[derive(Default)]
struct PagedStore {
    history: Mutex<History>,
    publish_action: Mutex<Option<PublishAction>>,
    lookup_gate: Mutex<Option<LookupGate>>,
    unavailable_revision: Mutex<Option<u64>>,
    unavailable_path: Mutex<Option<String>>,
    reported_len: AtomicUsize,
    pins: Arc<Mutex<PinCounts>>,
    scans: Mutex<Vec<String>>,
    matches: Mutex<Vec<bool>>,
}

#[derive(Default)]
struct History {
    revisions: BTreeMap<u64, Arc<Root>>,
    contents: BTreeMap<Span, Arc<[u8]>>,
}

struct Root {
    snapshot: Snapshot,
    fingerprint: [u8; 32],
}

struct Index {
    store: Arc<PagedStore>,
    root: Arc<Root>,
}

type PinCounts = BTreeMap<(u64, String), usize>;

struct MetadataPin {
    pins: Arc<Mutex<PinCounts>>,
    entry: (u64, String),
}

impl IndexPin for MetadataPin {}

impl Drop for MetadataPin {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().unwrap();
        let count = pins.get_mut(&self.entry).unwrap();
        *count -= 1;
        if *count == 0 {
            pins.remove(&self.entry);
        }
    }
}

enum PublishAction {
    Block {
        started: SyncSender<()>,
        resume: Receiver<()>,
        lose_reply: bool,
    },
    LoseReply,
}

struct LookupGate {
    revision: u64,
    path: &'static str,
    started: SyncSender<()>,
    resume: Receiver<io::Result<()>>,
}

impl Root {
    fn new(snapshot: Snapshot) -> Self {
        let fingerprint = digest(format!("{snapshot:?}").as_bytes());
        Self {
            snapshot,
            fingerprint,
        }
    }
}

impl PagedStore {
    fn pause_lookup(
        &self,
        revision: u64,
        path: &'static str,
    ) -> (Receiver<()>, SyncSender<io::Result<()>>) {
        let (started, waiting) = sync_channel(1);
        let (resume, paused) = sync_channel(1);
        *self.lookup_gate.lock().unwrap() = Some(LookupGate {
            revision,
            path,
            started,
            resume: paused,
        });
        (waiting, resume)
    }

    fn advance(&self, author: &str, change: impl FnOnce(&mut Tree)) {
        let mut history = self.history.lock().unwrap();
        let mut snapshot = history
            .revisions
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, root)| root.snapshot.clone());
        snapshot.revision += 1;
        snapshot.author = author.into();
        change(&mut snapshot.tree);
        history.insert(snapshot);
    }

    fn root(&self, revision: u64) -> Arc<Root> {
        self.history.lock().unwrap().revisions[&revision].clone()
    }

    fn latest_revision(&self) -> u64 {
        *self
            .history
            .lock()
            .unwrap()
            .revisions
            .last_key_value()
            .unwrap()
            .0
    }
}

impl History {
    fn insert(&mut self, mut snapshot: Snapshot) -> Arc<Root> {
        self.contents.extend(materialize(&mut snapshot));
        let revision = snapshot.revision;
        let root = Arc::new(Root::new(snapshot));
        assert!(self.revisions.insert(revision, root.clone()).is_none());
        root
    }
}

fn materialize(snapshot: &mut Snapshot) -> BTreeMap<Span, Arc<[u8]>> {
    let mut contents = BTreeMap::new();
    let mut offset = 0;
    for entry in snapshot.tree.values_mut() {
        if let Entry::File {
            blob: blob @ Blob::Local { .. },
            ..
        } = entry
        {
            let Blob::Local { data, digest } = blob else {
                unreachable!()
            };
            let span = Span {
                revision: snapshot.revision,
                offset,
                size: data.len() as u64,
                digest: *digest,
            };
            contents.insert(span, data.clone());
            offset += span.size;
            *blob = Blob::Stored(span);
        }
    }
    contents
}

impl Index {
    fn patched(&self, base: &Tree, candidate: &Snapshot) -> Snapshot {
        assert_eq!(candidate.revision, self.revision() + 1);
        assert!(base.len().max(candidate.tree.len()) <= MAX_ENTRIES);
        let mut tree = self.root.snapshot.tree.clone();
        for (path, entry) in base {
            assert_eq!(tree.get(path), Some(entry), "{path}");
            if !candidate.tree.contains_key(path) {
                tree.remove(path);
            }
        }
        for (path, entry) in &candidate.tree {
            assert_eq!(self.root.snapshot.tree.get(path), base.get(path), "{path}");
            tree.insert(path.clone(), entry.clone());
        }
        Snapshot {
            revision: candidate.revision,
            author: candidate.author.clone(),
            tree,
        }
    }
}

impl ProjectIndex for Index {
    fn revision(&self) -> u64 {
        self.root.snapshot.revision
    }

    fn author(&self) -> &str {
        &self.root.snapshot.author
    }

    fn fingerprint(&self) -> [u8; 32] {
        self.root.fingerprint
    }

    fn len(&self) -> usize {
        let reported = self.store.reported_len.load(Ordering::Relaxed);
        if reported == 0 {
            self.root.snapshot.tree.len()
        } else {
            reported
        }
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        let gate = {
            let mut gate = self.store.lookup_gate.lock().unwrap();
            if gate
                .as_ref()
                .is_some_and(|request| request.revision == self.revision() && request.path == path)
            {
                gate.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.started.send(()).unwrap();
            gate.resume.recv_timeout(WAIT * 2).unwrap()?;
        }
        if self.store.unavailable_path.lock().unwrap().as_deref() == Some(path)
            && !self
                .store
                .pins
                .lock()
                .unwrap()
                .contains_key(&(self.revision(), path.to_owned()))
        {
            return Err(io::Error::new(ErrorKind::TimedOut, "lookup unavailable"));
        }
        Ok(self.root.snapshot.tree.get(path).cloned())
    }

    fn pin(&self, path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        if self.get(path)?.is_none() {
            return Ok(None);
        }
        let entry = (self.revision(), path.to_owned());
        *self
            .store
            .pins
            .lock()
            .unwrap()
            .entry(entry.clone())
            .or_default() += 1;
        Ok(Some(Arc::new(MetadataPin {
            pins: self.store.pins.clone(),
            entry,
        })))
    }

    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        self.store.scans.lock().unwrap().push(start.to_owned());
        Ok(self
            .root
            .snapshot
            .tree
            .range(start.to_owned()..)
            .take(limit.min(2))
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect())
    }

    fn publish(&self, base: &Tree, candidate: &Snapshot) -> io::Result<IndexPublish> {
        let action = self.store.publish_action.lock().unwrap().take();
        let lost = match action {
            Some(PublishAction::Block {
                started,
                resume,
                lose_reply,
            }) => {
                started.send(()).unwrap();
                resume.recv_timeout(WAIT).unwrap();
                lose_reply
            }
            Some(PublishAction::LoseReply) => {
                *self.store.unavailable_revision.lock().unwrap() = Some(candidate.revision);
                true
            }
            None => false,
        };
        let timeout = || io::Error::new(ErrorKind::TimedOut, "lost publish reply");
        let mut history = self.store.history.lock().unwrap();
        if history.revisions.contains_key(&candidate.revision) {
            return if lost {
                Err(timeout())
            } else {
                Ok(IndexPublish::Occupied)
            };
        }
        let root = history.insert(self.patched(base, candidate));
        if lost {
            return Err(timeout());
        }
        Ok(IndexPublish::Created(ProjectRoot::Paged(Arc::new(Self {
            store: self.store.clone(),
            root,
        }))))
    }

    fn matches(
        &self,
        base: &Tree,
        candidate: &Snapshot,
        observed: &ProjectRoot,
    ) -> io::Result<bool> {
        let mut expected = self.patched(base, candidate);
        materialize(&mut expected);
        let matches = match observed {
            ProjectRoot::Paged(index) => Root::new(expected).fingerprint == index.fingerprint(),
            ProjectRoot::Flat(_) => false,
        };
        self.store.matches.lock().unwrap().push(matches);
        Ok(matches)
    }
}

impl Store for PagedStore {
    fn latest(&self) -> io::Result<Snapshot> {
        panic!("latest must open a paged index")
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        panic!("history must open a paged index")
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("publication must use a paged index")
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        if revision.is_some() && revision == *self.unavailable_revision.lock().unwrap() {
            return Err(io::Error::other("revision unavailable"));
        }
        let history = self.history.lock().unwrap();
        let root = match revision {
            Some(revision) => history.revisions.get(&revision),
            None => history.revisions.last_key_value().map(|(_, root)| root),
        };
        Ok(root.map(|root| {
            ProjectRoot::Paged(Arc::new(Index {
                store: self.clone(),
                root: root.clone(),
            }))
        }))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.history
            .lock()
            .unwrap()
            .contents
            .get(&span)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "missing span"))
    }
}

fn fixture() -> (Arc<PagedStore>, Arc<JournalFixture>) {
    let store = Arc::new(PagedStore::default());
    store.advance("seed", |tree| {
        tree.insert("dir".into(), Entry::Directory);
        tree.insert("dir/main".into(), file(b"original"));
        tree.insert("dir/second".into(), file(b"other"));
        tree.insert("keep".into(), file(b"untouched"));
    });
    (store, Arc::default())
}

fn open(store: &Arc<PagedStore>, journal: &Arc<JournalFixture>) -> Workspace {
    Workspace::open(store.clone(), journal.clone(), "alice".into()).unwrap()
}

fn file(bytes: &[u8]) -> Entry {
    Entry::File {
        blob: local_blob(bytes.to_vec()),
        executable: false,
    }
}

fn save(workspace: &Workspace, path: &str, bytes: &[u8]) {
    workspace
        .edit_paths(&[path], &[], |tree| {
            tree.insert(path.into(), file(bytes));
            Ok(())
        })
        .unwrap();
}

fn assert_file(workspace: &Workspace, path: &str, expected: &[u8]) {
    let Some(Entry::File { blob, .. }) = workspace.view().get(path).unwrap() else {
        panic!("expected file at {path}");
    };
    assert_eq!(&*workspace.read(&blob).unwrap(), expected, "{path}");
}

fn assert_untouched(store: &PagedStore, workspace: &Workspace, revision: u64) {
    assert_file(workspace, "keep", b"untouched");
    let first = store.root(1);
    let latest = store.root(revision);
    let Entry::File {
        blob: Blob::Stored(original),
        ..
    } = first.snapshot.tree["keep"]
    else {
        panic!("fixture did not materialize untouched file");
    };
    let Entry::File {
        blob: Blob::Stored(after),
        ..
    } = latest.snapshot.tree["keep"]
    else {
        panic!("publication did not retain untouched file");
    };
    assert_eq!(original, after);
}

#[test]
fn spec_lazy_004_sparse() {
    let store = Arc::new(PagedStore::default());
    let journal = Arc::new(JournalFixture::default());
    store.advance("seed", |tree| {
        tree.insert("dir".into(), Entry::Directory);
        tree.insert("dir/main".into(), file(b"original"));
        tree.insert("dir/second".into(), file(b"other"));
        tree.insert("keep".into(), file(b"untouched"));
        tree.extend(
            (0..MAX_ENTRIES).map(|number| (format!("unused-{number:05}"), Entry::Directory)),
        );
    });
    let workspace = open(&store, &journal);
    let original = workspace.view().get("dir/main").unwrap().unwrap();
    assert_eq!(workspace.view().len(), MAX_ENTRIES + 4);
    let base = Tree::from([
        ("dir".into(), Entry::Directory),
        ("dir/main".into(), original),
    ]);
    let mut first = base.clone();
    first.insert("dir/main".into(), file(b"first"));
    let mut second = first.clone();
    second.insert("dir/main".into(), file(b"second"));
    let staged = workspace
        .stage_group(&[(base.clone(), first.clone()), (first, second.clone())])
        .unwrap()
        .into_iter()
        .collect::<io::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(staged, [Vec::<String>::new(), Vec::new()]);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.sparse_base, Some(store.root(1).fingerprint));
    assert_eq!(pending.base.tree, base);
    assert_eq!(pending.local, second);
    assert!(pending.attempt.is_none());
    assert!(store.scans.lock().unwrap().is_empty());

    assert_eq!(workspace.sync().unwrap(), 2);
    assert_file(&workspace, "dir/main", b"second");
    assert_file(&workspace, "dir/second", b"other");
    assert_untouched(&store, &workspace, 2);
    assert_eq!(workspace.view().len(), MAX_ENTRIES + 4);
    assert!(store.scans.lock().unwrap().is_empty());
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_lazy_004_collision() {
    let (store, journal) = fixture();
    let workspace = open(&store, &journal);
    save(&workspace, "dir/main", b"ours");
    let previous = workspace.view();
    store.advance("peer", |tree| {
        tree.insert("dir/main".into(), file(b"theirs"));
        tree.insert("dir/main.conflict-alice".into(), file(b"occupied"));
        tree.insert("dir/main.conflict-alice-2".into(), Entry::Directory);
        tree.insert("dir/main.conflict-alice-2/only".into(), file(b"child"));
    });

    let mut conflicts = Vec::new();
    assert_eq!(
        workspace
            .sync_reporting_conflicts(|paths| conflicts.extend_from_slice(paths))
            .unwrap(),
        3
    );
    assert_eq!(conflicts, ["dir/main.conflict-alice-3"]);
    assert_file(&workspace, "dir/main", b"theirs");
    assert_file(&workspace, "dir/main.conflict-alice", b"occupied");
    assert_file(&workspace, "dir/main.conflict-alice-2/only", b"child");
    assert_file(&workspace, "dir/main.conflict-alice-3", b"ours");
    assert_eq!(previous.get("dir/main").unwrap(), Some(file(b"ours")));
    assert_eq!(previous.get("dir/main.conflict-alice").unwrap(), None);
    assert_untouched(&store, &workspace, 3);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn peer_child_change_prevents_partial_directory_delete_or_rename() {
    for (rename, peer_child) in [(false, "dir/new"), (true, "dir/main")] {
        let (store, journal) = fixture();
        let workspace = open(&store, &journal);
        workspace
            .edit_paths(&["dir", "moved"], &["dir", "moved"], |tree| {
                let original = std::mem::take(tree);
                for (path, entry) in original {
                    if rename {
                        tree.insert(path.replacen("dir", "moved", 1), entry);
                    }
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(workspace.view().get("dir").unwrap(), None);
        store.advance("peer", |tree| {
            tree.insert(peer_child.into(), file(b"remote work"));
        });
        let error = workspace.sync().unwrap_err();
        assert!(matches!(
            error
                .get_ref()
                .and_then(|cause| cause.downcast_ref::<ProjectError>()),
            Some(ProjectError::StructuralConflict(_))
        ));
        assert_eq!(store.latest_revision(), 2);
        assert_eq!(
            store.root(2).snapshot.tree[peer_child],
            file(b"remote work")
        );
        assert!(!store.root(2).snapshot.tree.contains_key("moved"));
        let pending = journal.load().unwrap().unwrap();
        assert_eq!(pending.sparse_base, Some(store.root(1).fingerprint));
        assert_eq!(pending.base.tree.len(), 3);
        assert_eq!(pending.local.len(), if rename { 3 } else { 0 });
        assert_eq!(workspace.view().get("dir").unwrap(), None);
        assert_file(&workspace, "keep", b"untouched");
        assert!(workspace.dirty());
    }
}

#[test]
fn local_delete_does_not_restore_a_concurrently_replaced_ancestor() {
    let (store, journal) = fixture();
    let workspace = open(&store, &journal);
    workspace
        .edit_paths(&["dir/main"], &[], |tree| {
            tree.remove("dir/main");
            Ok(())
        })
        .unwrap();
    store.advance("peer", |tree| {
        tree.remove("dir/main");
        tree.remove("dir/second");
        tree.insert("dir".into(), file(b"replacement"));
    });

    assert_eq!(workspace.sync().unwrap(), 2);
    assert_file(&workspace, "dir", b"replacement");
    assert_eq!(workspace.view().get("dir/main").unwrap(), None);
    assert_untouched(&store, &workspace, 2);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_lazy_004_overlap() {
    let (store, journal) = fixture();
    let workspace = Arc::new(open(&store, &journal));
    save(&workspace, "dir/main", b"first");
    save(&workspace, "dir/second", b"temporary");

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.publish_action.lock().unwrap() = Some(PublishAction::Block {
        started,
        resume: paused,
        lose_reply: false,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(WAIT).unwrap();
    let attempt = journal.load().unwrap().unwrap().attempt.unwrap();
    assert_eq!(attempt.revision, 2);
    assert_eq!(attempt.tree["dir/main"], file(b"first"));
    save(&workspace, "dir/main", b"later");
    save(&workspace, "dir/second", b"other");
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.attempt, Some(attempt));
    assert_eq!(pending.local["dir/main"], file(b"later"));

    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 2);
    let accepted = store.root(2);
    assert_eq!(accepted.snapshot.tree["dir/main"], file(b"first"));
    assert_eq!(accepted.snapshot.tree["dir/second"], file(b"temporary"));
    assert_file(&workspace, "dir/main", b"later");
    assert_file(&workspace, "dir/second", b"other");
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 2);
    assert_eq!(pending.sparse_base, Some(accepted.fingerprint));
    assert!(pending.attempt.is_none());
    assert!(workspace.dirty());

    assert_eq!(workspace.sync().unwrap(), 3);
    assert_file(&workspace, "dir/main", b"later");
    assert_file(&workspace, "dir/second", b"other");
    assert_untouched(&store, &workspace, 3);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_lazy_004_restart() {
    let (store, journal) = fixture();
    {
        let workspace = open(&store, &journal);
        save(&workspace, "dir/main", b"captured");
        *store.publish_action.lock().unwrap() = Some(PublishAction::LoseReply);
        assert_eq!(workspace.sync().unwrap_err().kind(), ErrorKind::TimedOut);
        save(&workspace, "dir/main", b"later");
        let pending = journal.load().unwrap().unwrap();
        assert_eq!(pending.sparse_base, Some(store.root(1).fingerprint));
        assert_eq!(pending.attempt.unwrap().tree["dir/main"], file(b"captured"));
    }
    store.advance("peer", |tree| {
        tree.insert("dir/new".into(), file(b"peer"));
    });

    let workspace = open(&store, &journal);
    assert_eq!(workspace.revision(), 1);
    assert_file(&workspace, "dir/main", b"later");
    assert_eq!(workspace.view().get("dir/new").unwrap(), None);
    *store.unavailable_revision.lock().unwrap() = None;

    let mut conflicts = Vec::new();
    assert_eq!(
        workspace
            .sync_reporting_conflicts(|paths| conflicts.extend_from_slice(paths))
            .unwrap(),
        4
    );
    assert!(conflicts.is_empty());
    assert_eq!(*store.matches.lock().unwrap(), [true]);
    assert_file(&workspace, "dir/main", b"later");
    assert_file(&workspace, "dir/new", b"peer");
    assert_file(&workspace, "dir/second", b"other");
    assert_untouched(&store, &workspace, 4);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn same_author_and_edited_paths_do_not_prove_a_lost_put_succeeded() {
    let (store, journal) = fixture();
    let workspace = Arc::new(open(&store, &journal));
    save(&workspace, "dir/main", b"first");

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.publish_action.lock().unwrap() = Some(PublishAction::Block {
        started,
        resume: paused,
        lose_reply: true,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(WAIT).unwrap();
    store.advance("alice", |tree| {
        tree.insert("dir/main".into(), file(b"first"));
        tree.insert("dir/new".into(), file(b"peer"));
    });
    save(&workspace, "dir/main", b"later");
    resume.send(()).unwrap();

    assert_eq!(syncing.join().unwrap().unwrap(), 3);
    assert_eq!(*store.matches.lock().unwrap(), [false]);
    assert_file(&workspace, "dir/main", b"first");
    assert_file(&workspace, "dir/main.conflict-alice", b"later");
    assert_file(&workspace, "dir/new", b"peer");
    assert_untouched(&store, &workspace, 3);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_lazy_004_wrong_base() {
    let (store, journal) = fixture();
    {
        let workspace = open(&store, &journal);
        save(&workspace, "dir/main", b"durable");
    }
    let pending = journal.load().unwrap().unwrap();
    let mut wrong = store.root(1).snapshot.clone();
    wrong.tree.insert("unrelated".into(), Entry::Directory);
    store
        .history
        .lock()
        .unwrap()
        .revisions
        .insert(1, Arc::new(Root::new(wrong)));
    let error = Workspace::open(store.clone(), journal.clone(), "alice".into())
        .err()
        .expect("recovery must enforce the entire root identity");
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(journal.load().unwrap(), Some(pending));
    assert_eq!(store.latest_revision(), 1);
}

#[test]
fn paged_entry_capacity_refuses_new_paths_and_credits_deletions() {
    let (store, journal) = fixture();
    store
        .reported_len
        .store(MAX_PAGED_ENTRIES, Ordering::Relaxed);
    let workspace = open(&store, &journal);
    assert_eq!(workspace.view().len(), MAX_PAGED_ENTRIES);

    let desired = Tree::from([("new".into(), file(b"new"))]);
    let errors = [
        workspace.reserve_file("new", false).unwrap_err(),
        workspace.stage(&Tree::new(), &desired).unwrap_err(),
        workspace
            .edit_paths(&["new"], &[], |tree| {
                tree.extend(desired);
                Ok(())
            })
            .unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.kind(), ErrorKind::StorageFull);
    }
    assert!(journal.load().unwrap().is_none());
    assert_eq!(workspace.view().get("new").unwrap(), None);
    assert_eq!(workspace.view().len(), MAX_PAGED_ENTRIES);

    workspace
        .edit_paths(&["dir/second"], &[], |tree| {
            tree.remove("dir/second");
            Ok(())
        })
        .unwrap();
    assert_eq!(workspace.view().len(), MAX_PAGED_ENTRIES - 1);
    workspace.reserve_file("new", false).unwrap();
    workspace.ensure_journaled().unwrap();
    drop(workspace);

    let recovered = open(&store, &journal);
    assert_eq!(recovered.view().len(), MAX_PAGED_ENTRIES);
    assert_eq!(recovered.view().get("dir/second").unwrap(), None);
    assert_file(&recovered, "new", b"");
    assert_file(&recovered, "keep", b"untouched");
}

#[test]
fn conflict_lookup_failure_and_occupied_names_do_not_grow_projection() {
    let (store, journal) = fixture();
    store.advance("peer", |tree| {
        tree.insert("dir/main.conflict-alice".into(), Entry::Directory);
        tree.extend((2..=MAX_ENTRIES + 1).map(|number| {
            (
                format!("dir/main.conflict-alice-{number}"),
                Entry::Directory,
            )
        }));
    });
    let workspace = open(&store, &journal);
    let original = workspace.view().get("dir/main").unwrap().unwrap();
    save(&workspace, "dir/main", b"current");
    let base = Tree::from([
        ("dir".into(), Entry::Directory),
        ("dir/main".into(), original),
    ]);
    let mut desired = base.clone();
    desired.insert("dir/main".into(), file(b"stale draft"));
    let before = journal.load().unwrap().unwrap();
    let conflict = format!("dir/main.conflict-alice-{}", MAX_ENTRIES + 2);
    *store.unavailable_path.lock().unwrap() = Some(conflict.clone());

    assert_eq!(
        workspace.stage(&base, &desired).unwrap_err().kind(),
        ErrorKind::TimedOut
    );
    assert_eq!(journal.load().unwrap(), Some(before));
    assert_file(&workspace, "dir/main", b"current");

    *store.unavailable_path.lock().unwrap() = None;
    assert_eq!(
        workspace.stage(&base, &desired).unwrap(),
        std::slice::from_ref(&conflict)
    );
    assert_file(&workspace, &conflict, b"stale draft");
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.tree, base);
    assert_eq!(
        pending.local.keys().map(String::as_str).collect::<Vec<_>>(),
        ["dir", "dir/main", conflict.as_str()]
    );
    assert!(store.scans.lock().unwrap().is_empty());
}

#[test]
fn writable_path_keeps_adopted_metadata_until_last_close() {
    let (store, journal) = fixture();
    let workspace = open(&store, &journal);
    let original = workspace.view();
    let original_entry = original.get("keep").unwrap().unwrap();
    let first = workspace.pin(&original, "keep").unwrap().unwrap();
    let second = workspace.pin(&original, "keep").unwrap().unwrap();
    assert_eq!(
        *store.pins.lock().unwrap(),
        BTreeMap::from([((1, "keep".to_owned()), 1)])
    );

    store.advance("peer", |tree| {
        tree.insert("dir/second".into(), file(b"published elsewhere"));
    });
    assert_eq!(workspace.sync().unwrap(), 2);
    assert_eq!(
        *store.pins.lock().unwrap(),
        BTreeMap::from([((2, "keep".to_owned()), 1)])
    );

    *store.unavailable_path.lock().unwrap() = Some("keep".into());
    let base = Tree::from([("keep".to_owned(), original_entry)]);
    let desired = Tree::from([("keep".to_owned(), file(b"durable close"))]);
    workspace.stage(&base, &desired).unwrap();
    assert_eq!(journal.load().unwrap().unwrap().local, desired);
    drop(first);
    assert_eq!(store.pins.lock().unwrap().len(), 1);
    drop(second);
    assert!(store.pins.lock().unwrap().is_empty());
}

#[test]
fn pin_refresh_failure_keeps_attempt_and_previous_root() {
    let (store, journal) = fixture();
    let workspace = open(&store, &journal);
    let _pin = workspace.pin(&workspace.view(), "keep").unwrap().unwrap();
    save(&workspace, "dir/main", b"draft");
    *store.unavailable_path.lock().unwrap() = Some("keep".into());
    assert_eq!(workspace.sync().unwrap_err().kind(), ErrorKind::TimedOut);
    assert_eq!(store.latest_revision(), 2);
    assert_eq!(workspace.revision(), 1);
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.attempt.unwrap().revision, 2);
    assert_file(&workspace, "keep", b"untouched");
    assert_eq!(
        *store.pins.lock().unwrap(),
        BTreeMap::from([((1, "keep".to_owned()), 1)])
    );

    *store.unavailable_path.lock().unwrap() = None;
    assert_eq!(workspace.sync().unwrap(), 2);
    assert!(journal.load().unwrap().is_none());
    assert_eq!(
        *store.pins.lock().unwrap(),
        BTreeMap::from([((2, "keep".to_owned()), 1)])
    );
}
