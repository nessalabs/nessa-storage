use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, Journal, MAX_CHUNKS, MAX_FILE_BYTES, MAX_PENDING_BYTES,
    MAX_WHOLE_BYTES, Pending, ProjectError, Publish, Snapshot, Span, Store, Tree, Workspace,
    chunks_blob, local_blob,
};

#[derive(Default)]
struct MemoryJournal {
    pending: Mutex<Option<Pending>>,
    unavailable: AtomicBool,
    saves: AtomicUsize,
    clears: AtomicUsize,
}

impl Journal for MemoryJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(io::Error::other("journal unavailable"));
        }
        *self.pending.lock().unwrap() = Some(pending.clone());
        self.saves.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        if self.unavailable.load(Ordering::SeqCst) {
            return Err(io::Error::other("journal unavailable"));
        }
        *self.pending.lock().unwrap() = None;
        self.clears.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[derive(Default)]
struct MemoryStore {
    history: Mutex<History>,
    outcome: Mutex<Option<NextPublish>>,
    next_probe: Mutex<Option<ProbeGate>>,
    latest_calls: AtomicUsize,
    competing: AtomicBool,
    revisions_unavailable: AtomicBool,
    queries: Mutex<Vec<u64>>,
}

#[derive(Default)]
struct History {
    snapshots: BTreeMap<u64, Snapshot>,
    contents: BTreeMap<Span, Arc<[u8]>>,
}

struct ProbeGate {
    started: SyncSender<()>,
    resume: Receiver<()>,
}

enum NextPublish {
    Fail,
    LostReply {
        advance_head: bool,
        hide_revisions: bool,
    },
    Block {
        started: SyncSender<()>,
        resume: Receiver<()>,
    },
}

impl History {
    fn insert(&mut self, candidate: &Snapshot) -> Snapshot {
        let mut snapshot = candidate.clone();
        let mut offset = 0;
        for entry in snapshot.tree.values_mut() {
            if let Entry::File { blob, .. } = entry {
                *blob = if matches!(blob, Blob::Chunks { .. }) {
                    chunks_blob(
                        blob.parts()
                            .iter()
                            .map(|part| self.materialize(part, candidate.revision, &mut offset))
                            .collect(),
                    )
                    .unwrap()
                } else {
                    self.materialize(blob, candidate.revision, &mut offset)
                };
            }
        }
        assert!(
            self.snapshots
                .insert(snapshot.revision, snapshot.clone())
                .is_none()
        );
        snapshot
    }

    fn materialize(&mut self, blob: &Blob, revision: u64, offset: &mut u64) -> Blob {
        let Blob::Local { data, digest } = blob else {
            return blob.clone();
        };
        let span = Span {
            revision,
            offset: *offset,
            size: data.len() as u64,
            digest: *digest,
        };
        self.contents.insert(span, data.clone());
        *offset += span.size;
        Blob::Stored(span)
    }

    fn payload_bytes(&self, revision: u64) -> u64 {
        self.contents
            .keys()
            .filter(|span| span.revision == revision)
            .map(|span| span.size)
            .sum()
    }
}

impl Store for MemoryStore {
    fn latest(&self) -> io::Result<Snapshot> {
        self.latest_calls.fetch_add(1, Ordering::SeqCst);
        let history = self.history.lock().unwrap();
        Ok(history
            .snapshots
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, snapshot)| snapshot.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        self.queries.lock().unwrap().push(revision);
        if let Some(gate) = self.next_probe.lock().unwrap().take() {
            gate.started.send(()).unwrap();
            gate.resume.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        if self.revisions_unavailable.load(Ordering::SeqCst) {
            return Err(io::Error::other("revision unavailable"));
        }
        Ok(self
            .history
            .lock()
            .unwrap()
            .snapshots
            .get(&revision)
            .cloned())
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        let outcome = self.outcome.lock().unwrap().take();
        let mut lost_reply = None;
        match outcome {
            Some(NextPublish::Fail) => return Err(io::Error::other("publish unavailable")),
            Some(NextPublish::LostReply {
                advance_head,
                hide_revisions,
            }) => {
                lost_reply = Some((advance_head, hide_revisions));
            }
            Some(NextPublish::Block { started, resume }) => {
                started.send(()).unwrap();
                resume.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            None => {}
        }
        let mut history = self.history.lock().unwrap();
        if history.snapshots.contains_key(&candidate.revision) {
            return Ok(Publish::Occupied);
        }
        if self.competing.load(Ordering::SeqCst) {
            let mut peer = history
                .snapshots
                .last_key_value()
                .map_or_else(Snapshot::empty, |(_, snapshot)| snapshot.clone());
            peer.revision = candidate.revision;
            peer.author = "peer".into();
            peer.tree
                .insert("peer".into(), file(&peer.revision.to_le_bytes()));
            history.insert(&peer);
            return Ok(Publish::Occupied);
        }
        let snapshot = history.insert(candidate);
        if let Some((advance_head, hide_revisions)) = lost_reply {
            if advance_head {
                let mut newer = snapshot.clone();
                newer.revision += 1;
                newer.author = "peer".into();
                newer.tree.insert("main".into(), file(b"peer update"));
                history.insert(&newer);
            }
            self.revisions_unavailable
                .store(hide_revisions, Ordering::SeqCst);
            return Err(io::Error::new(ErrorKind::TimedOut, "lost publish reply"));
        }
        Ok(Publish::Created(snapshot))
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

fn open(store: &Arc<MemoryStore>, journal: &Arc<MemoryJournal>, author: &str) -> Workspace {
    Workspace::open(store.clone(), journal.clone(), author.into()).unwrap()
}

fn file(data: &[u8]) -> Entry {
    Entry::File {
        blob: local_blob(data.to_vec()),
        executable: false,
    }
}

fn save(workspace: &Workspace, path: &str, data: &[u8]) {
    workspace
        .edit(|tree| {
            tree.insert(path.into(), file(data));
            Ok(())
        })
        .unwrap();
}

fn assert_file(workspace: &Workspace, path: &str, expected: &[u8]) {
    let tree = workspace.tree().unwrap();
    let Entry::File { blob, .. } = &tree[path] else {
        panic!("expected file at {path}")
    };
    assert_eq!(&*workspace.read(blob).unwrap(), expected);
}

#[test]
fn spec_project_003_competing_writers() {
    let store = Arc::new(MemoryStore::default());
    let alice = open(&store, &Arc::default(), "alice");
    let bob = open(&store, &Arc::default(), "bob");
    save(&alice, "main", b"alice");
    save(&bob, "main", b"bob");
    save(&bob, "other", b"separate");
    assert_eq!(alice.sync().unwrap(), 1);

    let mut conflicts = Vec::new();
    assert_eq!(
        bob.sync_reporting_conflicts(|paths| conflicts.extend_from_slice(paths))
            .unwrap(),
        2
    );
    assert_eq!(conflicts, ["main.conflict-bob"]);
    assert!(!bob.dirty());
    assert_eq!(alice.sync().unwrap(), 2);
    assert_file(&alice, "main", b"alice");
    assert_file(&alice, "main.conflict-bob", b"bob");
    assert_file(&alice, "other", b"separate");
    let first = store.revision(1).unwrap().unwrap();
    let second = store.revision(2).unwrap().unwrap();
    let Entry::File {
        blob: Blob::Stored(span),
        ..
    } = second.tree["main"]
    else {
        panic!()
    };
    assert_eq!(span.revision, 1);
    assert_eq!(first.tree["main"], second.tree["main"]);
}

#[test]
fn spec_project_003_lost_reply() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "main", b"written at revision one");
    *store.outcome.lock().unwrap() = Some(NextPublish::LostReply {
        advance_head: true,
        hide_revisions: false,
    });
    assert_eq!(workspace.sync().unwrap(), 2);
    assert!(!workspace.dirty());
    assert!(journal.load().unwrap().is_none());
    assert_eq!(*store.queries.lock().unwrap(), [1]);
    assert_eq!(workspace.tree().unwrap().len(), 1);
    assert_file(&workspace, "main", b"peer update");
    assert_eq!(
        store.revision(1).unwrap().unwrap().tree["main"],
        file(b"written at revision one")
    );
}

#[test]
fn spec_project_003_overlapping_save() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Arc::new(open(&store, &journal, "alice"));
    save(&workspace, "main", b"first");

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.outcome.lock().unwrap() = Some(NextPublish::Block {
        started,
        resume: paused,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(Duration::from_secs(5)).unwrap();
    let attempt = journal.load().unwrap().unwrap().attempt.unwrap();
    assert_eq!(attempt.revision, 1);
    assert_eq!(attempt.tree["main"], file(b"first"));

    assert_file(&workspace, "main", b"first");
    save(&workspace, "main", b"second");
    save(&workspace, "main", b"third");
    save(&workspace, "other", b"later");
    assert_file(&workspace, "main", b"third");
    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 1);
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 1);
    assert_eq!(pending.local["main"], file(b"third"));
    assert!(pending.attempt.is_none());
    assert!(workspace.dirty());
    assert_eq!(workspace.sync().unwrap(), 2);
    assert!(!workspace.dirty());
    assert_eq!(workspace.tree().unwrap().len(), 2);
    assert_file(&workspace, "main", b"third");
    assert_file(&workspace, "other", b"later");
    assert_eq!(
        store.revision(1).unwrap().unwrap().tree["main"],
        file(b"first")
    );
}

#[test]
fn spec_project_003_failed_publish() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "main", b"durable local");

    *store.outcome.lock().unwrap() = Some(NextPublish::Fail);
    assert_eq!(workspace.sync().unwrap_err().kind(), ErrorKind::Other);
    assert!(workspace.dirty());
    assert_eq!(workspace.revision(), 0);
    assert_file(&workspace, "main", b"durable local");
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.local["main"], file(b"durable local"));
    assert_eq!(pending.attempt.unwrap().revision, 1);
    assert_eq!(workspace.sync().unwrap(), 1);
    assert!(!workspace.dirty());
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn restart_reconciles_exact_attempt_and_keeps_later_local_save() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    {
        let workspace = open(&store, &journal, "alice");
        save(&workspace, "main", b"first");
        *store.outcome.lock().unwrap() = Some(NextPublish::LostReply {
            advance_head: true,
            hide_revisions: true,
        });
        assert_eq!(workspace.sync().unwrap_err().kind(), ErrorKind::TimedOut);
        save(&workspace, "main", b"after lost reply");
    }

    let workspace = open(&store, &journal, "alice");
    assert_eq!(workspace.revision(), 0);
    assert_file(&workspace, "main", b"after lost reply");
    store.revisions_unavailable.store(false, Ordering::SeqCst);
    let mut conflicts = Vec::new();
    assert_eq!(
        workspace
            .sync_reporting_conflicts(|paths| conflicts.extend_from_slice(paths))
            .unwrap(),
        3
    );
    assert_eq!(*store.queries.lock().unwrap(), [1, 1]);
    assert_eq!(conflicts, ["main.conflict-alice"]);
    assert_file(&workspace, "main", b"peer update");
    assert_file(&workspace, "main.conflict-alice", b"after lost reply");
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn publish_requires_successful_attempt_journaling() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "main", b"first");
    journal.unavailable.store(true, Ordering::SeqCst);
    assert_eq!(
        workspace.sync().unwrap_err().to_string(),
        "journal unavailable"
    );
    assert_eq!(store.latest().unwrap().revision, 0);
    assert_eq!(journal.load().unwrap().unwrap().attempt, None);
    journal.unavailable.store(false, Ordering::SeqCst);
    assert_eq!(workspace.sync().unwrap(), 1);
}

#[test]
fn stage_applies_sparse_edits_to_current_tree() {
    let store = Arc::new(MemoryStore::default());
    let workspace = open(&store, &Arc::default(), "alice");
    save(&workspace, "main", b"old");
    save(&workspace, "unrelated", b"keep it");
    let starting = Tree::from([("main".into(), file(b"old"))]);
    let desired = Tree::from([("main".into(), file(b"new"))]);
    assert!(workspace.stage(&starting, &desired).unwrap().is_empty());
    assert_file(&workspace, "main", b"new");
    assert_file(&workspace, "unrelated", b"keep it");
}

#[test]
fn collision_preserves_latest_pending_save_under_one_sibling() {
    let store = Arc::new(MemoryStore::default());
    let alice = open(&store, &Arc::default(), "alice");
    let bob = Arc::new(open(&store, &Arc::default(), "bob"));
    save(&alice, "main", b"alice");
    save(&bob, "main", b"bob first");

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.outcome.lock().unwrap() = Some(NextPublish::Block {
        started,
        resume: paused,
    });
    let syncing = {
        let bob = bob.clone();
        thread::spawn(move || bob.sync())
    };
    publishing.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(alice.sync().unwrap(), 1);
    save(&bob, "main", b"bob second");
    save(&bob, "main", b"bob third");
    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 2);
    assert_eq!(bob.tree().unwrap().len(), 2);
    assert_file(&bob, "main", b"alice");
    assert_file(&bob, "main.conflict-bob", b"bob third");
    assert!(!bob.dirty());
}

#[test]
fn isolated_peer_saves_require_one_probe_and_no_listing() {
    let store = Arc::new(MemoryStore::default());
    let reader = open(&store, &Arc::default(), "reader");
    let writer = open(&store, &Arc::default(), "writer");
    assert_eq!(reader.sync().unwrap(), 0);

    save(&writer, "main", b"one");
    assert_eq!(writer.sync().unwrap(), 1);
    assert_eq!(reader.sync().unwrap(), 1);
    assert_file(&reader, "main", b"one");
    assert_eq!(reader.sync().unwrap(), 1);

    save(&writer, "main", b"two");
    assert_eq!(writer.sync().unwrap(), 2);
    assert_eq!(reader.sync().unwrap(), 2);
    assert_file(&reader, "main", b"two");
    assert_eq!(*store.queries.lock().unwrap(), [1, 1, 2, 2]);
    assert_eq!(store.latest_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn consecutive_successful_probes_catch_up_to_head() {
    let store = Arc::new(MemoryStore::default());
    let reader = open(&store, &Arc::default(), "reader");
    let writer = open(&store, &Arc::default(), "writer");
    for revision in 1..=128 {
        save(&writer, "main", &[revision as u8]);
        assert_eq!(writer.sync().unwrap(), revision);
    }

    assert_eq!(reader.sync().unwrap(), 1);
    assert_file(&reader, "main", &[1]);
    assert_eq!(store.latest_calls.load(Ordering::SeqCst), 2);
    assert_eq!(reader.sync().unwrap(), 128);
    assert_file(&reader, "main", &[128]);
    assert_eq!(*store.queries.lock().unwrap(), [1, 2]);
    assert_eq!(store.latest_calls.load(Ordering::SeqCst), 3);
}

#[test]
fn clean_probe_rebases_edits_staged_while_request_is_pending() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let reader = Arc::new(open(&store, &journal, "reader"));
    let writer = open(&store, &Arc::default(), "writer");
    save(&writer, "main", b"peer");
    assert_eq!(writer.sync().unwrap(), 1);

    let (started, probing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.next_probe.lock().unwrap() = Some(ProbeGate {
        started,
        resume: paused,
    });
    let syncing = {
        let reader = reader.clone();
        thread::spawn(move || {
            let mut conflicts = Vec::new();
            let revision = reader
                .sync_reporting_conflicts(|paths| conflicts.extend_from_slice(paths))
                .unwrap();
            (revision, conflicts)
        })
    };
    probing.recv_timeout(Duration::from_secs(5)).unwrap();
    save(&reader, "main", b"local");
    assert_file(&reader, "main", b"local");
    resume.send(()).unwrap();
    assert_eq!(
        syncing.join().unwrap(),
        (1, vec!["main.conflict-reader".to_owned()])
    );
    assert_file(&reader, "main", b"peer");
    assert_file(&reader, "main.conflict-reader", b"local");
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 1);
    assert_eq!(pending.local["main.conflict-reader"], file(b"local"));
    assert_eq!(reader.sync().unwrap(), 2);
    assert!(!reader.dirty());
    assert_eq!(store.latest_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn stale_file_stage_recovers_after_parent_removal() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let writer = open(&store, &Arc::default(), "writer");
    writer
        .edit(|tree| {
            tree.insert("src".into(), Entry::Directory);
            tree.insert("src/main".into(), file(b"starting"));
            Ok(())
        })
        .unwrap();
    assert_eq!(writer.sync().unwrap(), 1);

    let reader = open(&store, &journal, "reader");
    let starting = reader.tree().unwrap();
    writer
        .edit(|tree| {
            tree.clear();
            Ok(())
        })
        .unwrap();
    assert_eq!(writer.sync().unwrap(), 2);
    assert_eq!(reader.sync().unwrap(), 2);
    assert!(reader.tree().unwrap().is_empty());

    let mut desired = (*starting).clone();
    desired.insert("src/main".into(), file(b"stale handle edit"));
    let conflicts = reader.stage(&starting, &desired).unwrap();
    let [recovery] = conflicts.as_slice() else {
        panic!("expected one recovery path")
    };
    assert!(!recovery.contains('/'));
    assert_file(&reader, recovery, b"stale handle edit");
    assert!(!reader.tree().unwrap().contains_key("src"));
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 2);
    assert_eq!(pending.local[recovery], file(b"stale handle edit"));

    drop(reader);
    let reader = open(&store, &journal, "reader");
    assert_file(&reader, recovery, b"stale handle edit");
    assert_eq!(reader.sync().unwrap(), 3);
    assert_eq!(writer.sync().unwrap(), 3);
    assert_file(&writer, recovery, b"stale handle edit");
}

#[test]
fn publication_contention_yields_with_durable_pending_work() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "main", b"pending edit");
    store.competing.store(true, Ordering::SeqCst);
    assert_eq!(workspace.sync().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(workspace.revision(), 4);
    assert!(workspace.dirty());
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 4);
    assert_eq!(pending.local["main"], file(b"pending edit"));
    assert!(pending.attempt.is_none());
    assert_file(&workspace, "peer", &4_u64.to_le_bytes());
    assert_file(&workspace, "main", b"pending edit");

    store.competing.store(false, Ordering::SeqCst);
    assert_eq!(workspace.sync().unwrap(), 5);
    assert_file(&workspace, "main", b"pending edit");
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn created_file_and_first_content_share_one_journal_write() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace.reserve_file("created", false).unwrap();
    assert_file(&workspace, "created", b"");
    assert_eq!(journal.saves.load(Ordering::SeqCst), 0);
    let starting = workspace.tree().unwrap();
    let desired = Tree::from([("created".into(), file(b"first content"))]);
    assert!(workspace.stage(&starting, &desired).unwrap().is_empty());
    workspace.ensure_journaled().unwrap();
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(
        journal.load().unwrap().unwrap().local["created"],
        file(b"first content")
    );
}

#[test]
fn empty_file_close_persists_reservation_and_is_idempotent() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace.reserve_file("empty", true).unwrap();
    assert!(journal.load().unwrap().is_none());
    workspace.ensure_journaled().unwrap();
    workspace.ensure_journaled().unwrap();
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    drop(workspace);
    let restarted = open(&store, &journal, "alice");
    assert_file(&restarted, "empty", b"");
    assert!(matches!(
        restarted.tree().unwrap()["empty"],
        Entry::File {
            executable: true,
            ..
        }
    ));
}

#[test]
fn deferred_create_keeps_previous_pending_edit_and_attempt_after_restart() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "old", b"acknowledged");
    *store.outcome.lock().unwrap() = Some(NextPublish::Fail);
    assert!(workspace.sync().is_err());
    let previous = journal.load().unwrap().unwrap();
    assert!(previous.attempt.is_some());
    workspace.reserve_file("unclosed", false).unwrap();
    assert_file(&workspace, "unclosed", b"");
    assert_eq!(journal.load().unwrap().unwrap(), previous);

    drop(workspace);
    let restarted = open(&store, &journal, "alice");
    assert!(!restarted.tree().unwrap().contains_key("unclosed"));
    assert_file(&restarted, "old", b"acknowledged");
    assert_eq!(restarted.sync().unwrap(), 1);
}

#[test]
fn ambient_sync_journals_reservation_and_attempt_before_publish() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Arc::new(open(&store, &journal, "alice"));
    workspace.reserve_file("created", false).unwrap();

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.outcome.lock().unwrap() = Some(NextPublish::Block {
        started,
        resume: paused,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(Duration::from_secs(5)).unwrap();
    let durable = journal.load().unwrap().unwrap();
    assert_eq!(durable.local["created"], file(b""));
    assert_eq!(durable.attempt.unwrap().tree["created"], file(b""));
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 1);
    assert!(journal.load().unwrap().is_none());
    assert_file(&workspace, "created", b"");
}

#[test]
fn recreate_of_prior_empty_file_keeps_deletion_until_checkpoint() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "empty", b"");
    assert_eq!(workspace.sync().unwrap(), 1);
    workspace
        .edit(|tree| {
            tree.remove("empty");
            Ok(())
        })
        .unwrap();
    let deletion = journal.load().unwrap().unwrap();
    assert!(deletion.local.is_empty());
    workspace.reserve_file("empty", false).unwrap();
    assert_eq!(journal.load().unwrap().unwrap(), deletion);
    drop(workspace);

    let restarted = open(&store, &journal, "alice");
    assert!(!restarted.tree().unwrap().contains_key("empty"));
    restarted.reserve_file("empty", false).unwrap();
    assert_eq!(restarted.sync().unwrap(), 1);
    assert_file(&restarted, "empty", b"");
    assert!(journal.load().unwrap().is_none());
    assert!(!restarted.dirty());
    assert_eq!(journal.clears.load(Ordering::SeqCst), 2);
}

#[test]
fn invalid_reservations_do_not_change_local_or_durable_state() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "file", b"existing");
    let previous = journal.load().unwrap().unwrap();
    for (path, kind) in [
        ("file", ErrorKind::AlreadyExists),
        ("file/child", ErrorKind::NotADirectory),
        ("missing/child", ErrorKind::NotFound),
        ("../escape", ErrorKind::InvalidInput),
    ] {
        assert_eq!(
            workspace.reserve_file(path, false).unwrap_err().kind(),
            kind
        );
    }
    assert_eq!(journal.load().unwrap().unwrap(), previous);
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(workspace.tree().unwrap().len(), 1);
    assert_file(&workspace, "file", b"existing");
}

#[test]
fn deferred_file_remains_visible_after_failed_checkpoint_and_can_retry() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace.reserve_file("empty", false).unwrap();
    journal.unavailable.store(true, Ordering::SeqCst);
    assert!(workspace.ensure_journaled().is_err());
    assert!(journal.load().unwrap().is_none());
    assert_file(&workspace, "empty", b"");
    assert!(workspace.dirty());
    journal.unavailable.store(false, Ordering::SeqCst);
    workspace.ensure_journaled().unwrap();
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(journal.load().unwrap().unwrap().local["empty"], file(b""));
}

fn chunked_file(fill: &[u8]) -> Entry {
    let parts = fill
        .iter()
        .map(|byte| local_blob(vec![*byte; CHUNK_BYTES]))
        .collect();
    Entry::File {
        blob: chunks_blob(parts).unwrap(),
        executable: false,
    }
}

fn blob(entry: &Entry) -> &Blob {
    let Entry::File { blob, .. } = entry else {
        panic!("expected file");
    };
    blob
}

fn assert_chunked_file(workspace: &Workspace, path: &str, fill: &[u8]) {
    let expected = fill
        .iter()
        .flat_map(|byte| std::iter::repeat_n(*byte, CHUNK_BYTES))
        .collect::<Vec<_>>();
    assert_file(workspace, path, &expected);
}

#[test]
fn repeated_chunk_flush_reuses_spans_while_handle_still_owns_local_parts() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    let mut handle = Tree::from([("main".into(), chunked_file(&[1, 2, 3]))]);
    assert!(workspace.stage(&Tree::new(), &handle).unwrap().is_empty());
    assert_eq!(workspace.sync().unwrap(), 1);
    assert!(workspace.stage(&handle, &handle).unwrap().is_empty());
    assert_eq!(workspace.sync().unwrap(), 1);

    for (revision, fill) in [(2, [1, 4, 3]), (3, [1, 4, 5])] {
        let staged = handle.clone();
        handle.insert("main".into(), chunked_file(&fill));
        assert!(workspace.stage(&staged, &handle).unwrap().is_empty());
        let pending = journal.load().unwrap().unwrap();
        let local = blob(&pending.local["main"]);
        assert_eq!(
            local
                .parts()
                .iter()
                .filter(|part| matches!(part, Blob::Local { .. }))
                .count(),
            1
        );
        assert_eq!(workspace.sync().unwrap(), revision);
        assert_eq!(
            store.history.lock().unwrap().payload_bytes(revision),
            CHUNK_BYTES as u64
        );
        assert_chunked_file(&workspace, "main", &fill);
    }
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn chunks_accepted_in_flight_are_reused_after_rename_and_later_edit() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Arc::new(open(&store, &journal, "alice"));
    workspace
        .edit(|tree| {
            tree.insert("main".into(), chunked_file(&[1, 2, 3]));
            Ok(())
        })
        .unwrap();

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.outcome.lock().unwrap() = Some(NextPublish::Block {
        started,
        resume: paused,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(Duration::from_secs(5)).unwrap();
    workspace
        .edit(|tree| {
            tree.remove("main");
            tree.insert("renamed".into(), chunked_file(&[1, 4, 3]));
            Ok(())
        })
        .unwrap();
    let before_accept = journal.load().unwrap().unwrap();
    assert!(
        blob(&before_accept.local["renamed"])
            .parts()
            .iter()
            .all(|part| matches!(part, Blob::Local { .. }))
    );

    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 1);
    let pending = journal.load().unwrap().unwrap();
    assert!(pending.attempt.is_none());
    let parts = blob(&pending.local["renamed"]).parts();
    assert!(matches!(parts[0], Blob::Stored(span) if span.revision == 1));
    assert!(matches!(parts[1], Blob::Local { .. }));
    assert!(matches!(parts[2], Blob::Stored(span) if span.revision == 1));
    drop(workspace);

    let workspace = open(&store, &journal, "alice");
    assert_eq!(workspace.sync().unwrap(), 2);
    assert_eq!(
        store.history.lock().unwrap().payload_bytes(2),
        CHUNK_BYTES as u64
    );
    assert_chunked_file(&workspace, "renamed", &[1, 4, 3]);
    assert!(!workspace.tree().unwrap().contains_key("main"));
    let original = store.revision(1).unwrap().unwrap();
    assert_eq!(original.tree["main"], chunked_file(&[1, 2, 3]));
}

#[test]
fn workspace_refuses_future_chunk_references_in_staged_or_recovered_work() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    let local = chunked_file(&[1, 2]);
    let mut parts = blob(&local).parts().to_vec();
    parts[0] = Blob::Stored(Span {
        revision: 1,
        offset: 0,
        size: parts[0].size(),
        digest: parts[0].digest(),
    });
    let mixed = Entry::File {
        blob: chunks_blob(parts).unwrap(),
        executable: false,
    };
    let desired = Tree::from([("main".into(), mixed)]);
    assert_eq!(
        workspace.stage(&Tree::new(), &desired).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(journal.load().unwrap().is_none());

    journal
        .save(&Pending {
            sparse_base: None,
            base: Snapshot::empty(),
            local: desired.clone(),
            attempt: None,
        })
        .unwrap();
    assert!(matches!(
        Workspace::open(store, journal, "alice".into()),
        Err(error) if error.kind() == ErrorKind::InvalidData
    ));
}

#[test]
fn open_draft_recovers_its_dirty_budget_after_publication_to_a_conflict_sibling() {
    let store = Arc::new(MemoryStore::default());
    let workspace = open(&store, &Arc::default(), "alice");
    let peer = open(&store, &Arc::default(), "peer");
    let draft = chunks_blob(vec![
        local_blob(vec![b'a'; CHUNK_BYTES]);
        MAX_PENDING_BYTES / CHUNK_BYTES
    ])
    .unwrap();
    let desired = Tree::from([(
        "main".into(),
        Entry::File {
            blob: draft.clone(),
            executable: false,
        },
    )]);
    assert!(workspace.stage(&Tree::new(), &desired).unwrap().is_empty());
    assert!(workspace.reuse_stored(&draft, "main").is_none());
    assert_eq!(
        workspace
            .write_range(&draft, draft.size(), b"b")
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    save(&peer, "main", b"peer");
    assert_eq!(peer.sync().unwrap(), 1);
    assert_eq!(workspace.sync().unwrap(), 2);
    let sibling = "main.conflict-alice";
    let published = workspace.tree().unwrap()[sibling].clone();

    let reusable = workspace.reuse_stored(&draft, "main").unwrap();
    assert_eq!(reusable, draft);
    assert!(
        reusable
            .parts()
            .iter()
            .all(|part| matches!(part, Blob::Stored(span) if span.revision == 2))
    );
    assert!(workspace.reuse_stored(&reusable, "main").is_none());
    let appended = workspace
        .write_range(&reusable, draft.size(), b"b")
        .unwrap();
    let desired = Tree::from([(
        sibling.into(),
        Entry::File {
            blob: appended,
            executable: false,
        },
    )]);
    assert!(
        workspace
            .stage(&Tree::from([(sibling.into(), published)]), &desired)
            .unwrap()
            .is_empty()
    );
    assert_eq!(workspace.sync().unwrap(), 3);
    assert_eq!(store.history.lock().unwrap().payload_bytes(3), 1);
    assert_file(&workspace, "main", b"peer");
    let tree = workspace.tree().unwrap();
    assert_eq!(
        workspace
            .read_range(blob(&tree[sibling]), draft.size() - 1, 2)
            .unwrap(),
        b"ab"
    );
}

#[test]
fn lost_reply_retains_accepted_spans_when_peer_head_replaces_the_file() {
    let store = Arc::new(MemoryStore::default());
    let workspace = open(&store, &Arc::default(), "alice");
    let draft = chunks_blob(vec![
        local_blob(vec![b'a'; CHUNK_BYTES]);
        MAX_PENDING_BYTES / CHUNK_BYTES
    ])
    .unwrap();
    let staged = Tree::from([(
        "main".into(),
        Entry::File {
            blob: draft.clone(),
            executable: false,
        },
    )]);
    assert!(workspace.stage(&Tree::new(), &staged).unwrap().is_empty());
    assert!(workspace.reuse_stored(&draft, "main").is_none());

    *store.outcome.lock().unwrap() = Some(NextPublish::LostReply {
        advance_head: true,
        hide_revisions: false,
    });
    assert_eq!(workspace.sync().unwrap(), 2);
    assert_file(&workspace, "main", b"peer update");

    let reusable = workspace.reuse_stored(&draft, "main").unwrap();
    assert_eq!(reusable, draft);
    assert!(
        reusable
            .parts()
            .iter()
            .all(|part| matches!(part, Blob::Stored(span) if span.revision == 1))
    );
    let appended = workspace
        .write_range(&reusable, draft.size(), b"b")
        .unwrap();
    let desired = Tree::from([(
        "main".into(),
        Entry::File {
            blob: appended,
            executable: false,
        },
    )]);
    assert_eq!(
        workspace.stage(&staged, &desired).unwrap(),
        ["main.conflict-alice"]
    );
    assert_eq!(workspace.sync().unwrap(), 3);
    assert_eq!(store.history.lock().unwrap().payload_bytes(3), 1);
    assert_file(&workspace, "main", b"peer update");
    let tree = workspace.tree().unwrap();
    assert_eq!(
        workspace
            .read_range(blob(&tree["main.conflict-alice"]), draft.size() - 1, 2)
            .unwrap(),
        b"ab"
    );
}

fn file_edit(path: &str, starting: Option<Entry>, desired: Entry) -> (Tree, Tree) {
    let mut base = Tree::new();
    let mut ancestor = path;
    while let Some((parent, _)) = ancestor.rsplit_once('/') {
        base.insert(parent.into(), Entry::Directory);
        ancestor = parent;
    }
    if let Some(starting) = starting {
        base.insert(path.into(), starting);
    }
    let mut edited = base.clone();
    edited.insert(path.into(), desired);
    (base, edited)
}

fn group_conflicts(results: Vec<io::Result<Vec<String>>>) -> Vec<Vec<String>> {
    results.into_iter().collect::<io::Result<_>>().unwrap()
}

#[test]
fn spec_group_001_independent() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace
        .edit(|tree| {
            tree.insert("src".into(), Entry::Directory);
            tree.insert("src/first".into(), file(b"original"));
            tree.insert("unrelated".into(), file(b"unchanged"));
            Ok(())
        })
        .unwrap();
    assert_eq!(workspace.sync().unwrap(), 1);
    let saves = journal.saves.load(Ordering::SeqCst);

    let edits = [
        file_edit("src/first", Some(file(b"original")), file(b"first")),
        file_edit("src/second", None, file(b"second")),
        file_edit("third", None, file(b"third")),
    ];
    let sequential = open(&store, &Arc::default(), "alice");
    let expected = edits
        .iter()
        .map(|(base, desired)| sequential.stage(base, desired))
        .collect::<io::Result<Vec<_>>>()
        .unwrap();

    let results = group_conflicts(workspace.stage_group(&edits).unwrap());
    assert_eq!(results, expected);
    assert!(results.iter().all(Vec::is_empty));
    assert_eq!(workspace.tree().unwrap(), sequential.tree().unwrap());
    assert_eq!(journal.saves.load(Ordering::SeqCst), saves + 1);
    assert_eq!(
        journal.load().unwrap().unwrap().local,
        *workspace.tree().unwrap()
    );
    assert_file(&workspace, "src/first", b"first");
    assert_file(&workspace, "src/second", b"second");
    assert_file(&workspace, "third", b"third");
    assert_file(&workspace, "unrelated", b"unchanged");
}

#[test]
fn spec_group_001_conflict() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace
        .edit(|tree| {
            tree.insert("main".into(), file(b"original"));
            tree.insert("main.conflict-alice".into(), file(b"occupied"));
            Ok(())
        })
        .unwrap();
    assert_eq!(workspace.sync().unwrap(), 1);
    let saves = journal.saves.load(Ordering::SeqCst);

    let original = Some(file(b"original"));
    let edits = [
        file_edit("main", original.clone(), file(b"first")),
        file_edit("main", original, file(b"second")),
        file_edit(
            "main.conflict-alice-2",
            Some(file(b"second")),
            file(b"third"),
        ),
        file_edit("removed/nested", Some(file(b"old")), file(b"rescued")),
        file_edit("main", Some(file(b"first")), file(b"last")),
    ];
    let sequential = open(&store, &Arc::default(), "alice");
    let expected = edits
        .iter()
        .map(|(base, desired)| sequential.stage(base, desired))
        .collect::<io::Result<Vec<_>>>()
        .unwrap();

    let results = group_conflicts(workspace.stage_group(&edits).unwrap());
    assert_eq!(results, expected);
    assert!(results[0].is_empty());
    assert_eq!(results[1], ["main.conflict-alice-2"]);
    assert!(results[2].is_empty());
    assert_eq!(results[3], ["nested.conflict-alice"]);
    assert!(results[4].is_empty());
    assert_eq!(workspace.tree().unwrap(), sequential.tree().unwrap());
    assert_eq!(journal.saves.load(Ordering::SeqCst), saves + 1);
    assert_file(&workspace, "main", b"last");
    assert_file(&workspace, "main.conflict-alice-2", b"third");
    assert_file(&workspace, "nested.conflict-alice", b"rescued");
}

#[test]
fn spec_group_001_refusal() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "previous", b"pending");
    workspace.reserve_file("reserved", false).unwrap();
    let before = workspace.tree().unwrap();
    let pending = journal.load().unwrap().unwrap();
    let edits = [
        file_edit("first", None, file(b"first")),
        file_edit("second", None, file(b"second")),
    ];
    journal.unavailable.store(true, Ordering::SeqCst);

    assert_eq!(
        workspace.stage_group(&edits).unwrap_err().kind(),
        ErrorKind::Other
    );
    assert!(Arc::ptr_eq(&workspace.tree().unwrap(), &before));
    assert_eq!(journal.load().unwrap().unwrap(), pending);
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);

    journal.unavailable.store(false, Ordering::SeqCst);
    assert_eq!(
        group_conflicts(workspace.stage_group(&edits).unwrap()).len(),
        2
    );
    assert_eq!(journal.saves.load(Ordering::SeqCst), 2);
    assert_eq!(
        journal.load().unwrap().unwrap().local,
        *workspace.tree().unwrap()
    );
    assert_file(&workspace, "first", b"first");
    assert_file(&workspace, "second", b"second");
    assert_file(&workspace, "reserved", b"");
    assert_file(&workspace, "previous", b"pending");
}

#[test]
fn journal_refusal_preserves_each_rejected_edit_and_allows_accepted_edits_to_retry() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "previous", b"pending");
    let before = workspace.tree().unwrap();
    let pending = journal.load().unwrap().unwrap();
    let edits = [
        file_edit("first", None, file(b"first")),
        file_edit(".", None, file(b"invalid")),
        file_edit("second", None, file(b"second")),
    ];

    journal.unavailable.store(true, Ordering::SeqCst);
    let refused = workspace.stage_group(&edits).unwrap();
    for index in [0, 2] {
        let failure = refused[index].as_ref().unwrap_err();
        assert_eq!(failure.kind(), ErrorKind::Other);
        assert_eq!(failure.to_string(), "journal unavailable");
    }
    let rejected = refused[1].as_ref().unwrap_err();
    assert_eq!(rejected.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        rejected.get_ref().unwrap().downcast_ref::<ProjectError>(),
        Some(&ProjectError::InvalidPath(".".into()))
    );
    assert!(Arc::ptr_eq(&workspace.tree().unwrap(), &before));
    assert_eq!(journal.load().unwrap().unwrap(), pending);
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);

    journal.unavailable.store(false, Ordering::SeqCst);
    let retried = workspace.stage_group(&edits).unwrap();
    assert!(retried[0].as_ref().unwrap().is_empty());
    assert_eq!(
        retried[1].as_ref().unwrap_err().to_string(),
        rejected.to_string()
    );
    assert!(retried[2].as_ref().unwrap().is_empty());
    assert_eq!(journal.saves.load(Ordering::SeqCst), 2);
    assert_eq!(
        journal.load().unwrap().unwrap().local,
        *workspace.tree().unwrap()
    );
    assert_file(&workspace, "previous", b"pending");
    assert_file(&workspace, "first", b"first");
    assert_file(&workspace, "second", b"second");
}

#[test]
fn spec_group_001_attempt() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Arc::new(open(&store, &journal, "alice"));
    save(&workspace, "main", b"captured");

    let (started, publishing) = sync_channel(0);
    let (resume, paused) = sync_channel(0);
    *store.outcome.lock().unwrap() = Some(NextPublish::Block {
        started,
        resume: paused,
    });
    let syncing = {
        let workspace = workspace.clone();
        thread::spawn(move || workspace.sync())
    };
    publishing.recv_timeout(Duration::from_secs(5)).unwrap();
    let attempt = journal.load().unwrap().unwrap().attempt.unwrap();
    let saves = journal.saves.load(Ordering::SeqCst);

    let edits = [
        file_edit("main", Some(file(b"captured")), file(b"later")),
        file_edit("new", None, file(b"new")),
    ];
    let results = group_conflicts(workspace.stage_group(&edits).unwrap());
    assert!(results.iter().all(Vec::is_empty));
    assert_eq!(journal.saves.load(Ordering::SeqCst), saves + 1);
    let pending = journal.load().unwrap().unwrap();
    assert_eq!(pending.attempt, Some(attempt));
    assert_eq!(pending.local, *workspace.tree().unwrap());

    resume.send(()).unwrap();
    assert_eq!(syncing.join().unwrap().unwrap(), 1);
    let first = store.revision(1).unwrap().unwrap();
    assert_eq!(first.tree["main"], file(b"captured"));
    assert!(!first.tree.contains_key("new"));
    assert!(workspace.dirty());
    assert_eq!(workspace.sync().unwrap(), 2);
    assert_file(&workspace, "main", b"later");
    assert_file(&workspace, "new", b"new");
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn group_rejects_invalid_and_over_budget_edits_and_credits_bytes_freed_by_earlier_edits() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    let full = file(&vec![b'a'; MAX_WHOLE_BYTES]);
    let future = Entry::File {
        blob: Blob::Stored(Span {
            revision: 1,
            offset: 0,
            size: 1,
            digest: [0; 32],
        }),
        executable: false,
    };
    let edits = [
        file_edit("first", None, full.clone()),
        file_edit("second", None, full.clone()),
        file_edit("too-much", None, file(b"!")),
        file_edit(".", None, file(b"invalid")),
        file_edit("future", None, future),
        file_edit("first", Some(full), file(b"small")),
        file_edit("accepted", None, file(b"accepted")),
    ];
    let sequential = open(&store, &Arc::default(), "alice");
    let results = workspace.stage_group(&edits).unwrap();
    let errors: Vec<_> = results
        .into_iter()
        .zip(&edits)
        .filter_map(|(result, (base, desired))| {
            let expected = sequential.stage(base, desired);
            match (result, expected) {
                (Ok(result), Ok(expected)) => {
                    assert_eq!(result, expected);
                    None
                }
                (Err(error), Err(expected)) => {
                    assert_eq!(error.kind(), expected.kind());
                    assert_eq!(error.to_string(), expected.to_string());
                    Some(
                        error
                            .into_inner()
                            .unwrap()
                            .downcast::<ProjectError>()
                            .unwrap(),
                    )
                }
                (result, expected) => panic!("group {result:?}, sequential {expected:?}"),
            }
        })
        .map(|error| *error)
        .collect();
    assert_eq!(
        errors,
        [
            ProjectError::PendingTooLarge,
            ProjectError::InvalidPath(".".into()),
            ProjectError::InvalidSpan("future".into()),
        ]
    );
    assert_eq!(workspace.tree().unwrap(), sequential.tree().unwrap());
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(
        journal.load().unwrap().unwrap().local,
        *workspace.tree().unwrap()
    );
    assert_file(&workspace, "first", b"small");
    assert_file(&workspace, "accepted", b"accepted");
}

#[test]
fn group_checks_overlapping_tree_limits_in_path_order() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let stored = Blob::Stored(Span {
        revision: 1,
        offset: 0,
        size: CHUNK_BYTES as u64,
        digest: [0; 32],
    });
    let chunks_per_file = MAX_FILE_BYTES / CHUNK_BYTES;
    let maximum_file = Entry::File {
        blob: chunks_blob(vec![stored.clone(); chunks_per_file]).unwrap(),
        executable: false,
    };
    let head = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: (0..MAX_CHUNKS / chunks_per_file)
            .map(|index| (format!("a{index}"), maximum_file.clone()))
            .collect(),
    };
    store.history.lock().unwrap().snapshots.insert(1, head);
    let workspace = open(&store, &journal, "alice");
    let full = file(&vec![b'a'; MAX_WHOLE_BYTES]);
    workspace
        .edit(|tree| {
            tree.insert("zy".into(), full.clone());
            tree.insert("zz".into(), full);
            Ok(())
        })
        .unwrap();
    let before = workspace.tree().unwrap();
    let edit = file_edit(
        "y",
        None,
        Entry::File {
            blob: chunks_blob(vec![stored, local_blob(vec![b'x'])]).unwrap(),
            executable: false,
        },
    );

    let results = workspace.stage_group(&[edit]).unwrap();
    let rejected = results[0].as_ref().unwrap_err();
    assert_eq!(
        rejected.get_ref().unwrap().downcast_ref::<ProjectError>(),
        Some(&ProjectError::TooManyChunks)
    );
    assert!(Arc::ptr_eq(&workspace.tree().unwrap(), &before));
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
}

#[test]
fn empty_group_journals_deferred_reservation_once() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace.reserve_file("empty", false).unwrap();
    let invalid = [file_edit(".", None, file(b"invalid"))];

    assert!(workspace.stage_group(&invalid).unwrap()[0].is_err());
    assert!(journal.load().unwrap().is_none());

    assert!(workspace.stage_group(&[]).unwrap().is_empty());
    assert!(workspace.stage_group(&[]).unwrap().is_empty());
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(journal.load().unwrap().unwrap().local["empty"], file(b""));
}

#[test]
fn group_that_restores_the_base_clears_once_and_can_retry_after_refusal() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    save(&workspace, "main", b"original");
    assert_eq!(workspace.sync().unwrap(), 1);
    save(&workspace, "main", b"pending");
    let before = workspace.tree().unwrap();
    let pending = journal.load().unwrap().unwrap();
    let saves = journal.saves.load(Ordering::SeqCst);
    let clears = journal.clears.load(Ordering::SeqCst);
    let edits = [
        file_edit("main", Some(file(b"pending")), file(b"intermediate")),
        file_edit("main", Some(file(b"intermediate")), file(b"original")),
    ];

    journal.unavailable.store(true, Ordering::SeqCst);
    assert_eq!(
        workspace.stage_group(&edits).unwrap_err().kind(),
        ErrorKind::Other
    );
    assert!(Arc::ptr_eq(&workspace.tree().unwrap(), &before));
    assert_eq!(journal.load().unwrap().unwrap(), pending);

    journal.unavailable.store(false, Ordering::SeqCst);
    let results = group_conflicts(workspace.stage_group(&edits).unwrap());
    assert!(results.iter().all(Vec::is_empty));
    assert!(!workspace.dirty());
    assert_eq!(journal.saves.load(Ordering::SeqCst), saves);
    assert_eq!(journal.clears.load(Ordering::SeqCst), clears + 1);
    assert!(journal.load().unwrap().is_none());
    assert_file(&workspace, "main", b"original");
}

#[test]
fn group_checkpoints_reserved_file_even_when_an_edit_is_rejected() {
    let store = Arc::new(MemoryStore::default());
    let journal = Arc::new(MemoryJournal::default());
    let workspace = open(&store, &journal, "alice");
    workspace.reserve_file("empty", false).unwrap();
    let edits = [
        file_edit(".", None, file(b"invalid")),
        (Tree::new(), Tree::new()),
    ];

    let results = workspace.stage_group(&edits).unwrap();
    assert_eq!(
        results[0].as_ref().unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(results[1].as_ref().unwrap().is_empty());
    assert_eq!(journal.saves.load(Ordering::SeqCst), 1);
    assert_eq!(journal.load().unwrap().unwrap().local["empty"], file(b""));
}
