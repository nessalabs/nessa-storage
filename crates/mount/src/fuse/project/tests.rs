use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, SystemTime};

use fuser::{FileHandle, FileType, INodeNo, OpenFlags};
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, Journal, MAX_PENDING_BYTES, Pending, Publish, ReadView, Snapshot,
    Span, Store, Workspace, chunks_blob, local_blob,
};

use super::{Attributes, Project};

mod directory;
mod reconnect;

const ROOT: INodeNo = INodeNo::ROOT;

#[derive(Default)]
struct JournalMemory {
    pending: Mutex<Option<Pending>>,
    unavailable: AtomicBool,
    saving: Mutex<Option<Gate>>,
    saves: AtomicUsize,
}

impl Journal for JournalMemory {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        Gate::wait(&self.saving);
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(io::Error::other("journal unavailable"));
        }
        self.saves.fetch_add(1, Ordering::Relaxed);
        *self.pending.lock().unwrap() = Some(pending.clone());
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        *self.pending.lock().unwrap() = None;
        Ok(())
    }
}

#[derive(Default)]
struct History {
    snapshots: BTreeMap<u64, Snapshot>,
    bytes: BTreeMap<Span, Arc<[u8]>>,
}

struct Gate {
    started: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
}

impl Gate {
    fn pause(slot: &Mutex<Option<Self>>) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started, observed) = mpsc::channel();
        let (proceed, resume) = mpsc::channel();
        *slot.lock().unwrap() = Some(Self { started, resume });
        (observed, proceed)
    }

    fn wait(slot: &Mutex<Option<Self>>) {
        let pause = slot.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.started.send(()).unwrap();
            pause.resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }
    }
}

#[derive(Default)]
struct StoreMemory {
    history: Mutex<History>,
    publishing: Mutex<Option<Gate>>,
    reading: Mutex<Option<Gate>>,
    reads: AtomicUsize,
    unavailable: AtomicBool,
}

impl StoreMemory {
    fn published_bytes(&self, revision: u64) -> u64 {
        self.history
            .lock()
            .unwrap()
            .bytes
            .keys()
            .filter(|span| span.revision == revision)
            .map(|span| span.size)
            .sum()
    }
}

impl Store for StoreMemory {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self
            .history
            .lock()
            .unwrap()
            .snapshots
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, last)| last.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::ConnectionRefused.into());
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
        Gate::wait(&self.publishing);
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::ConnectionRefused.into());
        }
        let mut history = self.history.lock().unwrap();
        if history.snapshots.contains_key(&candidate.revision) {
            return Ok(Publish::Occupied);
        }
        let mut snapshot = candidate.clone();
        let mut offset = 0;
        for entry in snapshot.tree.values_mut() {
            if let Entry::File { blob, .. } = entry {
                let mut parts = Vec::with_capacity(blob.parts().len());
                for part in blob.parts() {
                    let stored = if let Blob::Local { data, digest } = part {
                        let span = Span {
                            revision: candidate.revision,
                            offset,
                            size: data.len() as u64,
                            digest: *digest,
                        };
                        history.bytes.insert(span, Arc::clone(data));
                        offset += span.size;
                        Blob::Stored(span)
                    } else {
                        part.clone()
                    };
                    parts.push(stored);
                }
                *blob = chunks_blob(parts)?;
            }
        }
        history
            .snapshots
            .insert(snapshot.revision, snapshot.clone());
        Ok(Publish::Created(snapshot))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        Gate::wait(&self.reading);
        self.history
            .lock()
            .unwrap()
            .bytes
            .get(&span)
            .cloned()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

fn project(store: &Arc<StoreMemory>, author: &str, journal: Arc<JournalMemory>) -> Project {
    let workspace = Workspace::open(store.clone(), journal, author.into()).unwrap();
    Project::new(
        Arc::new(workspace),
        Attributes {
            now: SystemTime::UNIX_EPOCH,
            uid: 1000,
            gid: 1000,
        },
        || SystemTime::UNIX_EPOCH,
        None,
    )
}

fn create(project: &Project, dir: INodeNo, name: &str, bytes: &[u8]) -> (INodeNo, FileHandle) {
    let (attr, handle) = project
        .insert(
            dir,
            OsStr::new(name),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable: false,
            },
            Some(OpenFlags(libc::O_RDWR)),
        )
        .unwrap();
    let handle = handle.unwrap();
    project.write(attr.ino, handle, 0, bytes).unwrap();
    (attr.ino, handle)
}

fn read(project: &Project, parent: INodeNo, name: &str) -> Vec<u8> {
    let ino = project.lookup(parent, OsStr::new(name)).unwrap().ino;
    let handle = project.open(ino, OpenFlags(libc::O_RDONLY)).unwrap();
    let bytes = project.read(ino, handle, 0, 1024).unwrap();
    project.release(ino, handle).unwrap();
    bytes
}

#[test]
fn spec_group_002_overlap() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (first, a) = create(&mounted, ROOT, "first", b"one");
    let (second, b) = create(&mounted, ROOT, "second", b"two");
    let (empty, c) = create(&mounted, ROOT, "empty", b"");
    let (saving, resume) = Gate::pause(&journal.saving);
    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let a = scope.spawn(|| mounted.flush(first, a));
        let b = scope.spawn(|| mounted.flush(second, b));
        let c = scope.spawn(|| mounted.flush(empty, c));
        mounted.flushes.wait_for_pending(3);
        drop(state);

        saving.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!a.is_finished() && !b.is_finished() && !c.is_finished());
        assert!(journal.load().unwrap().is_none());
        resume.send(()).unwrap();
        a.join().unwrap().unwrap();
        b.join().unwrap().unwrap();
        c.join().unwrap().unwrap();
    });
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "first"), b"one");
    assert_eq!(read(&recovered, ROOT, "second"), b"two");
    assert_eq!(read(&recovered, ROOT, "empty"), b"");
}

#[test]
fn spec_group_002_late_arrival() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (first, a) = create(&mounted, ROOT, "first", b"one");
    let (second, b) = create(&mounted, ROOT, "second", b"two");
    let (third, c) = create(&mounted, ROOT, "third", b"three");
    let (saving_first, resume_first) = Gate::pause(&journal.saving);
    thread::scope(|scope| {
        let (finished, first_done) = mpsc::channel();
        let mounted = &mounted;
        scope.spawn(move || {
            finished.send(mounted.flush(first, a)).unwrap();
        });
        saving_first.recv_timeout(Duration::from_secs(10)).unwrap();
        let second = scope.spawn(|| mounted.flush(second, b));
        let third = scope.spawn(|| mounted.flush(third, c));
        mounted.flushes.wait_for_pending(2);

        let (saving_later, resume_later) = Gate::pause(&journal.saving);
        resume_first.send(()).unwrap();
        saving_later.recv_timeout(Duration::from_secs(10)).unwrap();
        first_done
            .recv_timeout(Duration::from_secs(10))
            .unwrap()
            .unwrap();
        assert!(!second.is_finished() && !third.is_finished());
        let durable = journal.load().unwrap().unwrap().local;
        let size = |path| match &durable[path] {
            Entry::File { blob, .. } => blob.size(),
            Entry::Directory => panic!("expected file"),
        };
        assert_eq!((size("first"), size("second"), size("third")), (3, 0, 0));
        resume_later.send(()).unwrap();
        second.join().unwrap().unwrap();
        third.join().unwrap().unwrap();
    });
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);
    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "second"), b"two");
    assert_eq!(read(&recovered, ROOT, "third"), b"three");
}

#[test]
fn spec_group_002_failure() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (first, a) = create(&mounted, ROOT, "first", b"one");
    let (second, b) = create(&mounted, ROOT, "second", b"");
    let (saving, resume) = Gate::pause(&journal.saving);
    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let a = scope.spawn(|| mounted.flush(first, a));
        let b = scope.spawn(|| mounted.flush(second, b));
        let wrong = scope.spawn(|| mounted.flush(second, FileHandle(u64::MAX)));
        mounted.flushes.wait_for_pending(3);
        drop(state);

        saving.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!a.is_finished() && !b.is_finished());
        journal.unavailable.store(true, Ordering::Relaxed);
        resume.send(()).unwrap();
        for waiter in [a, b] {
            let error = waiter.join().unwrap().unwrap_err();
            assert_eq!(error.to_string(), "journal unavailable");
        }
        assert_eq!(
            wrong.join().unwrap().unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
    });
    assert!(journal.load().unwrap().is_none());
    assert_eq!(mounted.read(first, a, 0, 10).unwrap(), b"one");
    assert_eq!(read(&mounted, ROOT, "first"), b"");
}

#[test]
fn spec_group_002_retry() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (first, a) = create(&mounted, ROOT, "first", b"one");
    let (second, b) = create(&mounted, ROOT, "empty", b"");
    journal.unavailable.store(true, Ordering::Relaxed);
    assert!(mounted.flush(first, a).is_err());
    assert!(mounted.flush(second, b).is_err());
    journal.unavailable.store(false, Ordering::Relaxed);

    mounted.flush(second, b).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    mounted.flush(first, a).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);
    mounted.flush(second, b).unwrap();
    mounted.flush(first, a).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);

    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "first"), b"one");
    assert_eq!(read(&recovered, ROOT, "empty"), b"");
}

#[test]
fn spec_group_002_fsync() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (first, a) = create(&mounted, ROOT, "first", b"one");
    let (second, b) = create(&mounted, ROOT, "second", b"two");
    let (saving, resume_save) = Gate::pause(&journal.saving);
    let (publishing, resume_publish) = Gate::pause(&store.publishing);
    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let local = scope.spawn(|| mounted.flush(first, a));
        let synced = scope.spawn(|| mounted.fsync_file(second, b));
        mounted.flushes.wait_for_pending(2);
        drop(state);

        saving.recv_timeout(Duration::from_secs(10)).unwrap();
        assert!(!local.is_finished() && !synced.is_finished());
        assert_eq!(store.latest().unwrap().revision, 0);
        resume_save.send(()).unwrap();
        publishing.recv_timeout(Duration::from_secs(10)).unwrap();
        local.join().unwrap().unwrap();
        assert!(!synced.is_finished());
        assert_eq!(store.latest().unwrap().revision, 0);
        resume_publish.send(()).unwrap();
        synced.join().unwrap().unwrap();
    });
    let peer = project(&store, "bob", Arc::default());
    assert_eq!(peer.workspace.revision(), 1);
    assert_eq!(read(&peer, ROOT, "first"), b"one");
    assert_eq!(read(&peer, ROOT, "second"), b"two");
}

#[test]
fn grouped_flushes_distinguish_inode_pairs_and_order_same_file_edits() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (ino, initial) = create(&mounted, ROOT, "note", b"old");
    mounted.release(ino, initial).unwrap();
    let a = mounted.open(ino, OpenFlags(libc::O_RDWR)).unwrap();
    let b = mounted.open(ino, OpenFlags(libc::O_RDWR)).unwrap();
    mounted.write(ino, a, 0, b"one").unwrap();
    mounted.write(ino, b, 0, b"two").unwrap();

    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let first = scope.spawn(|| mounted.flush(ino, a));
        mounted.flushes.wait_for_pending(1);
        let second = scope.spawn(|| mounted.flush(ino, b));
        let duplicate = scope.spawn(|| mounted.flush(ino, b));
        let wrong = scope.spawn(|| mounted.flush(ROOT, b));
        mounted.flushes.wait_for_pending(4);
        drop(state);

        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        duplicate.join().unwrap().unwrap();
        assert_eq!(
            wrong.join().unwrap().unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
    });
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);
    assert_eq!(read(&mounted, ROOT, "note"), b"one");
    assert_eq!(read(&mounted, ROOT, "note.conflict-alice"), b"two");
    assert_eq!(mounted.workspace.tree().unwrap().len(), 2);
    mounted.write(ino, b, 0, b"new").unwrap();
    mounted.release(ino, b).unwrap();
    assert_eq!(read(&mounted, ROOT, "note.conflict-alice"), b"new");
}

#[test]
fn grouped_flushes_checkpoint_reservations_when_a_draft_exceeds_the_budget() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let chunk = local_blob(vec![1; CHUNK_BYTES]);
    mounted
        .insert(
            ROOT,
            "full".as_ref(),
            Entry::File {
                blob: chunks_blob(vec![chunk; MAX_PENDING_BYTES / CHUNK_BYTES]).unwrap(),
                executable: false,
            },
            None,
        )
        .unwrap();
    let (refused, a) = create(&mounted, ROOT, "refused", b"draft");
    let (empty, b) = create(&mounted, ROOT, "empty", b"");

    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let refused = scope.spawn(|| mounted.flush(refused, a));
        let reserved = scope.spawn(|| mounted.flush(empty, b));
        mounted.flushes.wait_for_pending(2);
        drop(state);

        assert_eq!(
            refused.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        reserved.join().unwrap().unwrap();
    });
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);
    assert_eq!(mounted.read(refused, a, 0, 10).unwrap(), b"draft");
    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "refused"), b"");
    assert_eq!(read(&recovered, ROOT, "empty"), b"");
}

#[test]
fn in_flight_write_stays_dirty_after_group_accepts_its_earlier_draft() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (ino, writer) = create(&mounted, ROOT, "note", &vec![1; CHUNK_BYTES + 2]);
    mounted.fsync_file(ino, writer).unwrap();
    mounted
        .write(ino, writer, 0, &vec![2; CHUNK_BYTES])
        .unwrap();
    let (second, other) = create(&mounted, ROOT, "other", b"two");
    let (reading, resume_read) = Gate::pause(&store.reading);
    let end = CHUNK_BYTES as u64;
    thread::scope(|scope| {
        let write = scope.spawn(|| mounted.write(ino, writer, end, &[3]));
        reading.recv_timeout(Duration::from_secs(10)).unwrap();

        let state = mounted.state.lock().unwrap();
        let first = scope.spawn(|| mounted.flush(ino, writer));
        let second = scope.spawn(|| mounted.flush(second, other));
        mounted.flushes.wait_for_pending(2);
        drop(state);

        first.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        resume_read.send(()).unwrap();
        assert_eq!(write.join().unwrap().unwrap(), 1);
    });
    let durable_tail = || {
        let pending = journal.load().unwrap().unwrap();
        let Entry::File { blob, .. } = &pending.local["note"] else {
            panic!("expected file");
        };
        mounted.workspace.read_range(blob, end, 2).unwrap()
    };
    assert_eq!(durable_tail(), [1, 1]);
    assert_eq!(mounted.read(ino, writer, end, 2).unwrap(), [3, 1]);
    mounted.flush(ino, writer).unwrap();
    assert_eq!(durable_tail(), [3, 1]);
}

#[test]
fn failed_release_can_be_flushed_until_the_handle_is_retired() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (ino, writer) = create(&mounted, ROOT, "note", b"draft");
    journal.unavailable.store(true, Ordering::Relaxed);
    assert!(mounted.release(ino, writer).is_err());
    journal.unavailable.store(false, Ordering::Relaxed);
    mounted.flush(ino, writer).unwrap();
    mounted.sync(false).unwrap();
    assert_eq!(
        mounted.flush(ino, writer).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(read(&mounted, ROOT, "note"), b"draft");
}

#[test]
fn spec_project_005_stale_handle() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, handle) = create(&alice, ROOT, "note", b"starting");
    alice.fsync_file(ino, handle).unwrap();
    alice.release(ino, handle).unwrap();

    let bob = project(&store, "bob", Arc::default());
    let writer = alice.open(ino, OpenFlags(libc::O_RDWR)).unwrap();
    let bob_inode = bob.lookup(ROOT, OsStr::new("note")).unwrap().ino;
    let peer = bob.open(bob_inode, OpenFlags(libc::O_RDWR)).unwrap();
    bob.write(bob_inode, peer, 0, b"peer").unwrap();
    bob.fsync_file(bob_inode, peer).unwrap();
    bob.flush(bob_inode, peer).unwrap();
    bob.release(bob_inode, peer).unwrap();
    assert_eq!(store.latest().unwrap().revision, 2);

    alice.sync(false).unwrap();
    assert_eq!(read(&alice, ROOT, "note"), b"peerting");
    assert_eq!(alice.read(ino, writer, 0, 1024).unwrap(), b"starting");
    alice.write(ino, writer, 4, b"mine").unwrap();
    alice.fsync_file(ino, writer).unwrap();
    assert_eq!(store.latest().unwrap().revision, 3);
    alice.flush(ino, writer).unwrap();
    alice.flush(ino, writer).unwrap();
    assert!(!alice.workspace.dirty());
    assert_eq!(read(&alice, ROOT, "note.conflict-alice"), b"starmine");
    alice.write(ino, writer, 0, b"mine").unwrap();
    alice.fsync_file(ino, writer).unwrap();
    alice.release(ino, writer).unwrap();
    assert_eq!(read(&alice, ROOT, "note"), b"peerting");
    assert_eq!(read(&alice, ROOT, "note.conflict-alice"), b"minemine");
    assert_eq!(store.latest().unwrap().tree.len(), 2);
}

#[test]
fn spec_project_005_atomic_replace() {
    let store = Arc::new(StoreMemory::default());
    let project = project(&store, "alice", Arc::default());
    let (original, reader) = create(&project, ROOT, "note", b"original");
    project.fsync_file(original, reader).unwrap();

    let (temporary, writer) = create(&project, ROOT, "note.tmp", b"editor save");
    project
        .rename((ROOT, "note.tmp".as_ref()), (ROOT, "note".as_ref()), false)
        .unwrap();
    assert_eq!(
        project.lookup(ROOT, OsStr::new("note")).unwrap().ino,
        temporary
    );
    assert!(project.lookup(ROOT, OsStr::new("note.tmp")).is_err());
    assert_eq!(project.read(original, reader, 0, 100).unwrap(), b"original");
    assert_eq!(read(&project, ROOT, "note"), b"editor save");

    project.write(temporary, writer, 7, b"done").unwrap();
    project.fsync_file(temporary, writer).unwrap();
    project.release(temporary, writer).unwrap();
    project.release(original, reader).unwrap();
    assert_eq!(read(&project, ROOT, "note"), b"editor done");
    assert_eq!(store.revision(1).unwrap().unwrap().tree.len(), 1);
    assert_eq!(store.revision(2).unwrap().unwrap().tree.len(), 1);
}

#[test]
fn spec_project_005_nested_files() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let project = project(&store, "alice", journal.clone());
    let (dir, _) = project
        .insert(ROOT, "src".as_ref(), Entry::Directory, None)
        .unwrap();
    let (sub, _) = project
        .insert(dir.ino, "nested".as_ref(), Entry::Directory, None)
        .unwrap();
    let (file, writer) = create(&project, sub.ino, "app", b"nested bytes");
    project.flush(file, writer).unwrap();
    project
        .rename((ROOT, "src".as_ref()), (ROOT, "app".as_ref()), false)
        .unwrap();
    assert_eq!(project.lookup(ROOT, "app".as_ref()).unwrap().ino, dir.ino);
    let listing = project.opendir(sub.ino).unwrap();
    let mut entries = Vec::new();
    project
        .read_directory(sub.ino, listing, 0, |ino, _, kind, name| {
            entries.push((ino, kind, name.to_owned()));
            true
        })
        .unwrap();
    assert_eq!(
        &entries[..2],
        &[
            (sub.ino, FileType::Directory, ".".into()),
            (dir.ino, FileType::Directory, "..".into()),
        ]
    );
    assert_eq!(entries.len(), 3);
    assert_eq!(
        (&entries[2].1, entries[2].2.as_str()),
        (&FileType::RegularFile, "app")
    );
    assert_ne!(entries[2].0, file);
    project
        .state
        .lock()
        .unwrap()
        .close_directory(sub.ino, listing)
        .unwrap();

    assert_eq!(
        project
            .remove(dir.ino, "nested".as_ref(), true)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOTEMPTY)
    );
    project
        .setattr(file, Some(writer), Some(6), Some(0o755))
        .unwrap();
    project.release(file, writer).unwrap();
    assert_eq!(read(&project, sub.ino, "app"), b"nested");
    project.remove(sub.ino, "app".as_ref(), false).unwrap();
    project.remove(dir.ino, "nested".as_ref(), true).unwrap();
    project.remove(ROOT, "app".as_ref(), true).unwrap();
    assert!(project.workspace.tree().unwrap().is_empty());
}

#[test]
fn release_retries_unjournaled_buffers() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let project = project(&store, "alice", journal.clone());
    let (ino, handle) = create(&project, ROOT, "note", b"dirty bytes");
    journal.unavailable.store(true, Ordering::Relaxed);
    assert!(project.flush(ino, handle).is_err());
    assert!(project.release(ino, handle).is_err());
    journal.unavailable.store(false, Ordering::Relaxed);
    project.sync(false).unwrap();
    assert_eq!(read(&project, ROOT, "note"), b"dirty bytes");
    assert!(project.state.lock().unwrap().files.is_empty());
}

#[test]
fn truncate_preserves_two_writers_starting_from_the_same_bytes() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, created) = create(&alice, ROOT, "note", b"original");
    alice.fsync_file(ino, created).unwrap();
    alice.release(ino, created).unwrap();
    let bob = project(&store, "bob", Arc::default());
    let bob_ino = bob.lookup(ROOT, "note".as_ref()).unwrap().ino;

    let alice_writer = alice
        .open(ino, OpenFlags(libc::O_RDWR | libc::O_TRUNC))
        .unwrap();
    let bob_writer = bob
        .open(bob_ino, OpenFlags(libc::O_RDWR | libc::O_TRUNC))
        .unwrap();
    assert_eq!(alice.getattr(ino, Some(alice_writer)).unwrap().size, 0);
    assert_eq!(bob.read(bob_ino, bob_writer, 0, 20).unwrap(), b"");
    alice.sync(false).unwrap();
    bob.sync(false).unwrap();
    assert_eq!(store.latest().unwrap().revision, 1);
    assert_eq!(read(&bob, ROOT, "note"), b"original");

    alice.write(ino, alice_writer, 0, b"alice").unwrap();
    alice.fsync_file(ino, alice_writer).unwrap();
    alice.release(ino, alice_writer).unwrap();
    bob.sync(false).unwrap();
    bob.write(bob_ino, bob_writer, 0, b"bob").unwrap();
    bob.fsync_file(bob_ino, bob_writer).unwrap();
    bob.release(bob_ino, bob_writer).unwrap();
    assert_eq!(read(&bob, ROOT, "note"), b"alice");
    assert_eq!(read(&bob, ROOT, "note.conflict-bob"), b"bob");

    let empty = bob
        .open(bob_ino, OpenFlags(libc::O_WRONLY | libc::O_TRUNC))
        .unwrap();
    bob.flush(bob_ino, empty).unwrap();
    bob.release(bob_ino, empty).unwrap();
    bob.sync(false).unwrap();
    assert_eq!(read(&bob, ROOT, "note"), b"");
}

#[test]
fn mount_setup_failure_does_not_publish_recovered_edits() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let first = project(&store, "alice", journal.clone());
    let (ino, handle) = create(&first, ROOT, "note", b"recovery bytes");
    first.release(ino, handle).unwrap();
    drop(first);

    let recovered = project(&store, "alice", journal);
    assert!(recovered.workspace.dirty());
    let result = recovered.serve(std::time::Duration::ZERO, |_, _| {
        Err(io::ErrorKind::PermissionDenied.into())
    });
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(store.latest().unwrap().revision, 0);
    assert!(recovered.workspace.dirty());
}

#[test]
fn refused_rename_does_not_stage_dirty_source() {
    let store = Arc::new(StoreMemory::default());
    let project = project(&store, "alice", Arc::default());
    let (_, target) = create(&project, ROOT, "target", b"target bytes");
    let (source, writer) = create(&project, ROOT, "source", b"source bytes");
    let result = project.rename((ROOT, "source".as_ref()), (ROOT, "target".as_ref()), true);
    assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EEXIST));
    assert_eq!(read(&project, ROOT, "source"), b"");
    assert_eq!(
        project.read(source, writer, 0, 100).unwrap(),
        b"source bytes"
    );
    assert!(project.state.lock().unwrap().files.contains_key(&target));
}

#[test]
fn peer_replacement_with_directory_uses_a_new_inode() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, handle) = create(&alice, ROOT, "note", b"starting");
    alice.fsync_file(ino, handle).unwrap();

    let bob = project(&store, "bob", Arc::default());
    bob.remove(ROOT, "note".as_ref(), false).unwrap();
    bob.insert(ROOT, "note".as_ref(), Entry::Directory, None)
        .unwrap();
    bob.sync(false).unwrap();
    alice.sync(false).unwrap();

    assert_eq!(
        alice.getattr(ino, None).unwrap_err().raw_os_error(),
        Some(libc::ESTALE)
    );
    let fresh = alice.lookup(ROOT, "note".as_ref()).unwrap();
    assert_ne!(fresh.ino, ino);
    assert_eq!(fresh.kind, FileType::Directory);
    assert_eq!(alice.read(ino, handle, 0, 100).unwrap(), b"starting");
    alice.release(ino, handle).unwrap();
}

#[test]
fn removing_a_recreated_name_preserves_the_old_dirty_handle() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (old_inode, old_handle) = create(&alice, ROOT, "note", b"starting");
    alice.fsync_file(old_inode, old_handle).unwrap();
    alice.write(old_inode, old_handle, 0, b"old bytes").unwrap();

    let bob = project(&store, "bob", Arc::default());
    bob.remove(ROOT, "note".as_ref(), false).unwrap();
    bob.sync(false).unwrap();
    alice.sync(false).unwrap();
    assert!(alice.lookup(ROOT, "note".as_ref()).is_err());

    let (replacement, replaced_handle) = create(&alice, ROOT, "note", b"replacement");
    assert_ne!(old_inode, replacement);
    alice.remove(ROOT, "note".as_ref(), false).unwrap();
    alice.release(replacement, replaced_handle).unwrap();

    alice.fsync_file(old_inode, old_handle).unwrap();
    alice.release(old_inode, old_handle).unwrap();
    assert!(alice.lookup(ROOT, "note".as_ref()).is_err());
    assert_eq!(read(&alice, ROOT, "note.conflict-alice"), b"old bytes");
}

#[test]
fn observed_same_size_peer_edits_advance_file_timestamps() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, writer) = create(&alice, ROOT, "one", b"old");
    let (unchanged, second) = create(&alice, ROOT, "two", b"stable");
    alice.release(unchanged, second).unwrap();
    alice.fsync_file(ino, writer).unwrap();
    alice.release(ino, writer).unwrap();
    let original = alice.getattr(ino, None).unwrap();
    let stable = alice.getattr(unchanged, None).unwrap();

    let bob = project(&store, "bob", Arc::default());
    let bob_ino = bob.lookup(ROOT, "one".as_ref()).unwrap().ino;
    let handle = bob.open(bob_ino, OpenFlags(libc::O_RDWR)).unwrap();
    bob.write(bob_ino, handle, 0, b"new").unwrap();
    bob.fsync_file(bob_ino, handle).unwrap();
    alice.sync(false).unwrap();
    let updated = alice.getattr(ino, None).unwrap();
    assert_eq!(original.size, updated.size);
    assert!(updated.mtime > original.mtime);
    assert!(updated.ctime > original.ctime);
    assert_eq!(alice.getattr(ino, None).unwrap().mtime, updated.mtime);
    assert_eq!(alice.getattr(unchanged, None).unwrap().mtime, stable.mtime);
}

#[test]
fn unlink_and_rename_over_preserve_drafts_after_same_kind_peer_replacements() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (unlinked, unlink_writer) = create(&alice, ROOT, "unlink", b"starting");
    let (replaced, replace_writer) = create(&alice, ROOT, "replace", b"starting");
    alice.flush(unlinked, unlink_writer).unwrap();
    alice.fsync_file(replaced, replace_writer).unwrap();
    alice
        .write(unlinked, unlink_writer, 0, b"old edit")
        .unwrap();
    alice
        .write(replaced, replace_writer, 0, b"old edit")
        .unwrap();

    let bob = project(&store, "bob", Arc::default());
    for name in ["unlink", "replace"] {
        bob.remove(ROOT, name.as_ref(), false).unwrap();
        let (ino, handle) = create(&bob, ROOT, name, b"peer-new");
        bob.release(ino, handle).unwrap();
    }
    bob.sync(false).unwrap();
    alice.sync(false).unwrap();
    assert_eq!(alice.lookup(ROOT, "unlink".as_ref()).unwrap().ino, unlinked);
    assert_eq!(
        alice.lookup(ROOT, "replace".as_ref()).unwrap().ino,
        replaced
    );
    assert_eq!(read(&alice, ROOT, "unlink"), b"peer-new");
    assert_eq!(read(&alice, ROOT, "replace"), b"peer-new");

    alice.remove(ROOT, "unlink".as_ref(), false).unwrap();
    let (temporary, editor) = create(&alice, ROOT, "temp", b"editor");
    alice
        .rename((ROOT, "temp".as_ref()), (ROOT, "replace".as_ref()), false)
        .unwrap();
    alice.release(temporary, editor).unwrap();
    alice.release(unlinked, unlink_writer).unwrap();
    alice.fsync_file(replaced, replace_writer).unwrap();
    alice.release(replaced, replace_writer).unwrap();
    assert!(alice.lookup(ROOT, "unlink".as_ref()).is_err());
    assert_eq!(read(&alice, ROOT, "unlink.conflict-alice"), b"old edit");
    assert_eq!(read(&alice, ROOT, "replace"), b"editor");
    assert_eq!(read(&alice, ROOT, "replace.conflict-alice"), b"old edit");
}

#[test]
fn identical_peer_replacement_retains_unlink_semantics() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, writer) = create(&alice, ROOT, "note", b"starting");
    alice.fsync_file(ino, writer).unwrap();
    alice.write(ino, writer, 0, b"old edit").unwrap();

    let bob = project(&store, "bob", Arc::default());
    bob.remove(ROOT, "note".as_ref(), false).unwrap();
    bob.sync(false).unwrap();
    let (replacement, handle) = create(&bob, ROOT, "note", b"starting");
    bob.fsync_file(replacement, handle).unwrap();
    bob.release(replacement, handle).unwrap();
    alice.sync(false).unwrap();
    alice.sync(false).unwrap();
    assert_eq!(alice.workspace.revision(), bob.workspace.revision());
    assert_eq!(alice.lookup(ROOT, "note".as_ref()).unwrap().ino, ino);
    alice.remove(ROOT, "note".as_ref(), false).unwrap();
    assert_eq!(alice.read(ino, writer, 0, 100).unwrap(), b"old edit");
    alice.fsync_file(ino, writer).unwrap();
    alice.release(ino, writer).unwrap();
    assert!(alice.workspace.tree().unwrap().is_empty());
}

#[test]
fn clean_read_only_flush_skips_the_queue_after_validating_the_handle() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (ino, original) = create(&mounted, ROOT, "note", b"data");
    mounted.release(ino, original).unwrap();
    let reader = mounted.open(ino, OpenFlags(libc::O_RDONLY)).unwrap();
    let writer = mounted.open(ino, OpenFlags(libc::O_RDWR)).unwrap();

    mounted.flush(ino, reader).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 0);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    assert_eq!(
        mounted.flush(ROOT, reader).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    mounted.flush(ino, writer).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 2);

    thread::scope(|scope| {
        let state = mounted.state.lock().unwrap();
        let flush = scope.spawn(|| mounted.flush(ino, reader));
        mounted.flushes.wait_for_pending(1);
        drop(state);
        flush.join().unwrap().unwrap();
    });
    assert_eq!(mounted.flushes.queued_count(), 3);

    mounted.fsync_file(ino, reader).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 4);
    assert_eq!(store.latest().unwrap().revision, 1);
    mounted.release(ino, reader).unwrap();
    assert_eq!(
        mounted.flush(ino, reader).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(mounted.flushes.queued_count(), 5);
}

#[test]
fn read_only_flush_queues_for_a_reservation_and_a_mode_change() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (attr, handle) = mounted
        .insert(
            ROOT,
            "empty".as_ref(),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable: false,
            },
            Some(OpenFlags(libc::O_RDONLY)),
        )
        .unwrap();
    let handle = handle.unwrap();

    mounted.flush(attr.ino, handle).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 1);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);

    mounted
        .setattr(attr.ino, Some(handle), None, Some(0o755))
        .unwrap();
    mounted.flush(attr.ino, handle).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 2);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);

    mounted.flush(attr.ino, handle).unwrap();
    assert_eq!(mounted.flushes.queued_count(), 2);
    let recovered = project(&store, "alice", journal);
    let stored = recovered.lookup(ROOT, "empty".as_ref()).unwrap();
    assert_eq!((stored.size, stored.perm), (0, 0o755));
}

#[test]
fn combined_create_and_write_checkpoints_once_with_final_bytes() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (ino, handle) = create(&mounted, ROOT, "note", b"first write");
    assert!(mounted.workspace.dirty());
    assert_eq!(mounted.getattr(ino, Some(handle)).unwrap().size, 11);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 0);

    mounted.flush(ino, handle).unwrap();
    mounted.flush(ino, handle).unwrap();
    mounted.release(ino, handle).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    assert_eq!(store.latest().unwrap().revision, 0);
    drop(mounted);

    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "note"), b"first write");
}

#[test]
fn clean_read_only_create_is_journaled_by_release_without_flush() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (attr, handle) = mounted
        .insert(
            ROOT,
            "empty".as_ref(),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable: true,
            },
            Some(OpenFlags(libc::O_RDONLY)),
        )
        .unwrap();
    let handle = handle.unwrap();
    assert_eq!(attr.size, 0);
    assert_eq!(journal.saves.load(Ordering::Relaxed), 0);
    assert_eq!(
        mounted
            .write(attr.ino, handle, 0, b"write")
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EBADF)
    );

    mounted.release(attr.ino, handle).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 1);
    drop(mounted);
    let recovered = project(&store, "alice", journal);
    assert_eq!(read(&recovered, ROOT, "empty"), b"");
    assert_eq!(
        recovered.lookup(ROOT, "empty".as_ref()).unwrap().perm,
        0o755
    );
}

#[test]
fn clean_creates_publish_on_fsync_background_sync_and_shutdown() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let (explicit, handle) = create(&mounted, ROOT, "explicit", b"");
    assert_eq!(journal.saves.load(Ordering::Relaxed), 0);
    mounted.fsync_file(explicit, handle).unwrap();
    assert_eq!(store.latest().unwrap().revision, 1);
    let saves = journal.saves.load(Ordering::Relaxed);
    mounted.flush(explicit, handle).unwrap();
    mounted.release(explicit, handle).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), saves);

    let (periodic, handle) = create(&mounted, ROOT, "periodic", b"");
    mounted.sync(false).unwrap();
    assert_eq!(store.latest().unwrap().revision, 2);
    let saves = journal.saves.load(Ordering::Relaxed);
    mounted.release(periodic, handle).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), saves);

    create(&mounted, ROOT, "shutdown", b"");
    mounted.sync(true).unwrap();
    assert_eq!(store.latest().unwrap().revision, 3);
    let peer = project(&store, "bob", Arc::default());
    for name in ["explicit", "periodic", "shutdown"] {
        assert_eq!(read(&peer, ROOT, name), b"");
    }
}

#[test]
fn directory_and_regular_node_creation_remain_durable_before_return() {
    let store = Arc::new(StoreMemory::default());
    let journal = Arc::new(JournalMemory::default());
    let mounted = project(&store, "alice", journal.clone());
    let file = Entry::File {
        blob: local_blob(Vec::new()),
        executable: false,
    };

    journal.unavailable.store(true, Ordering::Relaxed);
    assert!(
        mounted
            .insert(ROOT, "dir".as_ref(), Entry::Directory, None)
            .is_err()
    );
    assert!(
        mounted
            .insert(ROOT, "node".as_ref(), file.clone(), None)
            .is_err()
    );
    assert!(mounted.workspace.tree().unwrap().is_empty());

    journal.unavailable.store(false, Ordering::Relaxed);
    mounted
        .insert(ROOT, "dir".as_ref(), Entry::Directory, None)
        .unwrap();
    mounted.insert(ROOT, "node".as_ref(), file, None).unwrap();
    assert_eq!(journal.saves.load(Ordering::Relaxed), 2);
    drop(mounted);

    let recovered = project(&store, "alice", journal);
    assert_eq!(
        recovered.lookup(ROOT, "dir".as_ref()).unwrap().kind,
        FileType::Directory
    );
    assert_eq!(read(&recovered, ROOT, "node"), b"");
}

#[test]
fn spec_chunk_004_stale_writer() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let original = vec![1; CHUNK_BYTES * 3];
    let (ino, writer) = create(&alice, ROOT, "note", &original);
    alice.fsync_file(ino, writer).unwrap();
    let bob = project(&store, "bob", Arc::default());
    let peer = bob.lookup(ROOT, "note".as_ref()).unwrap().ino;
    let peer_writer = bob.open(peer, OpenFlags(libc::O_RDWR)).unwrap();

    alice.write(ino, writer, 5, b"alice").unwrap();
    alice.flush(ino, writer).unwrap();
    bob.write(peer, peer_writer, 2 * CHUNK_BYTES as u64 + 5, b"bob")
        .unwrap();
    bob.fsync_file(peer, peer_writer).unwrap();
    alice.fsync_file(ino, writer).unwrap();

    let mut ours = original.clone();
    ours[5..10].copy_from_slice(b"alice");
    let mut theirs = original;
    theirs[2 * CHUNK_BYTES + 5..2 * CHUNK_BYTES + 8].copy_from_slice(b"bob");
    assert_eq!(alice.read(ino, writer, 0, u32::MAX).unwrap(), ours);
    let head = store.latest().unwrap();
    for (path, expected) in [("note", theirs), ("note.conflict-alice", ours)] {
        let Entry::File { blob, .. } = &head.tree[path] else {
            panic!("expected a file at {path}");
        };
        assert_eq!(&*alice.workspace.read(blob).unwrap(), expected);
    }
    assert_eq!(head.tree.len(), 2);
}

#[test]
fn spec_chunk_004_repeated_flush() {
    let store = Arc::new(StoreMemory::default());
    let mounted = project(&store, "alice", Arc::default());
    let batch = vec![1; MAX_PENDING_BYTES / 2 + CHUNK_BYTES];
    let end = batch.len() as u64;
    let (ino, writer) = create(&mounted, ROOT, "large", &batch);
    for _ in 0..2 {
        mounted.flush(ino, writer).unwrap();
    }
    assert_eq!(store.latest().unwrap().revision, 0);
    assert_eq!(
        mounted.write(ino, writer, end, &batch).unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    assert_eq!(mounted.getattr(ino, Some(writer)).unwrap().size, end);

    let (publishing, resume) = Gate::pause(&store.publishing);
    thread::scope(|scope| {
        let first = scope.spawn(|| mounted.fsync_file(ino, writer));
        publishing.recv_timeout(Duration::from_secs(10)).unwrap();
        mounted.write(ino, writer, 0, b"kept").unwrap();
        mounted.flush(ino, writer).unwrap();
        resume.send(()).unwrap();
        first.join().unwrap().unwrap();
    });
    assert_eq!(store.latest().unwrap().revision, 1);
    assert_eq!(store.published_bytes(1), end);
    assert_eq!(mounted.read(ino, writer, 0, 4).unwrap(), b"kept");

    mounted.write(ino, writer, end, &batch).unwrap();
    mounted.fsync_file(ino, writer).unwrap();
    assert_eq!(mounted.getattr(ino, Some(writer)).unwrap().size, end * 2);
    assert_eq!(store.published_bytes(2), end + CHUNK_BYTES as u64);
    mounted.write(ino, writer, end * 2, b"end").unwrap();
    mounted.fsync_file(ino, writer).unwrap();
    assert_eq!(store.published_bytes(3), 3);
    mounted.flush(ino, writer).unwrap();
    mounted.fsync_file(ino, writer).unwrap();
    assert_eq!(store.latest().unwrap().revision, 3);
}

#[test]
fn spec_chunk_004_truncate() {
    let store = Arc::new(StoreMemory::default());
    let mounted = project(&store, "alice", Arc::default());
    let original = vec![1; CHUNK_BYTES * 3];
    let (ino, writer) = create(&mounted, ROOT, "note", &original);
    mounted.fsync_file(ino, writer).unwrap();
    let (reading, resume) = Gate::pause(&store.reading);

    let retained = CHUNK_BYTES as u64;
    let offset = CHUNK_BYTES as u64 * 2 + 17;
    thread::scope(|scope| {
        let write = scope.spawn(|| mounted.write(ino, writer, offset, b"edit"));
        reading.recv_timeout(Duration::from_secs(10)).unwrap();
        mounted
            .setattr(ino, Some(writer), Some(retained), None)
            .unwrap();
        assert_eq!(mounted.getattr(ino, Some(writer)).unwrap().size, retained);
        resume.send(()).unwrap();
        assert_eq!(write.join().unwrap().unwrap(), 4);
    });
    mounted.fsync_file(ino, writer).unwrap();

    let mut expected = original[..CHUNK_BYTES].to_vec();
    expected.resize(offset as usize, 0);
    expected.extend_from_slice(b"edit");
    assert_eq!(mounted.read(ino, writer, 0, u32::MAX).unwrap(), expected);
    let Entry::File { blob, .. } = &store.latest().unwrap().tree["note"] else {
        panic!("expected a file");
    };
    assert_eq!(&*mounted.workspace.read(blob).unwrap(), expected);
    assert_eq!(store.published_bytes(2), offset + 4 - retained);
}

#[test]
fn append_after_publication_conflict_reuses_stored_chunks() {
    let store = Arc::new(StoreMemory::default());
    let alice = project(&store, "alice", Arc::default());
    let (ino, empty) = create(&alice, ROOT, "large", b"");
    alice.fsync_file(ino, empty).unwrap();
    alice.release(ino, empty).unwrap();
    let bob = project(&store, "bob", Arc::default());
    let peer = bob.lookup(ROOT, "large".as_ref()).unwrap().ino;
    let peer_writer = bob.open(peer, OpenFlags(libc::O_RDWR)).unwrap();
    let writer = alice
        .open(ino, OpenFlags(libc::O_RDWR | libc::O_APPEND))
        .unwrap();

    let batch = vec![1; MAX_PENDING_BYTES];
    alice.write(ino, writer, 0, &batch).unwrap();
    alice.flush(ino, writer).unwrap();
    bob.write(peer, peer_writer, 0, b"peer").unwrap();
    bob.fsync_file(peer, peer_writer).unwrap();
    alice.fsync_file(ino, writer).unwrap();
    assert_eq!(store.latest().unwrap().revision, 3);
    let len = batch.len() as u64;
    assert_eq!(store.published_bytes(3), len);

    alice.write(ino, writer, 0, b"tail").unwrap();
    alice.fsync_file(ino, writer).unwrap();
    assert_eq!(store.published_bytes(4), 4);
    assert_eq!(read(&alice, ROOT, "large"), b"peer");
    let head = store.latest().unwrap();
    let appended = head
        .tree
        .values()
        .find_map(|entry| match entry {
            Entry::File { blob, .. } if blob.size() == len + 4 => Some(blob),
            _ => None,
        })
        .unwrap();
    let bytes = alice.workspace.read(appended).unwrap();
    assert_eq!(&bytes[..batch.len()], batch);
    assert_eq!(&bytes[batch.len()..], b"tail");
}

fn cached_read_view(project: &Project, handle: FileHandle) -> Option<Arc<ReadView>> {
    let file = Arc::clone(&project.state.lock().unwrap().files[&handle]);
    file.lock().unwrap().cached_read_view().cloned()
}

#[test]
fn spec_chunk_007_read_plan() {
    let store = Arc::new(StoreMemory::default());
    let mounted = project(&store, "writer", Arc::default());
    let mut bytes = vec![1; CHUNK_BYTES];
    bytes.push(2);
    let (ino, writer) = create(&mounted, ROOT, "note", &bytes);
    mounted.fsync_file(ino, writer).unwrap();
    assert!(cached_read_view(&mounted, writer).is_none());

    assert_eq!(
        mounted
            .read(ino, writer, CHUNK_BYTES as u64 - 1, 2)
            .unwrap(),
        [1, 2]
    );
    let first = cached_read_view(&mounted, writer).unwrap();
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    assert_eq!(
        mounted.read(ino, writer, CHUNK_BYTES as u64, 32).unwrap(),
        [2]
    );
    let again = cached_read_view(&mounted, writer).unwrap();
    assert!(Arc::ptr_eq(&first, &again));
    assert_eq!(store.reads.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_chunk_007_changed_file() {
    let store = Arc::new(StoreMemory::default());
    let mounted = project(&store, "writer", Arc::default());
    let (ino, writer) = create(&mounted, ROOT, "note", &vec![1; CHUNK_BYTES + 1]);
    mounted.fsync_file(ino, writer).unwrap();
    let (reading, resume) = Gate::pause(&store.reading);

    thread::scope(|scope| {
        let old_reader = scope.spawn(|| mounted.read(ino, writer, 0, 1));
        reading.recv_timeout(Duration::from_secs(10)).unwrap();
        let old = cached_read_view(&mounted, writer).unwrap();

        mounted
            .write(ino, writer, 0, &vec![2; CHUNK_BYTES])
            .unwrap();
        assert!(cached_read_view(&mounted, writer).is_none());
        assert_eq!(mounted.read(ino, writer, 0, 1).unwrap(), [2]);
        let edited = cached_read_view(&mounted, writer).unwrap();
        assert!(!Arc::ptr_eq(&old, &edited));

        resume.send(()).unwrap();
        assert_eq!(old_reader.join().unwrap().unwrap(), [1]);
        assert_eq!(mounted.workspace.read_view(&old, 0, 1).unwrap(), [1]);
    });

    mounted.flush(ino, writer).unwrap();
    assert!(cached_read_view(&mounted, writer).is_none());
    let previous_reads = store.reads.load(Ordering::Relaxed);
    assert_eq!(mounted.read(ino, writer, 0, 1).unwrap(), [2]);
    let local = cached_read_view(&mounted, writer).unwrap();
    assert_eq!(store.reads.load(Ordering::Relaxed), previous_reads);

    mounted.sync_workspace().unwrap();
    assert!(cached_read_view(&mounted, writer).is_none());
    assert_eq!(mounted.read(ino, writer, 0, 1).unwrap(), [2]);
    let published = cached_read_view(&mounted, writer).unwrap();
    assert_eq!(store.reads.load(Ordering::Relaxed), previous_reads + 1);
    assert!(!Arc::ptr_eq(&local, &published));
    assert_eq!(mounted.workspace.read_view(&local, 0, 1).unwrap(), [2]);
    assert_eq!(store.reads.load(Ordering::Relaxed), previous_reads + 1);
}
