use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use fuser::{FileHandle, FileType, INodeNo, OpenFlags};
use nessa_storage_project::{
    Blob, Entry, Journal, Pending, Publish, Snapshot, Span, Store, Workspace, local_blob,
};

use super::{Attributes, Project};

const ROOT: INodeNo = INodeNo::ROOT;

#[derive(Default)]
struct JournalMemory {
    pending: Mutex<Option<Pending>>,
    unavailable: AtomicBool,
    saves: AtomicUsize,
}

impl Journal for JournalMemory {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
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

#[derive(Default)]
struct StoreMemory(Mutex<History>);

impl Store for StoreMemory {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .snapshots
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, last)| last.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        Ok(self.0.lock().unwrap().snapshots.get(&revision).cloned())
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        let mut history = self.0.lock().unwrap();
        if history.snapshots.contains_key(&candidate.revision) {
            return Ok(Publish::Occupied);
        }
        let mut snapshot = candidate.clone();
        let mut offset = 0;
        for entry in snapshot.tree.values_mut() {
            if let Entry::File { blob, .. } = entry
                && let Blob::Local { data, digest } = blob
            {
                let span = Span {
                    revision: candidate.revision,
                    offset,
                    size: data.len() as u64,
                    digest: *digest,
                };
                history.bytes.insert(span, Arc::clone(data));
                offset += span.size;
                *blob = Blob::Stored(span);
            }
        }
        history
            .snapshots
            .insert(snapshot.revision, snapshot.clone());
        Ok(Publish::Created(snapshot))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.0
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
    let entries = project
        .state
        .lock()
        .unwrap()
        .directory(sub.ino, listing)
        .unwrap();
    assert_eq!(
        &*entries,
        &[
            (sub.ino, FileType::Directory, ".".into()),
            (dir.ino, FileType::Directory, "..".into()),
            (file, FileType::RegularFile, "app".into()),
        ]
    );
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
    assert!(project.workspace.tree().is_empty());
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
    assert!(alice.workspace.tree().is_empty());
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
    assert!(mounted.workspace.tree().is_empty());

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
