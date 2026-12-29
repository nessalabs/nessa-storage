use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::ops::Bound::{Included, Unbounded};
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::time::UNIX_EPOCH;

use nessa_storage_project::{
    Blob, CHUNK_BYTES, IndexPublish, ProjectIndex, ProjectRoot, Publish, Snapshot, Span, Store,
    Tree, chunks_blob, digest,
};

use super::*;

const ROOT: INodeNo = INodeNo::ROOT;
const READ: OpenFlags = OpenFlags(libc::O_RDONLY);

#[derive(Default)]
struct Memory {
    reads: Mutex<Vec<Span>>,
    payload: Mutex<BTreeMap<Span, Arc<[u8]>>>,
    head: Mutex<Option<ProjectRoot>>,
    opens: AtomicUsize,
}

impl Memory {
    fn store(&self, revision: u64, offset: u64, bytes: &[u8]) -> Span {
        let span = Span {
            revision,
            offset,
            size: bytes.len() as u64,
            digest: digest(bytes),
        };
        self.payload.lock().unwrap().insert(span, Arc::from(bytes));
        span
    }
}

impl Store for Memory {
    fn claim(&self, _: Option<[u8; 32]>) -> io::Result<()> {
        unreachable!()
    }

    fn latest(&self) -> io::Result<Snapshot> {
        unreachable!()
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        unreachable!()
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        let revision = revision.expect("snapshot mount only selects a numbered revision");
        self.opens.fetch_add(1, Ordering::Relaxed);
        Ok(self
            .head
            .lock()
            .unwrap()
            .as_ref()
            .filter(|root| root.revision() == revision)
            .cloned())
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        unreachable!()
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.lock().unwrap().push(span);
        self.payload
            .lock()
            .unwrap()
            .get(&span)
            .cloned()
            .ok_or_else(|| os(libc::ENOENT))
    }
}

#[derive(Default)]
struct Index {
    entries: Tree,
    unavailable: AtomicBool,
    lookup_error: AtomicI32,
    lookups: AtomicUsize,
}

impl ProjectIndex for Index {
    fn revision(&self) -> u64 {
        1
    }

    fn author(&self) -> &str {
        "fixture"
    }

    fn fingerprint(&self) -> [u8; 32] {
        [1; 32]
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let error = self.lookup_error.load(Ordering::Relaxed);
        if error != 0 {
            return Err(os(error));
        }
        Ok(self.entries.get(path).cloned())
    }

    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::TimedOut.into());
        }
        assert!(limit <= 256);
        Ok(self
            .entries
            .range::<str, _>((Included(start), Unbounded))
            .take(limit)
            .map(|(path, entry)| (path.clone(), entry.clone()))
            .collect())
    }

    fn publish(&self, _: &Tree, _: &Snapshot) -> io::Result<IndexPublish> {
        unreachable!()
    }

    fn matches(&self, _: &Tree, _: &Snapshot, _: &ProjectRoot) -> io::Result<bool> {
        unreachable!()
    }
}

fn file(span: Span) -> Entry {
    Entry::File {
        blob: Blob::Stored(span),
        executable: true,
    }
}

fn root(revision: u64, tree: Tree) -> Snapshot {
    Snapshot {
        revision,
        author: "fixture".into(),
        tree,
    }
}

fn mount(store: Arc<Memory>, root: ProjectRoot) -> SnapshotMount {
    let revision = NonZeroU64::new(root.revision()).unwrap();
    *store.head.lock().unwrap() = Some(root);
    let published = PublishedView::open(store, revision).unwrap();
    SnapshotMount::new(
        published,
        Attributes {
            now: UNIX_EPOCH,
            uid: 10,
            gid: 20,
        },
    )
}

fn flat(store: Arc<Memory>, tree: Tree) -> SnapshotMount {
    mount(store, ProjectRoot::Flat(root(1, tree)))
}

fn lookup(mount: &SnapshotMount, name: &str) -> FileAttr {
    mount.lookup(ROOT, OsStr::new(name)).unwrap().unwrap()
}

#[test]
fn spec_dentry_001_missing() {
    let revision = flat(
        Arc::new(Memory::default()),
        [
            ("dir".into(), Entry::Directory),
            ("other".into(), Entry::Directory),
        ]
        .into(),
    );
    let parent = lookup(&revision, "dir").ino;
    for _ in 0..2 {
        assert!(
            revision
                .lookup(parent, OsStr::new("absent"))
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(lookup(&revision, "other").ino.0, parent.0 + 1);
    let mut state = revision.state.lock().unwrap();
    state.forget(parent, 1);
    assert!(state.binding(parent).is_err());
}

#[test]
fn spec_dentry_001_errors() {
    let store = Arc::new(Memory::default());
    let span = store.store(1, 0, b"bytes");
    let index = Arc::new(Index {
        entries: [
            ("dir".into(), Entry::Directory),
            ("file".into(), file(span)),
        ]
        .into(),
        ..Index::default()
    });
    let revision = mount(store, ProjectRoot::Paged(index.clone()));
    let file = lookup(&revision, "file").ino;
    let failure = revision.lookup(file, OsStr::new("absent")).unwrap_err();
    assert_eq!(failure.raw_os_error(), Some(libc::ENOTDIR));
    let forgotten = lookup(&revision, "dir").ino;
    let (missing, stale) = {
        let mut state = revision.state.lock().unwrap();
        state.forget(forgotten, 1);
        (
            state.reference("missing-parent", FileType::Directory),
            state.reference("file", FileType::Directory),
        )
    };
    for (parent, expected) in [
        (forgotten, libc::ENOENT),
        (missing, libc::ENOENT),
        (stale, libc::ESTALE),
    ] {
        let failure = revision.lookup(parent, OsStr::new("absent")).unwrap_err();
        assert_eq!(failure.raw_os_error(), Some(expected));
    }
    for name in [OsStr::new("a/b"), OsStr::from_bytes(b"\xff")] {
        let failure = revision.lookup(ROOT, name).unwrap_err();
        assert_eq!(failure.raw_os_error(), Some(libc::EINVAL));
    }
    let dir = lookup(&revision, "dir").ino;
    for error in [libc::ENOENT, libc::ETIMEDOUT] {
        index.lookup_error.store(error, Ordering::Relaxed);
        for parent in [ROOT, dir] {
            let failure = revision.lookup(parent, OsStr::new("absent")).unwrap_err();
            assert_eq!(failure.raw_os_error(), Some(error));
        }
    }
    index.lookup_error.store(0, Ordering::Relaxed);
    assert!(
        revision
            .lookup(dir, OsStr::new("absent"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn spec_dentry_001_revision() {
    let store = Arc::new(Memory::default());
    let first = flat(store.clone(), Tree::new());
    let name = OsStr::new("added");
    assert!(first.lookup(ROOT, name).unwrap().is_none());

    let second = mount(
        store,
        ProjectRoot::Flat(root(2, [("added".into(), Entry::Directory)].into())),
    );
    assert!(first.lookup(ROOT, name).unwrap().is_none());
    assert_eq!(lookup(&second, "added").kind, FileType::Directory);
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires /dev/fuse and permission to mount"]
fn linux_kernel_caches_only_confirmed_snapshot_misses() {
    let index = Arc::new(Index::default());
    let revision = mount(
        Arc::new(Memory::default()),
        ProjectRoot::Paged(index.clone()),
    );
    let mountpoint = tempfile::tempdir().unwrap();
    let mount = fuser::spawn_mount(revision, mountpoint.path(), &config()).unwrap();
    let missing = mountpoint.path().join("absent");
    let unreadable = mountpoint.path().join("unreadable");
    for _ in 0..2 {
        let failure = std::fs::metadata(&missing).unwrap_err();
        assert_eq!(failure.raw_os_error(), Some(libc::ENOENT));
    }
    assert_eq!(index.lookups.load(Ordering::Relaxed), 1);

    index.lookup_error.store(libc::ENOENT, Ordering::Relaxed);
    for _ in 0..2 {
        let failure = std::fs::metadata(&unreadable).unwrap_err();
        assert_eq!(failure.raw_os_error(), Some(libc::ENOENT));
    }
    assert_eq!(index.lookups.load(Ordering::Relaxed), 3);
    mount.umount_and_join().unwrap();
}

#[test]
fn spec_pinned_002_stable() {
    let store = Arc::new(Memory::default());
    let old = file(store.store(1, 0, b"original"));
    let mount = flat(store.clone(), [("file".into(), old)].into());
    let attr = lookup(&mount, "file");
    let first = mount.open(attr.ino, READ).unwrap();

    let latest = file(store.store(2, 0, b"replacement"));
    *store.head.lock().unwrap() = Some(ProjectRoot::Flat(root(
        2,
        [("file".into(), latest.clone()), ("new".into(), latest)].into(),
    )));

    let same = lookup(&mount, "file");
    assert_eq!(
        (same.ino, same.size, same.mtime),
        (attr.ino, attr.size, attr.mtime)
    );
    assert!(mount.lookup(ROOT, OsStr::new("new")).unwrap().is_none());
    let second = mount.open(same.ino, READ).unwrap();
    for handle in [first, second] {
        assert_eq!(mount.read(same.ino, handle, 0, 16).unwrap(), b"original");
        mount.release(same.ino, handle).unwrap();
    }
    assert_eq!(store.opens.load(Ordering::Relaxed), 1);
    assert!(SNAPSHOT_TTL > Duration::ZERO);
    assert!(FILE_FLAGS.contains(FopenFlags::FOPEN_KEEP_CACHE));
    assert!(!FILE_FLAGS.contains(FopenFlags::FOPEN_DIRECT_IO));
    #[cfg(target_os = "linux")]
    assert!(FILE_FLAGS.contains(FopenFlags::FOPEN_NOFLUSH));
}

#[test]
fn spec_pinned_002_access() {
    let options = config().mount_options;
    assert!(options.contains(&MountOption::RO));
    assert!(options.contains(&MountOption::DefaultPermissions));
    assert!(!options.contains(&MountOption::RW));
    let store = Arc::new(Memory::default());
    let span = store.store(1, 0, b"bytes");
    let mount = flat(
        store.clone(),
        [
            ("file".into(), file(span)),
            (
                "plain".into(),
                Entry::File {
                    blob: Blob::Stored(span),
                    executable: false,
                },
            ),
        ]
        .into(),
    );

    let exe = lookup(&mount, "file");
    let plain = lookup(&mount, "plain");
    assert_eq!((exe.perm, exe.uid, exe.gid), (0o555, 10, 20));
    assert_eq!(plain.perm, 0o444);
    assert_eq!(mount.getattr(ROOT, None).unwrap().perm, 0o555);

    for flags in [
        libc::O_WRONLY,
        libc::O_RDWR,
        libc::O_RDONLY | libc::O_TRUNC,
        libc::O_RDONLY | libc::O_CREAT,
    ] {
        assert_eq!(
            mount
                .open(exe.ino, OpenFlags(flags))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EROFS)
        );
        assert_eq!(
            mount
                .opendir(ROOT, OpenFlags(flags))
                .unwrap_err()
                .raw_os_error(),
            Some(libc::EROFS)
        );
    }
    assert!(store.reads.lock().unwrap().is_empty());
}

#[test]
fn spec_pinned_002_handles() {
    let store = Arc::new(Memory::default());
    let span = store.store(1, 0, b"bytes");
    let mount = flat(store, [("file".into(), file(span))].into());
    let ino = lookup(&mount, "file").ino;
    let handle = mount.open(ino, READ).unwrap();

    mount.state.lock().unwrap().forget(ino, 1);
    assert_eq!(mount.getattr(ino, Some(handle)).unwrap().size, 5);
    for result in [
        mount.read(ROOT, handle, 0, 2).map(|_| ()),
        mount.release(ROOT, handle),
    ] {
        assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EBADF));
    }
    assert_eq!(mount.read(ino, handle, 0, 2).unwrap(), b"by");
    mount.release(ino, handle).unwrap();
    assert_eq!(
        mount.read(ino, handle, 0, 2).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(
        mount.getattr(ino, None).unwrap_err().raw_os_error(),
        Some(libc::ENOENT)
    );
    assert_ne!(lookup(&mount, "file").ino, ino);
}

#[test]
fn spec_pinned_002_range() {
    let store = Arc::new(Memory::default());
    let first = store.store(1, 0, &vec![b'a'; CHUNK_BYTES]);
    let last = store.store(1, CHUNK_BYTES as u64, b"bc");
    let blob = chunks_blob(vec![Blob::Stored(first), Blob::Stored(last)]).unwrap();
    let mount = flat(
        store.clone(),
        [(
            "file".into(),
            Entry::File {
                blob,
                executable: false,
            },
        )]
        .into(),
    );
    let ino = lookup(&mount, "file").ino;
    let handle = mount.open(ino, READ).unwrap();
    assert!(store.reads.lock().unwrap().is_empty());
    assert_eq!(
        mount.read(ino, handle, CHUNK_BYTES as u64 - 1, 10).unwrap(),
        b"abc"
    );
    assert!(
        mount
            .read(ino, handle, CHUNK_BYTES as u64 + 2, 10)
            .unwrap()
            .is_empty()
    );
    assert_eq!(*store.reads.lock().unwrap(), [first, last]);
}

#[test]
fn spec_pinned_002_directory() {
    let store = Arc::new(Memory::default());
    let index = Arc::new(Index {
        entries: (0..300)
            .map(|id| (format!("entry{id:03}"), Entry::Directory))
            .collect(),
        ..Index::default()
    });
    let mount = mount(store, ProjectRoot::Paged(index));
    let first = mount.opendir(ROOT, READ).unwrap();
    let second = mount.opendir(ROOT, READ).unwrap();
    let list = |handle, offset, limit| {
        let mut entries = Vec::new();
        mount
            .read_directory(ROOT, handle, offset, |ino, next, kind, name| {
                if entries.len() == limit {
                    return false;
                }
                entries.push((ino, next, kind, name.to_owned()));
                true
            })
            .unwrap();
        entries
    };
    let all = list(second, 0, usize::MAX);
    let mut resumed = list(first, 0, 257);
    resumed.extend(list(first, 257, usize::MAX));
    assert_eq!(resumed, all);
    assert_eq!(list(first, 1, 3), all[1..4]);
    assert_eq!(all.len(), 302);
    assert_eq!(all[0].3, ".");
    assert_eq!(all[1].3, "..");
    assert_eq!(all[301].3, "entry299");
    mount
        .state
        .lock()
        .unwrap()
        .close_directory(ROOT, first)
        .unwrap();
    assert_eq!(
        mount
            .read_directory(ROOT, first, 0, |_, _, _, _| true)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EBADF)
    );
    #[cfg(target_os = "linux")]
    assert!(DIRECTORY_FLAGS.contains(FopenFlags::FOPEN_CACHE_DIR | FopenFlags::FOPEN_KEEP_CACHE));
}

#[test]
fn spec_pinned_002_errors() {
    let store = Arc::new(Memory::default());
    let span = store.store(1, 0, b"bytes");
    let index = Arc::new(Index {
        entries: [("file".into(), file(span))].into(),
        unavailable: AtomicBool::new(true),
        ..Index::default()
    });
    let mount = mount(store.clone(), ProjectRoot::Paged(index.clone()));
    let dir = mount.opendir(ROOT, READ).unwrap();
    let offset = 2;
    assert_eq!(
        mount
            .read_directory(ROOT, dir, offset, |_, _, _, _| true)
            .unwrap_err()
            .kind(),
        io::ErrorKind::TimedOut
    );
    index.unavailable.store(false, Ordering::Relaxed);
    let mut listed = Vec::new();
    mount
        .read_directory(ROOT, dir, offset, |_, _, _, name| {
            listed.push(name.to_owned());
            true
        })
        .unwrap();
    assert_eq!(listed, ["file"]);

    let ino = lookup(&mount, "file").ino;
    let handle = mount.open(ino, READ).unwrap();
    let original = store.payload.lock().unwrap().remove(&span).unwrap();
    assert_eq!(
        mount.read(ino, handle, 0, 2).unwrap_err().raw_os_error(),
        Some(libc::ENOENT)
    );
    store
        .payload
        .lock()
        .unwrap()
        .insert(span, Arc::from(&b"wrong"[..]));
    assert_eq!(
        mount.read(ino, handle, 0, 2).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    store.payload.lock().unwrap().insert(span, original);
    assert_eq!(mount.read(ino, handle, 0, 2).unwrap(), b"by");
}

#[test]
fn spec_pinned_003_handleless() {
    let store = Arc::new(Memory::default());
    let prefix = store.store(1, 0, &vec![b'a'; CHUNK_BYTES]);
    let tail = store.store(1, CHUNK_BYTES as u64, b"original");
    let blob = chunks_blob(vec![Blob::Stored(prefix), Blob::Stored(tail)]).unwrap();
    let original = Entry::File {
        blob,
        executable: false,
    };
    let mut mount = flat(store.clone(), [("file".into(), original)].into());
    mount.no_open = true;
    let ino = lookup(&mount, "file").ino;
    let latest = file(store.store(2, 0, b"replacement"));
    *store.head.lock().unwrap() =
        Some(ProjectRoot::Flat(root(2, [("file".into(), latest)].into())));

    assert_eq!(
        mount.open(ino, READ).unwrap_err().raw_os_error(),
        Some(libc::ENOSYS)
    );
    assert_eq!(
        mount
            .open(ino, OpenFlags(libc::O_TRUNC))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EROFS)
    );
    assert_eq!(
        mount.getattr(ino, Some(HANDLELESS)).unwrap().size,
        CHUNK_BYTES as u64 + 8
    );
    assert_eq!(
        mount
            .read(ino, HANDLELESS, CHUNK_BYTES as u64 - 1, 4)
            .unwrap(),
        b"aori"
    );
    let (_, cached) = mount.last_read_view.lock().unwrap().clone().unwrap();
    assert_eq!(
        mount
            .read(ino, HANDLELESS, CHUNK_BYTES as u64 + 1, 3)
            .unwrap(),
        b"rig"
    );
    let (_, reused) = mount.last_read_view.lock().unwrap().clone().unwrap();
    assert!(Arc::ptr_eq(&cached, &reused));
    for (inode, handle) in [(ino, FileHandle(1)), (ROOT, HANDLELESS)] {
        assert_eq!(
            mount.read(inode, handle, 0, 3).unwrap_err().raw_os_error(),
            Some(libc::EBADF)
        );
    }
    assert_eq!(
        mount.flush(ino, HANDLELESS).unwrap_err().raw_os_error(),
        Some(libc::ENOSYS)
    );
    mount.state.lock().unwrap().forget(ino, 1);
    assert_eq!(
        mount
            .read(ino, HANDLELESS, 0, 3)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOENT)
    );
}
