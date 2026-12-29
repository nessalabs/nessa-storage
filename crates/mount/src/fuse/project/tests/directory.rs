use std::io;
use std::ops::Bound::{Included, Unbounded};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};

use fuser::{FileHandle, INodeNo, OpenFlags};
use nessa_storage_project::{
    Entry, IndexPin, IndexPublish, MAX_ENTRIES, MAX_PAGED_ENTRIES, ProjectIndex, ProjectRoot,
    Publish, Snapshot, Span, Store, Tree, Workspace, local_blob,
};

use super::{Attributes, Gate, JournalMemory, Project, ROOT, StoreMemory, project};

struct IndexMemory {
    entries: Tree,
    scans: Mutex<Vec<(String, usize)>>,
    unavailable: AtomicBool,
    reading: Mutex<Option<Gate>>,
    point_reading: Mutex<Option<Gate>>,
    point_unavailable: AtomicBool,
    pins: Arc<AtomicUsize>,
}

impl IndexMemory {
    fn named(count: usize) -> Arc<Self> {
        Arc::new(Self {
            entries: (0..count)
                .map(|index| (name(index), Entry::Directory))
                .collect(),
            scans: Mutex::default(),
            unavailable: AtomicBool::default(),
            reading: Mutex::default(),
            point_reading: Mutex::default(),
            point_unavailable: AtomicBool::default(),
            pins: Arc::default(),
        })
    }
}

impl ProjectIndex for IndexMemory {
    fn revision(&self) -> u64 {
        1
    }

    fn author(&self) -> &str {
        "alice"
    }

    fn fingerprint(&self) -> [u8; 32] {
        [1; 32]
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        Gate::wait(&self.point_reading);
        if self.point_unavailable.load(Ordering::Relaxed) && self.pins.load(Ordering::Relaxed) == 0
        {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(self.entries.get(path).cloned())
    }

    fn pin(&self, _: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        self.pins.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Arc::new(Pin(self.pins.clone()))))
    }

    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        self.scans.lock().unwrap().push((start.to_owned(), limit));
        Gate::wait(&self.reading);
        if !start.is_empty() && self.unavailable.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::TimedOut.into());
        }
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

struct Pin(Arc<AtomicUsize>);

impl IndexPin for Pin {}

impl Drop for Pin {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct PagedStore(Arc<IndexMemory>);

impl Store for PagedStore {
    fn latest(&self) -> io::Result<Snapshot> {
        unreachable!()
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        unreachable!()
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        Ok(revision
            .is_none_or(|revision| revision == self.0.revision())
            .then(|| ProjectRoot::Paged(self.0.clone())))
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        unreachable!()
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        unreachable!()
    }
}

fn name(index: usize) -> String {
    format!("entry{index:04}")
}

fn paged_project(index: &Arc<IndexMemory>) -> Project {
    let workspace = Workspace::open(
        Arc::new(PagedStore(index.clone())),
        Arc::new(JournalMemory::default()),
        "alice".into(),
    )
    .unwrap();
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

fn page(
    project: &Project,
    listing: FileHandle,
    offset: u64,
    size: usize,
) -> Vec<(u64, String, INodeNo)> {
    let mut entries = Vec::new();
    project
        .read_directory(ROOT, listing, offset, |ino, next, _, name| {
            if entries.len() == size {
                return false;
            }
            entries.push((next, name.to_owned(), ino));
            true
        })
        .unwrap();
    entries
}

#[test]
fn spec_lazy_006_cursor() {
    let index = IndexMemory::named(1025);
    let project = paged_project(&index);
    let listing = project.opendir(ROOT).unwrap();
    assert!(index.scans.lock().unwrap().is_empty());

    let mut offset = 0;
    let mut seen = Vec::new();
    loop {
        let batch = page(&project, listing, offset, 17);
        if batch.is_empty() {
            break;
        }
        offset = batch.last().unwrap().0;
        seen.extend(batch);
    }
    let names: Vec<_> = [".".to_owned(), "..".to_owned()]
        .into_iter()
        .chain((0..1025).map(name))
        .collect();
    assert_eq!(seen.len(), names.len());
    for (index, ((offset, found, _), expected)) in seen.iter().zip(names).enumerate() {
        assert_eq!(*offset, index as u64 + 1);
        assert_eq!(*found, expected);
    }
    assert!(index.scans.lock().unwrap().len() < 12);

    assert_eq!(page(&project, listing, 500, 7), seen[500..507]);
    assert!(page(&project, listing, u64::MAX, 7).is_empty());
    assert!(page(&project, listing, 257, 0).is_empty());
    assert_eq!(page(&project, listing, 257, 7), seen[257..264]);
    assert_eq!(page(&project, listing, 0, 7), seen[..7]);
    assert_eq!(
        project.lookup(ROOT, "entry0000".as_ref()).unwrap().ino,
        INodeNo(ROOT.0 + 1)
    );
    assert_eq!(page(&project, listing, 0, 7), seen[..7]);
}

#[test]
fn spec_lazy_006_mutation() {
    let index = IndexMemory::named(512);
    let project = paged_project(&index);
    let original = project.opendir(ROOT).unwrap();
    assert_eq!(page(&project, original, 0, 3)[2].1, "entry0000");
    project
        .rename(
            (ROOT, "entry0300".as_ref()),
            (ROOT, "renamed".as_ref()),
            false,
        )
        .unwrap();
    project.remove(ROOT, "entry0301".as_ref(), true).unwrap();

    let current = project.opendir(ROOT).unwrap();
    let old = page(&project, original, 302, 3);
    let new = page(&project, current, 302, 3);
    assert_eq!(
        old.iter().map(|entry| entry.1.as_str()).collect::<Vec<_>>(),
        ["entry0300", "entry0301", "entry0302"]
    );
    assert_eq!(
        new.iter().map(|entry| entry.1.as_str()).collect::<Vec<_>>(),
        ["entry0302", "entry0303", "entry0304"]
    );
    assert_eq!(page(&project, current, 512, 2)[0].1, "renamed");
}

#[test]
fn spec_lazy_006_error() {
    let index = IndexMemory::named(512);
    let project = paged_project(&index);
    let listing = project.opendir(ROOT).unwrap();
    index.unavailable.store(true, Ordering::Relaxed);
    let (waiting, proceed) = Gate::pause(&index.reading);
    thread::scope(|scope| {
        let reading = scope.spawn(|| {
            let mut added = Vec::new();
            let error = project
                .read_directory(ROOT, listing, 254, |_, _, _, name| {
                    added.push(name.to_owned());
                    true
                })
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            assert_eq!(added.first().unwrap(), "entry0252");
        });
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        let unlocked = project.state.try_lock().is_ok();
        proceed.send(()).unwrap();
        assert!(unlocked);
        reading.join().unwrap();
    });
    let failed = index.scans.lock().unwrap().len();
    index.unavailable.store(false, Ordering::Relaxed);
    let recovered = page(&project, listing, 254, 5);
    assert_eq!(recovered.first().unwrap().1, "entry0252");
    assert_eq!(recovered.last().unwrap().1, "entry0256");
    assert_eq!(index.scans.lock().unwrap()[failed].0, "");
}

#[test]
fn nonempty_paged_directory_rejects_structural_changes_before_projection() {
    let mut index = IndexMemory::named(0);
    let entries = &mut Arc::get_mut(&mut index).unwrap().entries;
    entries.insert("source".into(), Entry::Directory);
    entries.insert("target".into(), Entry::Directory);
    entries.insert(
        "file".into(),
        Entry::File {
            blob: local_blob(Vec::new()),
            executable: false,
        },
    );
    entries.extend(
        (0..=MAX_ENTRIES).map(|number| (format!("target/{}", name(number)), Entry::Directory)),
    );
    let project = paged_project(&index);
    assert_eq!(
        project
            .remove(ROOT, "target".as_ref(), true)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOTEMPTY),
    );
    assert_eq!(
        project
            .rename((ROOT, "source".as_ref()), (ROOT, "target".as_ref()), false)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOTEMPTY),
    );
    assert_eq!(
        project
            .rename((ROOT, "source".as_ref()), (ROOT, "target".as_ref()), true)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EEXIST),
    );
    assert_eq!(
        project
            .rename((ROOT, "file".as_ref()), (ROOT, "target".as_ref()), false)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EISDIR),
    );
    assert_eq!(
        &*index.scans.lock().unwrap(),
        &[("target/".into(), 1), ("target/".into(), 1)]
    );
}

#[test]
fn cold_lookup_releases_the_mount_lock_and_rechecks_the_view() {
    let index = IndexMemory::named(1);
    let project = paged_project(&index);
    let (waiting, proceed) = Gate::pause(&index.point_reading);
    thread::scope(|scope| {
        let reader = scope.spawn(|| project.lookup(ROOT, "entry0000".as_ref()));
        waiting.recv_timeout(Duration::from_secs(10)).unwrap();
        let unlocked = project.state.try_lock().is_ok();
        if unlocked {
            project
                .rename(
                    (ROOT, "entry0000".as_ref()),
                    (ROOT, "renamed".as_ref()),
                    false,
                )
                .unwrap();
        }
        proceed.send(()).unwrap();
        assert!(unlocked);
        assert_eq!(
            reader.join().unwrap().unwrap_err().raw_os_error(),
            Some(libc::ENOENT)
        );
    });
}

#[test]
fn writable_open_pins_metadata_until_the_edit_is_journaled() {
    let mut index = IndexMemory::named(0);
    Arc::get_mut(&mut index).unwrap().entries.insert(
        "file".into(),
        Entry::File {
            blob: local_blob(Vec::new()),
            executable: false,
        },
    );
    let project = paged_project(&index);
    let ino = project.lookup(ROOT, "file".as_ref()).unwrap().ino;
    let reader = project.open(ino, OpenFlags(libc::O_RDONLY)).unwrap();
    assert_eq!(index.pins.load(Ordering::Relaxed), 0);
    project.release(ino, reader).unwrap();
    let writer = project
        .open(ino, OpenFlags(libc::O_RDWR | libc::O_TRUNC))
        .unwrap();
    assert_eq!(index.pins.load(Ordering::Relaxed), 1);
    index.point_unavailable.store(true, Ordering::Relaxed);
    project.write(ino, writer, 0, b"pending").unwrap();
    project.release(ino, writer).unwrap();
    assert_eq!(index.pins.load(Ordering::Relaxed), 0);
    let Some(Entry::File { blob, .. }) = project.workspace.view().get("file").unwrap() else {
        panic!("missing journaled file");
    };
    assert_eq!(&*project.workspace.read(&blob).unwrap(), b"pending");
}

#[test]
fn visible_capacity_uses_the_pinned_layout_and_full_flat_mkdir_reports_enospc() {
    let store = Arc::new(StoreMemory::default());
    store.history.lock().unwrap().snapshots.insert(
        1,
        Snapshot {
            revision: 1,
            author: "alice".into(),
            tree: (0..MAX_ENTRIES)
                .map(|index| (name(index), Entry::Directory))
                .collect(),
        },
    );
    let flat = project(&store, "alice", Arc::new(JournalMemory::default()));
    let view = flat.workspace.view();
    assert_eq!(view.len(), MAX_ENTRIES);
    assert_eq!(view.capacity(), MAX_ENTRIES);
    assert_eq!(
        flat.insert(ROOT, "new".as_ref(), Entry::Directory, None)
            .unwrap_err()
            .kind(),
        io::ErrorKind::StorageFull,
    );
    assert_eq!(flat.workspace.view().len(), MAX_ENTRIES);
    assert_eq!(
        paged_project(&IndexMemory::named(1))
            .workspace
            .view()
            .capacity(),
        MAX_PAGED_ENTRIES
    );
}
