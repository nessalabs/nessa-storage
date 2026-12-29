use std::io;
use std::sync::{Arc, Mutex};

use nessa_storage_project::coordinated::{
    Access, Client, Coordinator, Fault, Kind, ROOT, Request, Response,
};
use nessa_storage_project::{
    CHUNK_BYTES, Entry, IndexPublish, Journal, MAX_CHUNKS, MAX_FILE_BYTES, ProjectIndex,
    ProjectRoot, Publish, Snapshot, Span, Store, Tree, Workspace,
};

use super::fixture::{
    File, Fixture, MemoryJournal, READ_WRITE, TestClock, attr, lookup, rename, unlink,
};

#[test]
fn spec_coord_002_rename() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let original = File::create(&left, ROOT, "before");
    original.write(&left, 0, b"old");
    let peer = File::open(&right, original.ino, READ_WRITE);

    assert_eq!(
        right.call(&rename(ROOT, "before", ROOT, "after")),
        Ok(Response::Done)
    );
    assert_eq!(left.call(&lookup(ROOT, "before")), Err(Fault::Missing));
    let moved = attr(&right, &lookup(ROOT, "after"));
    assert_eq!(moved.ino, original.ino);
    assert!(original.attr(&left).linked);

    let reuse = File::create(&right, ROOT, "before");
    assert_ne!(reuse.ino, original.ino);
    reuse.write(&right, 0, b"reuse");
    original.write(&left, 0, b"new");
    assert_eq!(peer.read(&right, 32), b"new");
    assert_eq!(
        File::open(&right, moved.ino, READ_WRITE).read(&right, 32),
        b"new"
    );
    assert_eq!(reuse.read(&right, 32), b"reuse");
}

#[test]
fn spec_coord_002_replace() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let source = File::create(&left, ROOT, "source");
    let replaced = File::create(&right, ROOT, "target");
    source.write(&left, 0, b"source");
    replaced.write(&right, 0, b"target");
    let replacement = rename(ROOT, "source", ROOT, "target");

    let exclusive = Request::Rename {
        parent: ROOT,
        name: "source".into(),
        new_parent: ROOT,
        new_name: "target".into(),
        exclusive: true,
    };
    assert_eq!(right.call(&exclusive), Err(Fault::Exists));
    assert_eq!(attr(&left, &lookup(ROOT, "source")).ino, source.ino);
    assert_eq!(attr(&left, &lookup(ROOT, "target")).ino, replaced.ino);

    assert_eq!(right.call(&replacement), Ok(Response::Done));
    assert_eq!(left.call(&lookup(ROOT, "source")), Err(Fault::Missing));
    let linked = attr(&left, &lookup(ROOT, "target"));
    assert_eq!(linked.ino, source.ino);
    assert!(!replaced.attr(&right).linked);
    assert_eq!(replaced.read(&right, 32), b"target");
    assert_eq!(source.read(&left, 32), b"source");

    replaced.write(&right, 0, b"orphan");
    source.write(&left, 0, b"linked");
    assert_eq!(replaced.read(&right, 32), b"orphan");
    assert_eq!(
        File::open(&right, linked.ino, READ_WRITE).read(&right, 32),
        b"linked"
    );
}

#[test]
fn spec_coord_002_unlink() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let original = File::create(&left, ROOT, "name");
    original.write(&left, 0, b"linked");
    let peer = File::open(&right, original.ino, READ_WRITE);

    assert_eq!(right.call(&unlink(ROOT, "name")), Ok(Response::Done));
    assert_eq!(left.call(&lookup(ROOT, "name")), Err(Fault::Missing));
    assert!(!original.attr(&left).linked);
    let deletion = fixture.journal.load().unwrap();
    original.write(&left, 0, b"edited");
    assert_eq!(left.call(&lookup(ROOT, "name")), Err(Fault::Missing));
    assert_eq!(fixture.journal.load().unwrap(), deletion);

    let recreated = File::create(&right, ROOT, "name");
    assert_ne!(original.ino, recreated.ino);
    recreated.write(&right, 0, b"new");

    original.close(&left);
    assert_eq!(peer.read(&right, 32), b"edited");
    peer.write(&right, 0, b"orphan");
    assert_eq!(peer.read(&right, 32), b"orphan");
    assert_eq!(recreated.read(&right, 32), b"new");
    peer.close(&right);
    assert!(right.call(&peer.read_request(32)).is_err());
    assert_eq!(attr(&left, &lookup(ROOT, "name")).ino, recreated.ino);

    drop((left, right, coordinator));
    let restarted = fixture.start();
    let fresh = restarted.connect().unwrap();
    let linked = attr(&fresh, &lookup(ROOT, "name"));
    assert_eq!(
        File::open(&fresh, linked.ino, READ_WRITE).read(&fresh, 32),
        b"new"
    );
}

#[test]
fn spec_coord_002_subtree() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let source = attr(
        &left,
        &Request::Mkdir {
            parent: ROOT,
            name: "source".into(),
        },
    );
    let nested = attr(
        &left,
        &Request::Mkdir {
            parent: source.ino,
            name: "nested".into(),
        },
    );
    let target = attr(
        &right,
        &Request::Mkdir {
            parent: ROOT,
            name: "target".into(),
        },
    );
    let opened = File::create(&left, nested.ino, "file");
    let peer = File::open(&right, opened.ino, READ_WRITE);
    opened.write(&left, 0, b"in subtree");

    assert_eq!(
        right.call(&rename(source.ino, "nested", target.ino, "moved")),
        Ok(Response::Done)
    );
    assert_eq!(
        right.call(&lookup(source.ino, "nested")),
        Err(Fault::Missing)
    );
    let moved = attr(&right, &lookup(target.ino, "moved"));
    assert_eq!(moved.ino, nested.ino);
    assert_eq!(attr(&right, &lookup(moved.ino, "file")).ino, opened.ino);

    let recreated = attr(
        &left,
        &Request::Mkdir {
            parent: source.ino,
            name: "nested".into(),
        },
    );
    let distinct = File::create(&left, recreated.ino, "file");
    assert_ne!(distinct.ino, opened.ino);
    distinct.write(&left, 0, b"new");
    peer.write(&right, 3, b"SUB");
    assert_eq!(opened.read(&left, 32), b"in SUBtree");
    assert_eq!(distinct.read(&left, 32), b"new");
}

#[test]
fn detached_stored_files_charge_descriptors_without_charging_remote_payload() {
    let fixture = Fixture::default();
    let chunks_per_file = MAX_FILE_BYTES / CHUNK_BYTES;
    let names: Vec<_> = (0..MAX_CHUNKS / chunks_per_file)
        .map(|i| format!("stored-{i}"))
        .collect();
    fixture
        .store
        .seed_stored_files(&names, chunks_per_file, vec![b's'; CHUNK_BYTES]);

    let coordinator = fixture.start();
    let reader = coordinator.connect().unwrap();
    let editor = coordinator.connect().unwrap();
    let read_only = Access {
        write: false,
        ..READ_WRITE
    };
    let detached: Vec<_> = names
        .iter()
        .map(|name| {
            let entry = attr(&reader, &lookup(ROOT, name));
            assert_eq!(entry.size, MAX_FILE_BYTES as u64);
            let file = File::open(&reader, entry.ino, read_only);
            assert_eq!(editor.call(&unlink(ROOT, name)), Ok(Response::Done));
            assert_eq!(reader.call(&lookup(ROOT, name)), Err(Fault::Missing));
            assert_eq!(file.read(&reader, 1), b"s");
            file
        })
        .collect();

    let additional = File::create(&editor, ROOT, "additional");
    additional.write(&editor, 0, b"x");
    assert_eq!(editor.call(&unlink(ROOT, "additional")), Err(Fault::Full));
    assert_eq!(
        attr(&reader, &lookup(ROOT, "additional")).ino,
        additional.ino
    );
    assert!(additional.attr(&editor).linked);

    detached[0].close(&reader);
    assert_eq!(editor.call(&unlink(ROOT, "additional")), Ok(Response::Done));
    assert_eq!(
        reader.call(&lookup(ROOT, "additional")),
        Err(Fault::Missing)
    );
    assert_eq!(additional.read(&editor, 1), b"x");
    assert_eq!(detached[1].read(&reader, 1), b"s");
}

#[test]
fn spec_meta_003_hit() {
    let (index, coordinator) = counted_project();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let parent = attr(&left, &lookup(ROOT, "dir")).ino;
    let child = lookup(parent, "child");
    let first = attr(&left, &child);
    assert_eq!(first.kind, Kind::Directory);
    assert_eq!(*index.gets.lock().unwrap(), ["dir", "dir/child"]);
    assert_eq!(attr(&left, &child), first);
    assert_eq!(attr(&right, &child), first);
    assert_eq!(attr(&right, &stat(first.ino)), first);
    assert_eq!(*index.gets.lock().unwrap(), ["dir", "dir/child"]);

    assert_eq!(
        left.call(&Request::Forget {
            ino: first.ino,
            count: 2
        }),
        Ok(Response::Done),
    );
    assert_eq!(attr(&right, &stat(first.ino)), first);
    assert_eq!(
        right.call(&Request::Forget {
            ino: first.ino,
            count: 1
        }),
        Ok(Response::Done),
    );
    assert_eq!(right.call(&stat(first.ino)), Err(Fault::Stale));
    let rebound = attr(&right, &child);
    assert_ne!(rebound.ino, first.ino);
    assert_eq!(attr(&right, &stat(rebound.ino)), rebound);
}

#[test]
fn spec_meta_003_replace() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let source = File::create(&right, ROOT, "source");
    let target = File::create(&right, ROOT, "target");
    source.write(&right, 0, b"replacement");
    target.write(&right, 0, b"original");

    let source_before = attr(&left, &lookup(ROOT, "source"));
    let target_before = attr(&left, &lookup(ROOT, "target"));
    assert_eq!(attr(&left, &stat(target.ino)), target_before);
    assert_eq!(
        right.call(&rename(ROOT, "source", ROOT, "target")),
        Ok(Response::Done)
    );
    assert_eq!(left.call(&lookup(ROOT, "source")), Err(Fault::Missing));
    let linked = attr(&left, &lookup(ROOT, "target"));
    assert_eq!((linked.ino, linked.size), (source.ino, source_before.size));
    assert!(linked.generation > source_before.generation);
    assert_eq!(attr(&left, &stat(source.ino)), linked);
    let detached = attr(&left, &stat(target.ino));
    assert_eq!(detached.size, target_before.size);
    assert!(detached.generation > target_before.generation);
    assert!(!detached.linked);
    target.write(&right, detached.size, b" orphan");
    let updated = attr(&left, &stat(target.ino));
    assert_eq!(updated.size, detached.size + 7);
    assert!(updated.generation > detached.generation);
    assert!(!updated.linked);
}

#[test]
fn spec_meta_003_edits() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let file = File::create(&right, ROOT, "file");
    let by_name = lookup(ROOT, "file");
    let by_ino = stat(file.ino);
    let before = attr(&left, &by_name);
    assert_eq!(attr(&left, &by_ino), before);

    file.write(&right, 0, b"data");
    let written = attr(&left, &by_ino);
    assert_eq!(written.size, 4);
    assert!(written.generation > before.generation);
    assert_eq!(attr(&left, &by_name), written);
    let changed = attr(
        &right,
        &Request::SetAttr {
            ino: file.ino,
            handle: Some(file.handle),
            size: Some(2),
            executable: Some(true),
        },
    );
    assert_eq!(changed.size, 2);
    assert!(changed.executable);
    assert!(changed.generation > written.generation);
    assert_eq!(attr(&left, &by_name), changed);
    assert_eq!(attr(&left, &by_ino), changed);
    coordinator.publish().unwrap();
    assert_eq!(attr(&left, &by_name), changed);
    assert_eq!(attr(&left, &by_ino), changed);
}

#[test]
fn spec_meta_003_negative() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let missing = lookup(ROOT, "name");
    assert_eq!(left.call(&missing), Err(Fault::Missing));
    assert_eq!(left.call(&missing), Err(Fault::Missing));

    let file = File::create(&right, ROOT, "name");
    assert_eq!(attr(&left, &missing).ino, file.ino);
    assert_eq!(
        left.call(&lookup(file.ino, "child")),
        Err(Fault::NotDirectory)
    );
    assert_eq!(right.call(&unlink(ROOT, "name")), Ok(Response::Done));
    assert_eq!(left.call(&missing), Err(Fault::Missing));
    let made = attr(
        &right,
        &Request::Mkdir {
            parent: ROOT,
            name: "name".into(),
        },
    );
    assert_eq!(attr(&left, &missing), made);
    assert_eq!(made.kind, Kind::Directory);
    assert_ne!(made.ino, file.ino);
    assert_eq!(left.call(&lookup(file.ino, "child")), Err(Fault::Stale));
}

#[test]
fn spec_parent_001_depth() {
    let (index, coordinator) = counted_project();
    let reader = coordinator.connect().unwrap();
    let parent = attr(&reader, &lookup(ROOT, "dir")).ino;
    let deep = attr(&reader, &lookup(parent, "deep")).ino;

    assert_eq!(attr(&reader, &lookup(deep, ".")).ino, deep);
    assert_eq!(attr(&reader, &lookup(deep, "..")).ino, parent);
    assert_eq!(attr(&reader, &lookup(deep, "first")).kind, Kind::Directory);
    assert_eq!(attr(&reader, &lookup(deep, "second")).kind, Kind::Directory);
    assert_eq!(
        *index.gets.lock().unwrap(),
        ["dir", "dir/deep", "dir/deep/first", "dir/deep/second"]
    );
}

#[test]
fn spec_parent_001_change() {
    let coordinator = Fixture::default().start();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let parent = attr(
        &writer,
        &Request::Mkdir {
            parent: ROOT,
            name: "parent".into(),
        },
    );
    assert_eq!(attr(&reader, &lookup(ROOT, "parent")).ino, parent.ino);
    let child = File::create(&writer, parent.ino, "child");
    assert_eq!(attr(&reader, &lookup(parent.ino, "child")).ino, child.ino);

    assert_eq!(
        writer.call(&rename(ROOT, "parent", ROOT, "moved")),
        Ok(Response::Done)
    );
    assert_eq!(attr(&reader, &lookup(parent.ino, "child")).ino, child.ino);
    let replacement = File::create(&writer, ROOT, "parent");
    assert_eq!(
        reader.call(&lookup(replacement.ino, "child")),
        Err(Fault::NotDirectory)
    );
    assert_eq!(
        writer.call(&unlink(parent.ino, "child")),
        Ok(Response::Done)
    );
    assert_eq!(
        writer.call(&Request::Remove {
            parent: ROOT,
            name: "moved".into(),
            directory: true,
        }),
        Ok(Response::Done)
    );
    assert_eq!(reader.call(&lookup(parent.ino, "child")), Err(Fault::Stale));
}

#[test]
fn spec_parent_001_missing() {
    let (index, coordinator) = counted_project();
    let reader = coordinator.connect().unwrap();
    let parent = attr(&reader, &lookup(ROOT, "dir")).ino;
    assert_eq!(reader.call(&lookup(parent, "missing")), Err(Fault::Missing));
    assert_eq!(reader.call(&lookup(parent, "missing")), Err(Fault::Missing));
    assert_eq!(
        reader.call(&lookup(parent, "bad/name")),
        Err(Fault::Invalid)
    );
    assert_eq!(*index.gets.lock().unwrap(), ["dir", "dir/missing"]);
}

fn counted_project() -> (Arc<CountedIndex>, Arc<Coordinator>) {
    let index = Arc::new(CountedIndex::default());
    let workspace = Workspace::open(
        index.clone(),
        Arc::new(MemoryJournal::default()),
        "coordinator".into(),
    )
    .unwrap();
    let coordinator =
        Arc::new(Coordinator::new(workspace, Arc::new(TestClock::default())).unwrap());
    (index, coordinator)
}

fn stat(ino: u64) -> Request {
    Request::Attr { ino, handle: None }
}

#[derive(Default)]
struct CountedIndex {
    gets: Mutex<Vec<String>>,
}

impl ProjectIndex for CountedIndex {
    fn revision(&self) -> u64 {
        1
    }

    fn author(&self) -> &str {
        "seed"
    }

    fn fingerprint(&self) -> [u8; 32] {
        [1; 32]
    }

    fn len(&self) -> usize {
        5
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        self.gets.lock().unwrap().push(path.to_owned());
        Ok(matches!(
            path,
            "dir" | "dir/child" | "dir/deep" | "dir/deep/first" | "dir/deep/second"
        )
        .then_some(Entry::Directory))
    }

    fn scan(&self, _: &str, _: usize) -> io::Result<Tree> {
        panic!("unexpected index scan");
    }

    fn publish(&self, _: &Tree, _: &Snapshot) -> io::Result<IndexPublish> {
        panic!("read-only fixture");
    }

    fn matches(&self, _: &Tree, _: &Snapshot, _: &ProjectRoot) -> io::Result<bool> {
        panic!("read-only fixture");
    }
}

impl Store for CountedIndex {
    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        assert_eq!(revision, None);
        Ok(Some(ProjectRoot::Paged(self)))
    }

    fn latest(&self) -> io::Result<Snapshot> {
        panic!("unexpected flat root read");
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        panic!("unexpected flat root read");
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("read-only fixture");
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected payload read");
    }
}
