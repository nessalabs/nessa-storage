use std::io;
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use nessa_storage_project::coordinated::{
    Client, Coordinator, Fault, Kind, ROOT, Request, Response, Row, WINDOW,
};
use nessa_storage_project::{
    Entry, IndexPublish, Journal, Pending, ProjectIndex, ProjectRoot, Publish, Snapshot, Span,
    Store, Tree, Workspace, local_blob,
};

use super::fixture::{File, Fixture, MemoryJournal, TestClock, attr, lookup, rename, unlink};

struct DirectoryIndex {
    tree: Tree,
    fail_next_scan: AtomicBool,
    gets: AtomicUsize,
}

impl DirectoryIndex {
    fn start(tree: Tree) -> (Arc<Self>, Arc<Coordinator>) {
        let index = Arc::new(Self {
            tree,
            fail_next_scan: AtomicBool::new(false),
            gets: AtomicUsize::new(0),
        });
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
}

impl ProjectIndex for DirectoryIndex {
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
        self.tree.len()
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        Ok(self.tree.get(path).cloned())
    }

    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        if self.fail_next_scan.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("index scan rejected"));
        }
        Ok(self
            .tree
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

impl Store for DirectoryIndex {
    fn latest(&self) -> io::Result<Snapshot> {
        unreachable!()
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        unreachable!()
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        Ok(revision
            .is_none_or(|revision| revision == 1)
            .then(|| ProjectRoot::Paged(self)))
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        unreachable!()
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        unreachable!()
    }
}

fn open_directory(client: &dyn Client, ino: u64) -> (File, Option<Vec<Row>>) {
    let request = Request::OpenDir { ino };
    let result = client.call(&request).unwrap();
    assert!(request.accepts(&result));
    let Response::Directory { handle, rows, .. } = result else {
        panic!("expected a directory handle, got {result:?}");
    };
    (File { ino, handle }, rows)
}

fn rows(client: &dyn Client, directory: File, offset: usize) -> Vec<Row> {
    let result = client
        .call(&Request::ReadDir {
            ino: directory.ino,
            handle: directory.handle,
            offset: offset as u64,
        })
        .unwrap();
    let Response::Rows(rows) = result else {
        panic!("expected directory rows, got {result:?}");
    };
    rows
}

#[test]
fn spec_meta_001_page() {
    let tree = (0..WINDOW)
        .map(|n| (format!("entry-{n:04}"), Entry::Directory))
        .collect();
    let (index, coordinator) = DirectoryIndex::start(tree);
    let primer = coordinator.connect().unwrap();
    let client = coordinator.connect().unwrap();

    index.fail_next_scan.store(true, Ordering::SeqCst);
    let (directory, prefetched) = open_directory(&primer, ROOT);
    assert!(prefetched.is_none());
    assert!(index.fail_next_scan.swap(false, Ordering::SeqCst));
    let demanded = rows(&primer, directory, 0);
    directory.close(&primer);

    index.fail_next_scan.store(true, Ordering::SeqCst);
    let (directory, prefetched) = open_directory(&client, ROOT);
    let first = prefetched.unwrap();
    assert_eq!(first.len(), WINDOW);
    assert!(
        first
            .iter()
            .zip(&demanded)
            .all(|(warm, cold)| warm.name == cold.name && warm.kind == cold.kind)
    );
    assert_eq!(first[2].name, "entry-0000");
    assert_eq!(first[WINDOW - 1].name, format!("entry-{:04}", WINDOW - 3));

    let first_child = attr(&client, &lookup(ROOT, &first[2].name));
    let (other, prefetched) = open_directory(&client, first_child.ino);
    assert!(prefetched.is_none());
    other.close(&client);
    assert_eq!(rows(&client, directory, 0), first);
    assert!(index.fail_next_scan.swap(false, Ordering::SeqCst));
    let tail = rows(&client, directory, WINDOW);
    assert_eq!(tail.len(), 2);
    assert_eq!(tail[0].name, format!("entry-{:04}", WINDOW - 2));
    assert_eq!(tail[1].name, format!("entry-{:04}", WINDOW - 1));
    directory.close(&client);
}

#[test]
fn spec_meta_001_failure() {
    let (index, coordinator) = DirectoryIndex::start(Tree::from([
        ("parent".into(), Entry::Directory),
        ("parent/dir".into(), Entry::Directory),
        ("parent/dir/child".into(), Entry::Directory),
    ]));
    let client = coordinator.connect().unwrap();
    let parent = attr(&client, &lookup(ROOT, "parent"));
    let child = attr(&client, &lookup(parent.ino, "dir"));
    index.fail_next_scan.store(true, Ordering::SeqCst);

    let (directory, prefetched) = open_directory(&client, child.ino);
    assert!(prefetched.is_none());
    assert!(index.fail_next_scan.load(Ordering::SeqCst));
    assert_eq!(
        client.call(&Request::ReadDir {
            ino: child.ino,
            handle: directory.handle,
            offset: 0,
        }),
        Err(Fault::Io)
    );
    let (other, prefetched) = open_directory(&client, child.ino);
    assert!(prefetched.is_none());
    other.close(&client);
    assert_eq!(
        client.call(&Request::Forget {
            ino: parent.ino,
            count: 1,
        }),
        Ok(Response::Done)
    );
    let parent_attr = Request::Attr {
        ino: parent.ino,
        handle: None,
    };
    assert_eq!(attr(&client, &parent_attr).kind, Kind::Directory);

    let recovered = rows(&client, directory, 0);
    let names: Vec<_> = recovered.iter().map(|row| row.name.as_str()).collect();
    assert_eq!(names, [".", "..", "child"]);
    assert_eq!(recovered[1].ino, parent.ino);
    index.fail_next_scan.store(true, Ordering::SeqCst);
    assert!(rows(&client, directory, recovered.len()).is_empty());
    assert!(index.fail_next_scan.load(Ordering::SeqCst));
    directory.close(&client);
    assert_eq!(client.call(&parent_attr), Err(Fault::Stale));
    assert_eq!(
        client.call(&Request::ReadDir {
            ino: child.ino,
            handle: directory.handle,
            offset: 0,
        }),
        Err(Fault::BadHandle)
    );
}

#[test]
fn spec_meta_001_snapshot() {
    let fixture = Fixture::default();
    let mut tree = Tree::from([
        ("parent".into(), Entry::Directory),
        ("parent/listing".into(), Entry::Directory),
        ("new-parent".into(), Entry::Directory),
    ]);
    let names: Vec<_> = (0..WINDOW + 4).map(|i| format!("entry-{i:04}")).collect();
    for name in &names {
        tree.insert(
            format!("parent/listing/{name}"),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable: false,
            },
        );
    }
    fixture
        .journal
        .save(&Pending {
            base: Snapshot::empty(),
            local: tree,
            attempt: None,
            sparse_base: None,
        })
        .unwrap();

    let coordinator = fixture.start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let parent = attr(&left, &lookup(ROOT, "parent"));
    let child = attr(&left, &lookup(parent.ino, "listing"));
    let (primer, prefetched) = open_directory(&left, child.ino);
    assert!(prefetched.is_none());
    assert_eq!(rows(&left, primer, 0).len(), WINDOW);
    primer.close(&left);
    let (opened, first) = open_directory(&left, child.ino);
    let first = first.unwrap();
    assert_eq!(first.len(), WINDOW);
    assert_eq!((first[0].name.as_str(), first[0].ino), (".", child.ino));
    assert_eq!((first[1].name.as_str(), first[1].ino), ("..", parent.ino));

    assert_eq!(
        left.call(&Request::Forget {
            ino: parent.ino,
            count: 1
        }),
        Ok(Response::Done)
    );
    let parent_attr = Request::Attr {
        ino: parent.ino,
        handle: None,
    };
    assert_eq!(attr(&left, &parent_attr).kind, Kind::Directory);

    assert_eq!(
        right.call(&unlink(child.ino, &names[0])),
        Ok(Response::Done)
    );
    File::create(&right, child.ino, "added").close(&right);
    let (changed, prefetched) = open_directory(&right, child.ino);
    assert!(prefetched.is_none());
    assert_eq!(rows(&right, changed, 0)[2].name, "added");
    changed.close(&right);

    assert_eq!(rows(&left, opened, 0), first);
    let (changed, prefetched) = open_directory(&right, child.ino);
    assert_eq!(prefetched.unwrap()[2].name, "added");
    changed.close(&right);

    let new_parent = attr(&right, &lookup(ROOT, "new-parent"));
    assert_eq!(
        right.call(&rename(parent.ino, "listing", new_parent.ino, "moved")),
        Ok(Response::Done)
    );
    let moved = attr(&right, &lookup(new_parent.ino, "moved"));
    assert_eq!(moved.ino, child.ino);
    let (new_dir, prefetched) = open_directory(&right, moved.ino);
    assert!(prefetched.is_none());
    let fresh = rows(&right, new_dir, 0);
    assert_eq!(
        (fresh[1].name.as_str(), fresh[1].ino),
        ("..", new_parent.ino)
    );
    assert_eq!(fresh[2].name, "added");
    assert_eq!(fresh[3].name, names[1]);

    let partial_offset = WINDOW - 1;
    assert_eq!(rows(&left, opened, partial_offset), first[partial_offset..]);
    let tail = rows(&left, opened, WINDOW);
    let read_names: Vec<_> = first[2..]
        .iter()
        .chain(&tail)
        .map(|row| row.name.as_str())
        .collect();
    assert_eq!(read_names, names);
    assert!(rows(&left, opened, names.len() + 2).is_empty());
    assert_eq!(rows(&left, opened, 1)[..WINDOW - 1], first[1..]);

    new_dir.close(&right);
    opened.close(&left);
    assert_eq!(left.call(&parent_attr), Err(Fault::Stale));
}

#[test]
fn spec_pack_001_fields() {
    let mut tree = Tree::from([
        ("listing".into(), Entry::Directory),
        ("listing/dir".into(), Entry::Directory),
        (
            "listing/readme".into(),
            Entry::File {
                blob: local_blob(b"note".to_vec()),
                executable: false,
            },
        ),
        (
            "listing/tool".into(),
            Entry::File {
                blob: local_blob(b"payload".to_vec()),
                executable: true,
            },
        ),
    ]);
    let filler_names: Vec<_> = (0..WINDOW + 3).map(|n| format!("filler-{n:04}")).collect();
    tree.extend(
        filler_names
            .iter()
            .cloned()
            .map(|name| (name, Entry::Directory)),
    );
    let (index, coordinator) = DirectoryIndex::start(tree);
    let client = coordinator.connect().unwrap();
    let listing = attr(&client, &lookup(ROOT, "listing"));
    let (directory, prefetched) = open_directory(&client, listing.ino);
    assert!(prefetched.is_none());
    let cold = rows(&client, directory, 0);

    for name in filler_names {
        attr(&client, &lookup(ROOT, &name));
    }
    index.fail_next_scan.store(true, Ordering::SeqCst);
    let before_open = index.gets.load(Ordering::SeqCst);
    let (warm_directory, prefetched) = open_directory(&client, listing.ino);
    let warm = prefetched.unwrap();
    assert_eq!(index.gets.load(Ordering::SeqCst), before_open + 1);
    assert!(index.fail_next_scan.load(Ordering::SeqCst));
    assert_eq!(
        cold.iter()
            .map(|row| (&row.name, row.kind))
            .collect::<Vec<_>>(),
        warm.iter()
            .map(|row| (&row.name, row.kind))
            .collect::<Vec<_>>(),
    );
    let expected = [
        ("dir", Kind::Directory, 0, true),
        ("readme", Kind::File, 4, false),
        ("tool", Kind::File, 7, true),
    ];
    assert_eq!(warm.len(), expected.len() + 2);
    let before_lookup = index.gets.load(Ordering::SeqCst);
    for (row, (name, kind, size, executable)) in warm[2..].iter().zip(expected) {
        assert_eq!((row.name.as_str(), row.kind), (name, kind));
        assert_eq!(
            client.call(&Request::Attr {
                ino: row.ino,
                handle: None
            }),
            Err(Fault::Stale)
        );
        let actual = attr(&client, &lookup(listing.ino, &row.name));
        assert_ne!(actual.ino, row.ino);
        assert_eq!(
            (actual.kind, actual.size, actual.executable),
            (kind, size, executable)
        );
    }
    assert_eq!(index.gets.load(Ordering::SeqCst), before_lookup);
    warm_directory.close(&client);
    directory.close(&client);
}

#[test]
fn spec_pack_001_stale() {
    let entry = Entry::File {
        blob: local_blob(b"old".to_vec()),
        executable: false,
    };
    let (_, coordinator) = DirectoryIndex::start(Tree::from([
        ("listing".into(), Entry::Directory),
        ("listing/edited".into(), entry.clone()),
        ("listing/replaced".into(), entry),
    ]));
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let listing = attr(&reader, &lookup(ROOT, "listing"));
    let edited = attr(&writer, &lookup(listing.ino, "edited"));
    let replaced = attr(&writer, &lookup(listing.ino, "replaced"));
    let (old, prefetched) = open_directory(&reader, listing.ino);
    assert!(prefetched.is_none());

    let changed = attr(
        &writer,
        &Request::SetAttr {
            ino: edited.ino,
            handle: None,
            size: Some(6),
            executable: Some(true),
        },
    );
    assert_eq!((changed.size, changed.executable), (6, true));
    assert_eq!(
        writer.call(&unlink(listing.ino, "replaced")),
        Ok(Response::Done)
    );
    let replacement = attr(
        &writer,
        &Request::Mkdir {
            parent: listing.ino,
            name: "replaced".into(),
        },
    );
    assert_ne!(replacement.ino, replaced.ino);

    let (current, prefetched) = open_directory(&reader, listing.ino);
    assert!(prefetched.is_none());
    assert_eq!(rows(&reader, current, 0)[3].kind, Kind::Directory);
    let stale = rows(&reader, old, 0);
    assert_eq!(
        (stale[2].name.as_str(), stale[2].kind),
        ("edited", Kind::File)
    );
    assert_eq!(
        (stale[3].name.as_str(), stale[3].kind),
        ("replaced", Kind::File)
    );
    assert_eq!(attr(&reader, &lookup(listing.ino, "edited")), changed);
    assert_eq!(attr(&reader, &lookup(listing.ino, "replaced")), replacement);
    let (warm, prefetched) = open_directory(&reader, listing.ino);
    assert_eq!(prefetched.unwrap()[3].kind, Kind::Directory);
    warm.close(&reader);
    current.close(&reader);
    old.close(&reader);
}

#[test]
fn spec_pack_001_bounds() {
    let mut tree = Tree::from([
        ("parent".into(), Entry::Directory),
        ("parent/listing".into(), Entry::Directory),
    ]);
    tree.extend(
        (0..2 * WINDOW - 2).map(|n| (format!("parent/listing/entry-{n:04}"), Entry::Directory)),
    );
    let (index, coordinator) = DirectoryIndex::start(tree);
    let client = coordinator.connect().unwrap();
    let parent = attr(&client, &lookup(ROOT, "parent"));
    let listing = attr(&client, &lookup(parent.ino, "listing"));
    let (directory, prefetched) = open_directory(&client, listing.ino);
    assert!(prefetched.is_none());
    assert_eq!(rows(&client, directory, 0).len(), WINDOW);
    let before_page = index.gets.load(Ordering::SeqCst);
    let tail = rows(&client, directory, WINDOW);
    assert_eq!(tail.len(), WINDOW);

    let before_lookup = index.gets.load(Ordering::SeqCst);
    assert_eq!(before_lookup, before_page + 2);
    for ino in [parent.ino, listing.ino] {
        assert_eq!(
            attr(&client, &Request::Attr { ino, handle: None }).kind,
            Kind::Directory
        );
    }
    for row in &tail {
        assert_eq!(
            attr(&client, &lookup(listing.ino, &row.name)).kind,
            Kind::Directory
        );
    }
    assert_eq!(index.gets.load(Ordering::SeqCst), before_lookup);

    let (other, first) = open_directory(&client, listing.ino);
    assert_eq!(first.unwrap().len(), WINDOW);
    let before_suffix = index.gets.load(Ordering::SeqCst);
    assert_eq!(rows(&client, directory, 2 * WINDOW - 1), tail[WINDOW - 1..]);
    assert_eq!(index.gets.load(Ordering::SeqCst), before_suffix);
    assert_eq!(
        attr(&client, &lookup(listing.ino, &tail[0].name)).kind,
        Kind::Directory
    );
    assert_eq!(index.gets.load(Ordering::SeqCst), before_suffix + 3);
    other.close(&client);
    directory.close(&client);
}
