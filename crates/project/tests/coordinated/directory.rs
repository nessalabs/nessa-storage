use nessa_storage_project::coordinated::{
    Client, Fault, Kind, ROOT, Request, Response, Row, WINDOW,
};
use nessa_storage_project::{Entry, Journal, Pending, Snapshot, Tree, local_blob};

use super::fixture::{File, Fixture, attr, lookup, rename, unlink};

fn open_directory(client: &dyn Client, ino: u64) -> File {
    let result = client.call(&Request::OpenDir { ino }).unwrap();
    let Response::Opened { attr, handle } = result else {
        panic!("expected a directory handle, got {result:?}");
    };
    assert_eq!(attr.ino, ino);
    assert_eq!(attr.kind, Kind::Directory);
    File { ino, handle }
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
fn directory_handles_pin_the_original_listing_and_parent_across_windows() {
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
    let opened = open_directory(&left, child.ino);
    let first = rows(&left, opened, 0);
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

    let new_parent = attr(&right, &lookup(ROOT, "new-parent"));
    assert_eq!(
        right.call(&rename(parent.ino, "listing", new_parent.ino, "moved")),
        Ok(Response::Done)
    );
    let moved = attr(&right, &lookup(new_parent.ino, "moved"));
    assert_eq!(moved.ino, child.ino);
    assert_eq!(
        right.call(&unlink(moved.ino, &names[0])),
        Ok(Response::Done)
    );
    File::create(&right, moved.ino, "added").close(&right);
    let new_dir = open_directory(&right, moved.ino);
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

    opened.close(&left);
    assert_eq!(left.call(&parent_attr), Err(Fault::Stale));
}
