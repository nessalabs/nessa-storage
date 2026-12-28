use nessa_storage_project::coordinated::{Access, Client, Fault, ROOT, Request, Response};
use nessa_storage_project::{CHUNK_BYTES, Journal, MAX_CHUNKS, MAX_FILE_BYTES};

use super::fixture::{File, Fixture, READ_WRITE, attr, lookup, rename, unlink};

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
