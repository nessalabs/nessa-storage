use std::sync::Barrier;
use std::thread;

use nessa_storage_project::coordinated::{Client, Fault, Lock, ROOT, Request, Response};

use super::fixture::{File, Fixture, READ_WRITE, attr, lookup, unlink};

fn exclusive(name: &str) -> Request {
    Request::Create {
        parent: ROOT,
        name: name.into(),
        executable: false,
        exclusive: true,
        access: READ_WRITE,
    }
}

fn lock(file: File, lock: Lock) -> Request {
    Request::Lock {
        ino: file.ino,
        handle: file.handle,
        lock,
    }
}

#[test]
fn spec_coord_003_exclusive() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let start = Barrier::new(2);
    let (a, b) = thread::scope(|scope| {
        let a = scope.spawn(|| {
            start.wait();
            left.call(&exclusive("lockfile"))
        });
        start.wait();
        let b = right.call(&exclusive("lockfile"));
        (a.join().unwrap(), b)
    });

    let created = match (a, b) {
        (Ok(Response::Opened { attr, .. }), Err(Fault::Exists))
        | (Err(Fault::Exists), Ok(Response::Opened { attr, .. })) => attr,
        outcomes => panic!("expected one exclusive creator, got {outcomes:?}"),
    };
    assert_eq!(attr(&left, &lookup(ROOT, "lockfile")).ino, created.ino);
    assert_eq!(attr(&right, &lookup(ROOT, "lockfile")).ino, created.ino);
    for session in [&left, &right] {
        assert_eq!(session.call(&exclusive("lockfile")), Err(Fault::Exists));
    }
}

#[test]
fn spec_coord_003_contention() {
    let coordinator = Fixture::default().start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let first = File::create(&left, ROOT, "shared");
    let sibling = File::open(&left, first.ino, READ_WRITE);
    let second = File::open(&right, first.ino, READ_WRITE);
    let other = File::create(&right, ROOT, "independent");

    assert_eq!(left.call(&lock(first, Lock::Shared)), Ok(Response::Done));
    assert_eq!(right.call(&lock(second, Lock::Shared)), Ok(Response::Done));
    assert_eq!(left.call(&lock(sibling, Lock::Exclusive)), Err(Fault::Busy));
    assert_eq!(
        right.call(&lock(other, Lock::Exclusive)),
        Ok(Response::Done)
    );
    assert_eq!(right.call(&lock(second, Lock::Unlock)), Ok(Response::Done));
    assert_eq!(right.call(&lock(second, Lock::Exclusive)), Err(Fault::Busy));

    sibling.close(&left);
    assert_eq!(right.call(&lock(second, Lock::Exclusive)), Err(Fault::Busy));
    assert_eq!(left.call(&lock(first, Lock::Unlock)), Ok(Response::Done));
    assert_eq!(
        right.call(&lock(second, Lock::Exclusive)),
        Ok(Response::Done)
    );
    assert_eq!(left.call(&lock(first, Lock::Shared)), Err(Fault::Busy));
    second.close(&right);
    assert_eq!(left.call(&lock(first, Lock::Exclusive)), Ok(Response::Done));
    let reopened = File::open(&right, first.ino, READ_WRITE);
    assert_eq!(right.call(&lock(reopened, Lock::Shared)), Err(Fault::Busy));
    assert_eq!(left.call(&lock(first, Lock::Shared)), Ok(Response::Done));
    assert_eq!(
        right.call(&lock(reopened, Lock::Shared)),
        Ok(Response::Done)
    );
}

#[test]
fn spec_coord_003_disconnect() {
    let coordinator = Fixture::default().start();
    let holder = coordinator.connect().unwrap();
    let peer = coordinator.connect().unwrap();
    let observer = coordinator.connect().unwrap();
    let lockfile = File::create(&holder, ROOT, "lockfile");
    let shared = File::create(&holder, ROOT, "shared");
    shared.write(&holder, 0, b"retained");
    let peer_file = File::open(&peer, shared.ino, READ_WRITE);

    assert_eq!(
        holder.call(&lock(shared, Lock::Exclusive)),
        Ok(Response::Done)
    );
    assert_eq!(
        peer.call(&lock(peer_file, Lock::Exclusive)),
        Err(Fault::Busy)
    );
    assert_eq!(
        observer.call(&shared.read_request(32)),
        Err(Fault::BadHandle)
    );
    assert_eq!(
        holder.call(&Request::Read {
            ino: lockfile.ino,
            handle: shared.handle,
            offset: 0,
            size: 32,
            known: None,
            delegate: false,
        }),
        Err(Fault::BadHandle)
    );
    assert_eq!(
        observer.call(&Request::Close {
            ino: shared.ino,
            handle: shared.handle,
        }),
        Err(Fault::BadHandle)
    );
    assert_eq!(
        peer.call(&lock(peer_file, Lock::Exclusive)),
        Err(Fault::Busy)
    );
    assert_eq!(peer.call(&exclusive("lockfile")), Err(Fault::Exists));
    assert_eq!(attr(&peer, &lookup(ROOT, "lockfile")).ino, lockfile.ino);

    drop(holder);
    assert_eq!(
        peer.call(&lock(peer_file, Lock::Exclusive)),
        Ok(Response::Done)
    );
    let replacement = coordinator.connect().unwrap();
    assert_eq!(
        replacement.call(&shared.read_request(32)),
        Err(Fault::BadHandle)
    );
    assert_eq!(
        attr(&replacement, &lookup(ROOT, "lockfile")).ino,
        lockfile.ino
    );
    assert_eq!(replacement.call(&exclusive("lockfile")), Err(Fault::Exists));
    assert_eq!(peer_file.read(&peer, 32), b"retained");

    assert_eq!(peer.call(&unlink(ROOT, "lockfile")), Ok(Response::Done));
    let recreated = File::create(&replacement, ROOT, "lockfile");
    assert_ne!(recreated.ino, lockfile.ino);
}
