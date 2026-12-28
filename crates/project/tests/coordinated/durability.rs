use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{TryRecvError, sync_channel};
use std::thread;

use nessa_storage_project::coordinated::{Client, Fault, Lock, ROOT, Request, Response};
use nessa_storage_project::{Journal, Store};

use super::fixture::{File, Fixture, Gate, READ_WRITE, Save, WAIT, attr, lookup, rename};

#[test]
fn spec_coord_004_failure() {
    for (failure, expected_name, absent_name) in [
        (Save::Reject, "before", "after"),
        (Save::LoseReply, "after", "before"),
    ] {
        let fixture = Fixture::default();
        let coordinator = fixture.start();
        let left = coordinator.connect().unwrap();
        let right = coordinator.connect().unwrap();
        let original = File::create(&left, ROOT, "before");
        original.write(&left, 0, b"acknowledged");
        let peer = File::open(&right, original.ino, READ_WRITE);
        let accepted = fixture.journal.load().unwrap().unwrap();
        *fixture.journal.next.lock().unwrap() = Some(failure);

        let outcome = left.call(&rename(ROOT, "before", ROOT, "after"));
        assert!(
            matches!(outcome, Err(Fault::Io | Fault::Disconnected)),
            "{outcome:?}"
        );
        assert_eq!(
            right.call(&peer.write_request(0, b"extra write", false, false)),
            Err(Fault::Disconnected)
        );
        assert_eq!(
            left.call(&lookup(ROOT, expected_name)),
            Err(Fault::Disconnected)
        );
        assert_eq!(fixture.store.latest().unwrap().revision, 0);

        let durable = fixture.journal.load().unwrap().unwrap();
        assert_eq!(durable.local[expected_name], accepted.local["before"]);
        assert!(!durable.local.contains_key(absent_name));
        drop((left, right, coordinator));

        let recovered = fixture.start();
        let fresh = recovered.connect().unwrap();
        assert_eq!(fresh.call(&lookup(ROOT, absent_name)), Err(Fault::Missing));
        let entry = attr(&fresh, &lookup(ROOT, expected_name));
        assert_eq!(
            File::open(&fresh, entry.ino, READ_WRITE).read(&fresh, 32),
            b"acknowledged"
        );
    }
}

#[test]
fn spec_coord_004_restart() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let original = File::create(&left, ROOT, "accepted");
    let peer = File::open(&right, original.ino, READ_WRITE);
    let (gate, waiting, release) = Gate::new();
    let (completed, result) = sync_channel(1);
    *fixture.journal.next.lock().unwrap() = Some(Save::Block(gate));
    let previous = fixture.journal.load().unwrap();

    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(left.call(&original.write_request(0, b"durable", false, false)))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), previous);
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(7)));
    });

    assert_eq!(peer.read(&right, 32), b"durable");
    assert_ne!(fixture.journal.load().unwrap(), previous);
    assert_eq!(fixture.store.latest().unwrap().revision, 0);
    drop((left, right, coordinator));

    let restarted = fixture.start();
    let fresh = restarted.connect().unwrap();
    let entry = attr(&fresh, &lookup(ROOT, "accepted"));
    let file = File::open(&fresh, entry.ino, READ_WRITE);
    assert_eq!(file.read(&fresh, 32), b"durable");
}

#[test]
fn spec_coord_004_publication() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "published");
    file.write(&writer, 0, b"staged");
    let sync = Request::Sync {
        ino: file.ino,
        handle: file.handle,
    };

    fixture.store.reject_publish.store(true, Ordering::SeqCst);
    assert_eq!(writer.call(&sync), Err(Fault::Io));
    assert_eq!(fixture.store.latest().unwrap().revision, 0);
    assert!(
        fixture
            .journal
            .load()
            .unwrap()
            .unwrap()
            .local
            .contains_key("published")
    );
    assert_eq!(file.read(&writer, 32), b"staged");

    fixture.store.reject_publish.store(false, Ordering::SeqCst);
    let (gate, waiting, release) = Gate::new();
    *fixture.store.gate.lock().unwrap() = Some(gate);
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| completed.send(writer.call(&sync)).unwrap());
        waiting.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.store.latest().unwrap().revision, 0);
        let pending = fixture.journal.load().unwrap().unwrap();
        let attempt = pending.attempt.unwrap();
        assert_eq!(attempt.revision, 1);
        assert_eq!(
            attempt.tree.get("published"),
            pending.local.get("published")
        );
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Done));
    });

    assert_eq!(fixture.store.latest().unwrap().revision, 1);
    assert!(fixture.journal.load().unwrap().is_none());

    assert_eq!(
        writer.call(&file.write_request(0, b"remote", false, true)),
        Ok(Response::Written(6))
    );
    assert_eq!(fixture.store.latest().unwrap().revision, 2);
    drop((writer, coordinator));

    let independent = Fixture {
        store: fixture.store,
        journal: Arc::default(),
    }
    .start();
    let reader = independent.connect().unwrap();
    let entry = attr(&reader, &lookup(ROOT, "published"));
    assert_eq!(
        File::open(&reader, entry.ino, READ_WRITE).read(&reader, 32),
        b"remote"
    );
}

#[test]
fn failed_sync_append_fences_writer_and_preserves_one_record_for_peer_sync() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let peer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "records");
    file.write(&writer, 0, b"base\n");
    assert_eq!(
        writer.call(&Request::Sync {
            ino: file.ino,
            handle: file.handle,
        }),
        Ok(Response::Done)
    );
    let reader = File::open(&peer, file.ino, READ_WRITE);
    let lock = |file: File| Request::Lock {
        ino: file.ino,
        handle: file.handle,
        lock: Lock::Exclusive,
    };
    assert_eq!(writer.call(&lock(file)), Ok(Response::Done));
    assert_eq!(peer.call(&lock(reader)), Err(Fault::Busy));

    fixture.store.reject_publish.store(true, Ordering::SeqCst);
    let append = file.write_request(0, b"record\n", true, true);
    assert_eq!(writer.call(&append), Err(Fault::Disconnected));
    assert_eq!(writer.call(&append), Err(Fault::Disconnected));
    assert_eq!(
        writer.call(&file.read_request(64)),
        Err(Fault::Disconnected)
    );
    assert_eq!(fixture.store.latest().unwrap().revision, 1);
    assert_eq!(reader.read(&peer, 64), b"base\nrecord\n");
    assert_eq!(peer.call(&lock(reader)), Ok(Response::Done));

    let sync = Request::Sync {
        ino: reader.ino,
        handle: reader.handle,
    };
    assert_eq!(peer.call(&sync), Err(Fault::Io));
    assert_eq!(reader.read(&peer, 64), b"base\nrecord\n");
    fixture.store.reject_publish.store(false, Ordering::SeqCst);
    assert_eq!(peer.call(&sync), Ok(Response::Done));
    assert_eq!(fixture.store.latest().unwrap().revision, 2);
    assert!(fixture.journal.load().unwrap().is_none());
    drop((writer, peer, coordinator));

    let restarted = fixture.start();
    let fresh = restarted.connect().unwrap();
    let entry = attr(&fresh, &lookup(ROOT, "records"));
    assert_eq!(
        File::open(&fresh, entry.ino, READ_WRITE).read(&fresh, 64),
        b"base\nrecord\n"
    );
}
