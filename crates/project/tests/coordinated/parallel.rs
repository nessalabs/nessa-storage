use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, sync_channel};
use std::thread;

use nessa_storage_project::coordinated::{Client, Coordinator, Fault, ROOT, Request, Response};
use nessa_storage_project::{Entry, Journal, Publish, Snapshot, Store, read_range};

use super::fixture::{
    File, Fixture, Gate, READ_WRITE, Read, Save, TestClock, WAIT, attr, lookup, rename,
};

const SIZE: u32 = 32;

fn concurrent<T: Send + 'static>(operation: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (completed, result) = sync_channel(1);
    thread::spawn(move || {
        let output = operation();
        drop(completed.send(output));
    });
    result
}

fn open(client: &dyn Client, name: &str) -> File {
    File::open(client, attr(client, &lookup(ROOT, name)).ino, READ_WRITE)
}

fn blocked_read(fixture: &Fixture) -> (Receiver<()>, SyncSender<()>) {
    let (gate, waiting, release) = Gate::new();
    *fixture.store.next_read.lock().unwrap() = Some(Read::Block(gate));
    (waiting, release)
}

fn blocked_publication(
    fixture: &Fixture,
    coordinator: &Arc<Coordinator>,
) -> (Receiver<Result<(), Fault>>, SyncSender<()>) {
    let (gate, waiting, release) = Gate::new();
    *fixture.store.gate.lock().unwrap() = Some(gate);
    let coordinator = coordinator.clone();
    let result = concurrent(move || coordinator.publish_pending());
    waiting.recv_timeout(WAIT).unwrap();
    (result, release)
}

fn published_file(fixture: &Fixture, revision: u64, name: &str) -> Vec<u8> {
    let snapshot = fixture.store.revision(revision).unwrap().unwrap();
    let Entry::File { blob, .. } = &snapshot.tree[name] else {
        panic!("expected a published file at {name}");
    };
    read_range(fixture.store.as_ref(), blob, 0, SIZE as usize).unwrap()
}

#[test]
fn spec_parallel_001_overlap() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let first = File::create(&writer, ROOT, "first");
    first.write(&writer, 0, b"first");
    let second = File::create(&writer, ROOT, "second");
    second.write(&writer, 0, b"second");
    coordinator.publish().unwrap();
    drop(writer);

    let left = coordinator.connect().unwrap();
    let right = coordinator.connect().unwrap();
    let first = open(&left, "first");
    let second = open(&right, "second");
    let (waiting, release) = blocked_read(&fixture);
    let result = concurrent(move || first.read(&left, SIZE));
    waiting.recv_timeout(WAIT).unwrap();

    let other = concurrent(move || second.read(&right, SIZE));
    assert_eq!(other.recv_timeout(WAIT).unwrap(), b"second");
    assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
    release.send(()).unwrap();
    assert_eq!(result.recv_timeout(WAIT).unwrap(), b"first");
}

#[test]
fn spec_parallel_001_replacement() {
    let fixture = Fixture::default();
    fixture
        .store
        .seed_stored_files(&["target".into()], 1, b"old".to_vec());
    let coordinator = fixture.start();
    let reader = Arc::new(coordinator.connect().unwrap());
    let writer = coordinator.connect().unwrap();
    let old = open(reader.as_ref(), "target");
    let before = old.attr(reader.as_ref());
    let replacement = File::create(&writer, ROOT, "source");
    replacement.write(&writer, 0, b"replacement");

    let (waiting, release) = blocked_read(&fixture);
    let request = old.conditional_read(0, SIZE, Some(u64::MAX), true);
    let reading = reader.clone();
    let result = concurrent(move || reading.call(&request));
    waiting.recv_timeout(WAIT).unwrap();

    let changed = concurrent(move || {
        assert_eq!(
            writer.call(&rename(ROOT, "source", ROOT, "target")),
            Ok(Response::Done)
        );
        let current = open(&writer, "target");
        assert_eq!(current.ino, replacement.ino);
        writer.call(&current.conditional_read(0, SIZE, Some(before.generation), true))
    });
    let current = changed.recv_timeout(WAIT).unwrap().unwrap();
    let Response::Data {
        generation,
        file_size: 11,
        bytes: Some(bytes),
        delegated: false,
    } = current
    else {
        panic!("expected replacement bytes, got {current:?}");
    };
    assert_ne!(generation, before.generation);
    assert_eq!(bytes, b"replacement");

    release.send(()).unwrap();
    assert_eq!(
        result.recv_timeout(WAIT).unwrap(),
        Ok(Response::Data {
            generation: before.generation,
            file_size: before.size,
            bytes: Some(b"old".to_vec()),
            delegated: false,
        })
    );
    assert!(!old.attr(reader.as_ref()).linked);
    assert_eq!(old.read(reader.as_ref(), SIZE), b"old");
}

#[test]
fn spec_parallel_001_failure() {
    let fixture = Fixture::default();
    fixture
        .store
        .seed_stored_files(&["file".into()], 1, b"old".to_vec());
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let old = open(&reader, "file");
    let current = open(&writer, "file");
    let generation = old.attr(&reader).generation;
    let request = old.conditional_read(0, SIZE, Some(u64::MAX), true);

    *fixture.store.next_read.lock().unwrap() = Some(Read::Reject);
    assert_eq!(reader.call(&request), Err(Fault::Io));
    current.write(&writer, 0, b"new");
    assert!(clock.take_waits().is_empty());
    let reply = reader
        .call(&old.conditional_read(0, SIZE, Some(generation), true))
        .unwrap();
    let Response::Data {
        generation: updated,
        file_size: 3,
        bytes: Some(bytes),
        delegated: false,
    } = reply
    else {
        panic!("expected fresh bytes, got {reply:?}");
    };
    assert_ne!(updated, generation);
    assert_eq!(bytes, b"new");
}

#[test]
fn spec_parallel_001_fence() {
    let fixture = Fixture::default();
    fixture
        .store
        .seed_stored_files(&["file".into()], 1, b"old".to_vec());
    let coordinator = fixture.start();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let old = open(&reader, "file");

    let (waiting, release) = blocked_read(&fixture);
    let result = concurrent(move || reader.call(&old.read_request(SIZE)));
    waiting.recv_timeout(WAIT).unwrap();

    *fixture.journal.next.lock().unwrap() = Some(Save::LoseReply);
    let rename = concurrent(move || writer.call(&rename(ROOT, "file", ROOT, "moved")));
    assert_eq!(rename.recv_timeout(WAIT).unwrap(), Err(Fault::Disconnected));
    assert!(
        fixture
            .journal
            .load()
            .unwrap()
            .unwrap()
            .local
            .contains_key("moved")
    );
    release.send(()).unwrap();
    assert_eq!(result.recv_timeout(WAIT).unwrap(), Err(Fault::Disconnected));
}

#[test]
fn spec_parallel_002_progress() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"first");
    let peer = open(&reader, "file");

    let (publication, release) = blocked_publication(&fixture, &coordinator);
    let before = fixture.journal.load().unwrap().unwrap();
    let (gate, waiting, saved) = Gate::new();
    *fixture.journal.next.lock().unwrap() = Some(Save::Block(gate));
    let staged = concurrent(move || {
        file.write(&writer, 0, b"later");
        peer.read(&reader, SIZE)
    });
    waiting.recv_timeout(WAIT).unwrap();
    assert_eq!(staged.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(fixture.journal.load().unwrap(), Some(before.clone()));
    saved.send(()).unwrap();
    assert_eq!(staged.recv_timeout(WAIT).unwrap(), b"later");
    let later = fixture.journal.load().unwrap().unwrap();
    assert_eq!(later.attempt, before.attempt);
    assert_ne!(later.local, before.local);
    assert_eq!(fixture.store.latest().unwrap().revision, 0);
    assert_eq!(publication.try_recv(), Err(TryRecvError::Empty));

    release.send(()).unwrap();
    assert_eq!(publication.recv_timeout(WAIT).unwrap(), Ok(()));
    assert_eq!(fixture.store.latest().unwrap().revision, 1);
    assert_eq!(published_file(&fixture, 1, "file"), b"first");
    let pending = fixture.journal.load().unwrap().unwrap();
    assert_eq!(pending.base.revision, 1);
    assert_eq!(pending.local, later.local);
    let fresh = coordinator.connect().unwrap();
    assert_eq!(open(&fresh, "file").read(&fresh, SIZE), b"later");
}

#[test]
fn spec_parallel_002_followup() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"first");

    fixture.store.reject_publish.store(true, Ordering::SeqCst);
    assert_eq!(coordinator.publish_pending(), Err(Fault::Io));
    let before = fixture.journal.load().unwrap().unwrap();
    assert_eq!(before.attempt.as_ref().unwrap().revision, 1);
    file.write(&writer, 0, b"later");
    fixture.store.reject_publish.store(false, Ordering::SeqCst);

    let done = concurrent(move || coordinator.publish());
    assert_eq!(done.recv_timeout(WAIT).unwrap(), Ok(()));
    assert_eq!(published_file(&fixture, 1, "file"), b"first");
    assert_eq!(published_file(&fixture, 2, "file"), b"later");
    assert!(fixture.journal.load().unwrap().is_none());
}

#[test]
fn spec_parallel_002_sync() {
    for barrier in ["file", "directory", "write"] {
        let fixture = Fixture::default();
        let coordinator = fixture.start();
        let writer = coordinator.connect().unwrap();
        let peer = coordinator.connect().unwrap();
        let file = File::create(&writer, ROOT, "file");
        file.write(&writer, 0, b"first");
        let peer_file = open(&peer, "file");
        let sync = match barrier {
            "file" => Request::Sync {
                ino: file.ino,
                handle: file.handle,
            },
            "directory" => {
                let Ok(Response::Directory { handle, .. }) =
                    writer.call(&Request::OpenDir { ino: ROOT })
                else {
                    panic!("expected an open root directory");
                };
                Request::Sync { ino: ROOT, handle }
            }
            _ => file.write_request(0, b"later", false, true),
        };

        let (publication, release_first) = blocked_publication(&fixture, &coordinator);
        let (remaining, release_second) = {
            let (gate, waiting, release) = Gate::new();
            *fixture.store.gate.lock().unwrap() = Some(gate);
            (waiting, release)
        };
        let result = if barrier == "write" {
            let result = concurrent(move || writer.call(&sync));
            let staged = concurrent(move || {
                let independent = File::create(&peer, ROOT, "independent");
                independent.write(&peer, 0, b"side");
            });
            staged.recv_timeout(WAIT).unwrap();
            result
        } else {
            let staged = concurrent(move || {
                peer_file.write(&peer, 0, b"later");
                peer_file.read(&peer, SIZE)
            });
            let staged_reply = staged.recv_timeout(WAIT).unwrap();
            assert_eq!(staged_reply, b"later");
            concurrent(move || writer.call(&sync))
        };

        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(remaining.try_recv(), Err(TryRecvError::Empty));
        release_first.send(()).unwrap();
        assert_eq!(publication.recv_timeout(WAIT).unwrap(), Ok(()));
        remaining.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.store.latest().unwrap().revision, 1);
        assert_eq!(published_file(&fixture, 1, "file"), b"first");

        let concurrent_coordinator = coordinator.clone();
        let during_sync = concurrent(move || {
            let session = concurrent_coordinator.connect().unwrap();
            let file = File::create(&session, ROOT, "during-sync");
            file.write(&session, 0, b"acknowledged");
        });
        during_sync.recv_timeout(WAIT).unwrap();
        let pending = fixture.journal.load().unwrap().unwrap();
        let attempt = pending.attempt.unwrap();
        assert_eq!(attempt.revision, 2);
        assert!(!attempt.tree.contains_key("during-sync"));
        let Entry::File { blob, .. } = &pending.local["during-sync"] else {
            panic!("expected the acknowledged file in the journal");
        };
        assert_eq!(
            read_range(fixture.store.as_ref(), blob, 0, SIZE as usize).unwrap(),
            b"acknowledged"
        );
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));

        release_second.send(()).unwrap();
        let expected = if barrier == "write" {
            Response::Written(5)
        } else {
            Response::Done
        };
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(expected));
        assert_eq!(published_file(&fixture, 2, "file"), b"later");
        if barrier == "write" {
            assert_eq!(published_file(&fixture, 2, "independent"), b"side");
        }
        assert_eq!(fixture.store.latest().unwrap().revision, 2);
        let remaining = fixture.journal.load().unwrap().unwrap();
        assert_eq!(remaining.base.revision, 2);
        assert_eq!(remaining.local["during-sync"], pending.local["during-sync"]);

        let done = concurrent(move || coordinator.publish_pending());
        assert_eq!(done.recv_timeout(WAIT).unwrap(), Ok(()));
        assert_eq!(published_file(&fixture, 3, "during-sync"), b"acknowledged");
        assert_eq!(published_file(&fixture, 3, "file"), b"later");
        assert!(fixture.journal.load().unwrap().is_none());
    }
}

#[test]
fn spec_parallel_002_collision() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"first");

    let (publication, release) = blocked_publication(&fixture, &coordinator);
    let staged = concurrent(move || file.write(&writer, 0, b"later"));
    staged.recv_timeout(WAIT).unwrap();
    let pending = fixture.journal.load().unwrap().unwrap();
    let foreign = Snapshot {
        revision: 1,
        author: "other".into(),
        tree: [("foreign".into(), Entry::Directory)].into(),
    };
    assert!(matches!(
        fixture.store.publish(&foreign),
        Ok(Publish::Created(_))
    ));
    release.send(()).unwrap();
    assert_eq!(
        publication.recv_timeout(WAIT).unwrap(),
        Err(Fault::Disconnected)
    );
    assert!(matches!(coordinator.connect(), Err(Fault::Disconnected)));
    assert_eq!(fixture.journal.load().unwrap(), Some(pending));
    assert_eq!(fixture.store.latest().unwrap(), foreign);
}

#[test]
fn spec_parallel_002_restart() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"first");

    let (publication, release) = blocked_publication(&fixture, &coordinator);
    let staged = concurrent(move || file.write(&writer, 0, b"later"));
    staged.recv_timeout(WAIT).unwrap();
    let pending = fixture.journal.load().unwrap().unwrap();
    fixture
        .store
        .lose_publish_reply
        .store(true, Ordering::SeqCst);
    release.send(()).unwrap();
    assert_eq!(publication.recv_timeout(WAIT).unwrap(), Err(Fault::Io));
    assert_eq!(fixture.journal.load().unwrap(), Some(pending));
    assert_eq!(published_file(&fixture, 1, "file"), b"first");
    drop(coordinator);

    let recovered = fixture.start();
    let reader = recovered.connect().unwrap();
    assert_eq!(open(&reader, "file").read(&reader, SIZE), b"later");
    let done = concurrent(move || recovered.publish());
    assert_eq!(done.recv_timeout(WAIT).unwrap(), Ok(()));
    assert_eq!(published_file(&fixture, 1, "file"), b"first");
    assert_eq!(published_file(&fixture, 2, "file"), b"later");
    assert!(fixture.journal.load().unwrap().is_none());
}

#[test]
fn spec_parallel_006_reversal() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"old");

    fixture.store.reject_publish.store(true, Ordering::SeqCst);
    assert_eq!(coordinator.publish_pending(), Err(Fault::Io));
    let pending = fixture.journal.load().unwrap().unwrap();
    assert_eq!(pending.attempt.unwrap().revision, 1);
    fixture.store.reject_publish.store(false, Ordering::SeqCst);

    let (retry, retry_waiting, release_retry) = Gate::new();
    *fixture.store.gate.lock().unwrap() = Some(retry);
    let result = concurrent(move || writer.call(&file.write_request(0, b"new", false, true)));
    retry_waiting.recv_timeout(WAIT).unwrap();
    let peer_coordinator = coordinator.clone();
    let during_retry = concurrent(move || {
        let peer = peer_coordinator.connect().unwrap();
        open(&peer, "file").read(&peer, SIZE)
    });
    assert_eq!(during_retry.recv_timeout(WAIT).unwrap(), b"old");
    assert_eq!(result.try_recv(), Err(TryRecvError::Empty));

    let (overwrite, overwrite_waiting, release_overwrite) = Gate::new();
    *fixture.store.gate.lock().unwrap() = Some(overwrite);
    release_retry.send(()).unwrap();
    overwrite_waiting.recv_timeout(WAIT).unwrap();
    assert_eq!(published_file(&fixture, 1, "file"), b"old");
    assert_eq!(fixture.store.latest().unwrap().revision, 1);

    let peer_coordinator = coordinator.clone();
    let reversal = concurrent(move || {
        let peer = peer_coordinator.connect().unwrap();
        let file = open(&peer, "file");
        assert_eq!(file.read(&peer, SIZE), b"new");
        file.write(&peer, 0, b"old");
    });
    reversal.recv_timeout(WAIT).unwrap();
    assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
    release_overwrite.send(()).unwrap();
    assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(3)));
    assert_eq!(published_file(&fixture, 2, "file"), b"new");
    assert_eq!(fixture.store.latest().unwrap().revision, 2);
    drop(coordinator);

    let recovered = fixture.start();
    let reader = recovered.connect().unwrap();
    assert_eq!(open(&reader, "file").read(&reader, SIZE), b"old");
    let done = concurrent(move || recovered.publish());
    assert_eq!(done.recv_timeout(WAIT).unwrap(), Ok(()));
    assert_eq!(published_file(&fixture, 3, "file"), b"old");
    assert!(fixture.journal.load().unwrap().is_none());
}
