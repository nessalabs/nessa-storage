use std::sync::Arc;
use std::sync::mpsc::{TryRecvError, sync_channel};
use std::thread;
use std::time::Duration;

use nessa_storage_project::Journal;
use nessa_storage_project::coordinated::{
    Access, Client, Fault, LeaseClock, MAX_IO, MAX_SERVER_WINDOW, ROOT, Request, Response,
    SERVER_WINDOW,
};

use super::fixture::{
    File, Fixture, Gate, READ_WRITE, Save, TestClock, WAIT, Wait, attr, lookup, rename, unlink,
};

const READ_SIZE: u32 = 16;
const TRUNCATE: Access = Access {
    truncate: true,
    ..READ_WRITE
};

fn data(
    generation: u64,
    file_size: u64,
    bytes: Option<&[u8]>,
    delegated: bool,
) -> Result<Response, Fault> {
    Ok(Response::Data {
        generation,
        file_size,
        bytes: bytes.map(<[u8]>::to_vec),
        delegated,
    })
}

fn validate(
    file: File,
    client: &dyn Client,
    generation: u64,
    delegate: bool,
) -> Result<Response, Fault> {
    client.call(&file.conditional_read(0, READ_SIZE, Some(generation), delegate))
}

fn grant(file: File, client: &dyn Client) -> u64 {
    let (generation, file_size, bytes) = file.read_data(client, 0, READ_SIZE);
    assert_eq!(file_size.min(u64::from(READ_SIZE)), bytes.len() as u64);
    assert_eq!(
        validate(file, client, generation, true),
        data(generation, file_size, None, true)
    );
    generation
}

#[test]
fn spec_lease_001_unchanged() {
    let coordinator = Fixture::default().start();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&reader, ROOT, "file");
    file.write(&reader, 0, b"abcdef");
    let (generation, file_size, bytes) = file.read_data(&reader, 1, READ_SIZE);
    assert_eq!(file_size, 6);
    assert_eq!(bytes, b"bcdef");

    let contained = file.conditional_read(2, 3, Some(generation), false);
    assert_eq!(reader.call(&contained), data(generation, 6, None, false));
    assert_eq!(
        file.read_data(&reader, 2, 3),
        (generation, 6, b"cde".to_vec())
    );

    let eof = file.conditional_read(6, READ_SIZE, Some(generation), false);
    assert_eq!(reader.call(&eof), data(generation, 6, None, false));
    assert_eq!(
        file.read_data(&reader, 6, READ_SIZE),
        (generation, 6, Vec::new())
    );
}

#[test]
fn spec_lease_001_changed() {
    let coordinator = Fixture::default().start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"abcdef");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    let (old, file_size, bytes) = peer.read_data(&reader, 1, 3);
    assert_eq!(file_size, 6);
    assert_eq!(bytes, b"bcd");

    file.write(&writer, 1, b"XYZ");
    let new = file.attr(&writer).generation;
    assert_ne!(new, old);
    let changed = peer.conditional_read(1, 3, Some(old), true);
    assert_eq!(reader.call(&changed), data(new, 6, Some(b"XYZ"), false));

    let (eof, file_size, bytes) = peer.read_data(&reader, 6, READ_SIZE);
    assert_eq!(file_size, 6);
    assert!(bytes.is_empty());
    assert_eq!(eof, new);
    file.append(&writer, b"tail");
    let appended = file.attr(&writer).generation;
    assert_ne!(appended, eof);
    let previously_empty = peer.conditional_read(6, READ_SIZE, Some(eof), false);
    assert_eq!(
        reader.call(&previously_empty),
        data(appended, 10, Some(b"tail"), false)
    );
}

#[test]
fn spec_lease_001_handle() {
    let coordinator = Fixture::default().start();
    let owner = coordinator.connect().unwrap();
    let outsider = coordinator.connect().unwrap();
    let file = File::create(&owner, ROOT, "file");
    let unrelated = File::create(&owner, ROOT, "other");
    let (generation, file_size, bytes) = file.read_data(&owner, 0, READ_SIZE);
    assert_eq!(file_size, 0);
    assert!(bytes.is_empty());

    assert_eq!(
        validate(file, &outsider, generation, true),
        Err(Fault::BadHandle)
    );
    let wrong_inode = File {
        ino: unrelated.ino,
        ..file
    };
    assert_eq!(
        validate(wrong_inode, &owner, generation, true),
        Err(Fault::BadHandle)
    );
    let write_only = File::open(
        &owner,
        file.ino,
        Access {
            read: false,
            ..READ_WRITE
        },
    );
    assert_eq!(
        validate(write_only, &owner, generation, true),
        Err(Fault::BadHandle)
    );
    let oversized = file.conditional_read(0, (MAX_IO + 1) as u32, Some(generation), true);
    assert_eq!(owner.call(&oversized), Err(Fault::TooLarge));
    file.close(&owner);
    assert_eq!(
        validate(file, &owner, generation, true),
        Err(Fault::BadHandle)
    );
}

#[test]
fn spec_lease_001_truncate() {
    for mode in ["open", "create", "resize"] {
        let fixture = Fixture::default();
        let clock = Arc::new(TestClock::default());
        let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
        clock.take_waits();
        let reader = coordinator.connect().unwrap();
        let writer = coordinator.connect().unwrap();
        let file = File::create(&writer, ROOT, "file");
        file.write(&writer, 0, b"content");
        let peer = File::open(&reader, file.ino, READ_WRITE);
        let before = grant(peer, &reader);

        let request = match mode {
            "open" => Request::Open {
                ino: file.ino,
                access: TRUNCATE,
            },
            "create" => Request::Create {
                parent: ROOT,
                name: "file".into(),
                executable: false,
                exclusive: false,
                access: TRUNCATE,
            },
            _ => Request::SetAttr {
                ino: file.ino,
                handle: Some(file.handle),
                size: Some(0),
                executable: None,
            },
        };
        let expected_waits = if mode == "resize" {
            *clock.next_wait.lock().unwrap() = Some(Wait::Advance(SERVER_WINDOW / 2));
            vec![SERVER_WINDOW, SERVER_WINDOW / 2]
        } else {
            vec![SERVER_WINDOW]
        };
        let result = writer.call(&request).unwrap();
        let (Response::Opened { attr, .. } | Response::Attr(attr)) = result else {
            panic!("expected attributes for {mode}, got {result:?}");
        };
        assert_eq!(attr.ino, file.ino, "{mode}");
        assert_eq!(attr.size, 0, "{mode}");
        assert_eq!(clock.take_waits(), expected_waits, "{mode}");
        assert_ne!(attr.generation, before, "{mode}");
        assert_eq!(
            validate(peer, &reader, before, true),
            data(attr.generation, 0, Some(b""), false),
            "{mode}"
        );
    }
}

#[test]
fn create_truncate_rechecks_the_bound_inode_and_its_lease_after_waiting() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let creator = coordinator.connect().unwrap();
    let mover = coordinator.connect().unwrap();
    let original_reader = coordinator.connect().unwrap();
    let replacement_reader = coordinator.connect().unwrap();
    let original = File::create(&mover, ROOT, "target");
    let replacement = File::create(&mover, ROOT, "replacement");
    original.write(&mover, 0, b"original");
    replacement.write(&mover, 0, b"replacement");
    let original_peer = File::open(&original_reader, original.ino, READ_WRITE);
    let replacement_peer = File::open(&replacement_reader, replacement.ino, READ_WRITE);
    grant(original_peer, &original_reader);
    clock.advance(SERVER_WINDOW / 4);
    grant(replacement_peer, &replacement_reader);

    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (completed, result) = sync_channel(1);
    let (moved, moves) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            let request = Request::Create {
                parent: ROOT,
                name: "target".into(),
                executable: false,
                exclusive: false,
                access: TRUNCATE,
            };
            completed.send(creator.call(&request)).unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        scope.spawn(|| {
            moved
                .send([
                    mover.call(&rename(ROOT, "target", ROOT, "previous")),
                    mover.call(&rename(ROOT, "replacement", ROOT, "target")),
                ])
                .unwrap();
        });
        let renames = moves.recv_timeout(WAIT);
        let released = release.send(());
        assert_eq!(
            renames.expect("target replacement while create waits"),
            [Ok(Response::Done), Ok(Response::Done)]
        );
        released.unwrap();
        let response = result.recv_timeout(WAIT).unwrap();
        let Ok(Response::Opened { attr, .. }) = response else {
            panic!("expected truncation of the replacement, got {response:?}");
        };
        assert_eq!(attr.ino, replacement.ino);
        assert_eq!(attr.size, 0);
    });
    assert_eq!(
        clock.take_waits(),
        [SERVER_WINDOW * 3 / 4, SERVER_WINDOW / 4]
    );
    assert_eq!(original.read(&mover, READ_SIZE), b"original");
    assert!(replacement.read(&mover, READ_SIZE).is_empty());
}

#[test]
fn spec_lease_001_detached() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let original = File::create(&writer, ROOT, "before");
    original.write(&writer, 0, b"open");
    let peer = File::open(&reader, original.ino, READ_WRITE);
    let before = grant(peer, &reader);

    assert_eq!(
        writer.call(&rename(ROOT, "before", ROOT, "after")),
        Ok(Response::Done)
    );
    assert_eq!(attr(&writer, &lookup(ROOT, "after")).ino, original.ino);
    assert_eq!(writer.call(&unlink(ROOT, "after")), Ok(Response::Done));
    let replacement = File::create(&writer, ROOT, "after");
    assert_ne!(replacement.ino, original.ino);
    replacement.write(&writer, 0, b"replacement");
    assert!(!original.attr(&writer).linked);
    assert!(clock.take_waits().is_empty());

    let linked = fixture.journal.load().unwrap();
    original.write(&writer, 0, b"edit");
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_eq!(fixture.journal.load().unwrap(), linked);
    let detached = original.attr(&writer).generation;
    assert_ne!(detached, before);
    assert_eq!(
        validate(peer, &reader, before, true),
        data(detached, 4, Some(b"edit"), false)
    );
    assert_eq!(replacement.read(&writer, READ_SIZE), b"replacement");
    peer.close(&reader);
    assert_eq!(
        validate(peer, &reader, detached, true),
        Err(Fault::BadHandle)
    );
}

#[test]
fn spec_lease_002_writer() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let later_reader = coordinator.connect().unwrap();
    let racing_reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"old");
    let unrelated = File::create(&writer, ROOT, "unrelated");
    unrelated.write(&writer, 0, b"other bytes");
    let other = File::open(&racing_reader, unrelated.ino, READ_WRITE);
    let peer = File::open(&reader, file.ino, READ_WRITE);
    let later = File::open(&later_reader, file.ino, READ_WRITE);
    let racing = File::open(&racing_reader, file.ino, READ_WRITE);
    let old = grant(peer, &reader);
    clock.advance(SERVER_WINDOW / 4);
    assert_eq!(grant(later, &later_reader), old);
    assert_eq!(
        racing.read_data(&racing_reader, 0, READ_SIZE),
        (old, 3, b"old".to_vec())
    );

    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (saving, journal_entered, save) = Gate::new();
    *fixture.journal.next.lock().unwrap() = Some(Save::Block(saving));
    let before = fixture.journal.load().unwrap();
    let (completed, result) = sync_channel(1);
    let (read, progress) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&file.write_request(0, b"new", true, false)))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), before);

        scope.spawn(|| {
            read.send((
                other.read_data(&racing_reader, 0, READ_SIZE),
                [
                    validate(racing, &racing_reader, old, true),
                    validate(racing, &racing_reader, old, true),
                ],
            ))
            .unwrap();
        });
        let reads = progress.recv_timeout(WAIT);
        let released = release.send(());
        let ((_, file_size, bytes), validations) = reads.expect("reads while the writer waits");
        released.unwrap();
        assert_eq!(file_size, 11);
        assert_eq!(bytes, b"other bytes");
        assert_eq!(
            validations,
            std::array::from_fn(|_| data(old, 3, None, false))
        );
        journal_entered.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), before);
        save.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(3)));
    });
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_ne!(fixture.journal.load().unwrap(), before);
    let current = file.attr(&writer).generation;
    assert_eq!(
        validate(peer, &reader, old, false),
        data(current, 6, Some(b"oldnew"), false)
    );
}

#[test]
fn spec_lease_002_surrender() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let owner = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&owner, ROOT, "file");
    file.write(&owner, 0, b"old");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    grant(peer, &reader);

    assert_eq!(peer.attr(&reader).size, 3);
    file.write(&owner, 0, b"new");
    assert_eq!(peer.read(&reader, READ_SIZE), b"new");
    assert!(clock.take_waits().is_empty());

    grant(file, &owner);
    file.write(&owner, 0, b"own");
    assert_eq!(peer.read(&reader, READ_SIZE), b"own");
    assert!(clock.take_waits().is_empty());
}

#[test]
fn spec_lease_002_disconnect() {
    for reverse in [false, true] {
        for elapsed in [Duration::ZERO, SERVER_WINDOW * 3 / 4, SERVER_WINDOW] {
            let fixture = Fixture::default();
            let clock = Arc::new(TestClock::default());
            let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
            clock.take_waits();
            let writer = coordinator.connect().unwrap();
            let early_reader = coordinator.connect().unwrap();
            let late_reader = coordinator.connect().unwrap();
            let file = File::create(&writer, ROOT, "file");
            file.write(&writer, 0, b"old");
            let early = File::open(&early_reader, file.ino, READ_WRITE);
            let late = File::open(&late_reader, file.ino, READ_WRITE);
            grant(early, &early_reader);
            clock.advance(SERVER_WINDOW / 4);
            grant(late, &late_reader);
            assert_eq!(writer.call(&unlink(ROOT, "file")), Ok(Response::Done));
            file.close(&writer);

            if reverse {
                drop((late_reader, early_reader));
            } else {
                drop((early_reader, late_reader));
            }
            let rebound = File::create(&writer, ROOT, "file");
            assert_ne!(rebound.ino, file.ino);
            assert!(clock.take_waits().is_empty());

            clock.advance(elapsed);
            rebound.write(&writer, 0, b"rebound");
            let remaining = SERVER_WINDOW - elapsed;
            let expected = (remaining != Duration::ZERO).then_some(remaining);
            assert_eq!(
                clock.take_waits().as_slice(),
                expected.as_slice(),
                "reverse={reverse}, elapsed={elapsed:?}"
            );
            assert_eq!(rebound.read(&writer, READ_SIZE), b"rebound");
        }
    }
}

#[test]
fn disconnected_grant_survives_rebinding_the_same_linked_file() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&reader, ROOT, "file");
    file.write(&reader, 0, b"old");
    grant(file, &reader);
    drop(reader);

    let writer = coordinator.connect().unwrap();
    let entry = attr(&writer, &lookup(ROOT, "file"));
    assert_ne!(entry.ino, file.ino);
    let rebound = File::open(&writer, entry.ino, READ_WRITE);
    assert_eq!(
        rebound.read_data(&writer, 0, READ_SIZE),
        (entry.generation, 3, b"old".to_vec())
    );
    assert!(clock.take_waits().is_empty());

    rebound.write(&writer, 0, b"new");
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_eq!(rebound.read(&writer, READ_SIZE), b"new");
}

#[test]
fn spec_lease_002_restart() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"durable");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    grant(peer, &reader);
    drop((reader, writer, coordinator));

    let clock = Arc::new(TestClock::default());
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (completed, result) = sync_channel(1);
    let restarted = thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(fixture.start_with_clock(clock.clone()))
                .unwrap()
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(matches!(result.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(clock.take_waits(), [MAX_SERVER_WINDOW]);
        release.send(()).unwrap();
        result.recv_timeout(WAIT).unwrap().unwrap()
    });
    let fresh = restarted.connect().unwrap();
    let entry = attr(&fresh, &lookup(ROOT, "file"));
    let recovered = File::open(&fresh, entry.ino, READ_WRITE);
    assert_eq!(recovered.read(&fresh, READ_SIZE), b"durable");
    recovered.append(&fresh, b"!");
    assert!(clock.take_waits().is_empty());

    drop((fresh, restarted));
    let restarted = fixture.start();
    let fresh = restarted.connect().unwrap();
    let entry = attr(&fresh, &lookup(ROOT, "file"));
    assert_eq!(
        File::open(&fresh, entry.ino, READ_WRITE).read(&fresh, READ_SIZE),
        b"durable!"
    );
}

#[test]
fn spec_lease_002_failure() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    *clock.next_wait.lock().unwrap() = Some(Wait::Reject);
    assert!(matches!(
        fixture.start_with_clock(clock.clone()),
        Err(Fault::Io)
    ));

    enum Failure {
        ClockRead,
        ClockWait(Wait),
        Journal,
    }

    for failure in [
        Failure::ClockRead,
        Failure::ClockWait(Wait::Reject),
        Failure::ClockWait(Wait::Advance(Duration::ZERO)),
        Failure::ClockWait(Wait::Rewind(SERVER_WINDOW / 2)),
        Failure::Journal,
    ] {
        let fixture = Fixture::default();
        let clock = Arc::new(TestClock::default());
        let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
        clock.take_waits();
        let writer = coordinator.connect().unwrap();
        let reader = coordinator.connect().unwrap();
        let file = File::create(&writer, ROOT, "file");
        file.write(&writer, 0, b"retained");
        let peer = File::open(&reader, file.ino, READ_WRITE);
        let generation = grant(peer, &reader);
        let durable = fixture.journal.load().unwrap();

        let fault = match failure {
            Failure::ClockRead => {
                *clock.next_now.lock().unwrap() = Some(Fault::Io);
                Fault::Io
            }
            Failure::ClockWait(wait) => {
                *clock.next_wait.lock().unwrap() = Some(wait);
                Fault::Io
            }
            Failure::Journal => {
                *fixture.journal.next.lock().unwrap() = Some(Save::Reject);
                Fault::Disconnected
            }
        };
        let outcome = writer.call(&file.write_request(0, b"invalid", false, false));
        assert_eq!(outcome, Err(fault));
        if fault == Fault::Disconnected {
            assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
            assert_eq!(
                reader.call(&peer.read_request(READ_SIZE)),
                Err(Fault::Disconnected)
            );
        } else {
            clock.advance(SERVER_WINDOW);
            assert_eq!(
                validate(peer, &reader, generation, true),
                data(generation, 8, None, true)
            );
        }
        assert_eq!(fixture.journal.load().unwrap(), durable);
        drop((reader, writer, coordinator));

        let restarted = fixture.start();
        let fresh = restarted.connect().unwrap();
        let entry = attr(&fresh, &lookup(ROOT, "file"));
        let recovered = File::open(&fresh, entry.ino, READ_WRITE);
        assert_eq!(recovered.read(&fresh, READ_SIZE), b"retained");
    }
}

#[test]
fn writer_rechecks_journal_health_after_waiting() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let other_writer = coordinator.connect().unwrap();
    let target = File::create(&writer, ROOT, "target");
    target.write(&writer, 0, b"retained");
    let other = File::create(&other_writer, ROOT, "other");
    other.write(&other_writer, 0, b"also retained");
    let holding = File::open(&reader, target.ino, READ_WRITE);
    grant(holding, &reader);

    let before = fixture.journal.load().unwrap();
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (completed, result) = sync_channel(1);
    let (other_completed, other_result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&target.write_request(0, b"rejected", false, false)))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        *fixture.journal.next.lock().unwrap() = Some(Save::Reject);
        scope.spawn(|| {
            other_completed
                .send(other_writer.call(&other.write_request(0, b"rejected", false, false)))
                .unwrap();
        });
        let failed = other_result.recv_timeout(WAIT);
        let released = release.send(());
        assert_eq!(
            failed.expect("independent write while the writer waits"),
            Err(Fault::Disconnected)
        );
        released.unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Err(Fault::Disconnected));
    });
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_eq!(fixture.journal.load().unwrap(), before);
}

#[test]
fn spec_recall_001_surrender() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"old");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    grant(peer, &reader);
    assert!(!reader.recall_pending());

    let before = fixture.journal.load().unwrap();
    let granted_at = clock.now().unwrap();
    let poll = SERVER_WINDOW / 8;
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, poll));
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&file.write_request(0, b"new", false, false)))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(reader.recall_pending());
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), before);
        assert_eq!(reader.call(&Request::YieldRead), Ok(Response::Done));
        assert!(!reader.recall_pending());
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(3)));
    });
    assert_eq!(clock.now().unwrap() - granted_at, poll);
    assert_eq!(clock.take_return_waits(), [SERVER_WINDOW]);
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_eq!(peer.read(&reader, READ_SIZE), b"new");
}

#[test]
fn spec_recall_001_lost() {
    for disconnect in [false, true] {
        let fixture = Fixture::default();
        let clock = Arc::new(TestClock::default());
        let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
        clock.take_waits();
        let writer = coordinator.connect().unwrap();
        let reader = coordinator.connect().unwrap();
        let file = File::create(&writer, ROOT, "file");
        file.write(&writer, 0, b"old");
        let peer = File::open(&reader, file.ino, READ_WRITE);
        grant(peer, &reader);

        let before = fixture.journal.load().unwrap();
        let granted_at = clock.now().unwrap();
        let poll = SERVER_WINDOW / 8;
        let (gate, waiting, release) = Gate::new();
        *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, poll));
        let (next_gate, next_waiting, next_release) = Gate::new();
        let (completed, result) = sync_channel(1);
        thread::scope(|scope| {
            scope.spawn(|| {
                completed
                    .send(writer.call(&file.write_request(0, b"new", false, false)))
                    .unwrap();
            });
            waiting.recv_timeout(WAIT).unwrap();
            assert!(reader.recall_pending());
            if disconnect {
                drop(reader);
            }
            *clock.next_wait.lock().unwrap() = Some(Wait::Block(next_gate));
            release.send(()).unwrap();
            next_waiting.recv_timeout(WAIT).unwrap();
            assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
            assert_eq!(fixture.journal.load().unwrap(), before);
            next_release.send(()).unwrap();
            assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(3)));
        });

        assert_eq!(clock.now().unwrap() - granted_at, SERVER_WINDOW);
        let waits = [SERVER_WINDOW, SERVER_WINDOW - poll];
        let recall_waits = if disconnect { &waits[..1] } else { &waits[..] };
        assert_eq!(clock.take_return_waits(), recall_waits);
        assert_eq!(clock.take_waits(), waits);
        assert_eq!(file.read(&writer, READ_SIZE), b"new");
    }
}

#[test]
fn spec_recall_001_multiple() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let later_reader = coordinator.connect().unwrap();
    let unrelated_reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    file.write(&writer, 0, b"old");
    let unrelated = File::create(&writer, ROOT, "unrelated");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    let later = File::open(&later_reader, file.ino, READ_WRITE);
    let other = File::open(&unrelated_reader, unrelated.ino, READ_WRITE);
    grant(peer, &reader);
    clock.advance(SERVER_WINDOW / 4);
    grant(later, &later_reader);
    grant(other, &unrelated_reader);

    let before = fixture.journal.load().unwrap();
    let granted_at = clock.now().unwrap();
    let poll = SERVER_WINDOW / 8;
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, poll));
    let (next_gate, next_waiting, next_release) = Gate::new();
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&file.write_request(0, b"new", false, false)))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(reader.recall_pending());
        assert!(later_reader.recall_pending());
        assert!(!unrelated_reader.recall_pending());
        assert_eq!(reader.call(&Request::YieldRead), Ok(Response::Done));
        *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(next_gate, poll));
        release.send(()).unwrap();

        next_waiting.recv_timeout(WAIT).unwrap();
        assert!(later_reader.recall_pending());
        assert!(!unrelated_reader.recall_pending());
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), before);
        assert_eq!(later.attr(&later_reader).size, 3);
        assert!(!later_reader.recall_pending());
        next_release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Written(3)));
    });

    assert_eq!(clock.now().unwrap() - granted_at, 2 * poll);
    let waits = [SERVER_WINDOW, SERVER_WINDOW - poll];
    assert_eq!(clock.take_return_waits(), waits);
    assert_eq!(clock.take_waits(), waits);
    assert_eq!(later.read(&later_reader, READ_SIZE), b"new");
}

#[test]
fn recall_query_does_not_wait_for_the_coordinator() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "file");
    let unrelated = File::create(&writer, ROOT, "unrelated");
    let peer = File::open(&reader, file.ino, READ_WRITE);
    grant(peer, &reader);

    let (saving, journal_entered, save) = Gate::new();
    *fixture.journal.next.lock().unwrap() = Some(Save::Block(saving));
    let (queried, pending) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| unrelated.write(&writer, 0, b"new"));
        journal_entered.recv_timeout(WAIT).unwrap();
        scope.spawn(|| queried.send(reader.recall_pending()).unwrap());
        let result = pending.recv_timeout(WAIT / 2);
        save.send(()).unwrap();
        assert_eq!(result, Ok(false));
    });
}
