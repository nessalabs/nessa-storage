use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::sync::mpsc::{TryRecvError, sync_channel};
use std::thread;

use nessa_storage_project::coordinated::direct::{DirectRequest, Item, Output};
use nessa_storage_project::coordinated::{
    Client, Fault, MAX_IO, ROOT, Request, Response, SERVER_WINDOW,
};
use nessa_storage_project::{Entry, Journal, Store};

use super::fixture::{
    File, Fixture, Gate, READ_WRITE, Save, TestClock, WAIT, Wait, attr, lookup, rename,
};

struct Silent;

impl Output for Silent {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        panic!("unexpected put output: {item:?}");
    }
}

fn put(client: &dyn Client, path: &str, bytes: &[u8], create_only: bool) -> Result<(), Fault> {
    client.direct(
        &DirectRequest::Put {
            path: path.into(),
            data: bytes.to_vec(),
            create_only,
        },
        &mut Silent,
    )
}

fn mkdir(client: &dyn Client, name: &str) -> u64 {
    attr(
        client,
        &Request::Mkdir {
            parent: ROOT,
            name: name.into(),
        },
    )
    .ino
}

fn root_generation(client: &dyn Client) -> u64 {
    attr(client, &lookup(ROOT, ".")).generation
}

fn delegate(client: &dyn Client, file: File) {
    let current = file.attr(client);
    assert_eq!(
        client.call(&file.conditional_read(0, 32, Some(current.generation), true)),
        Ok(Response::Data {
            generation: current.generation,
            file_size: current.size,
            bytes: None,
            delegated: true,
        })
    );
}

#[test]
fn spec_direct_004_create() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let parent = mkdir(&reader, "dir");
    let before = attr(&reader, &lookup(ROOT, "dir")).generation;
    let (gate, publishing, release) = Gate::new();
    let (done, result) = sync_channel(1);
    *fixture.store.gate.lock().unwrap() = Some(gate);
    let data = vec![42; MAX_IO];
    thread::scope(|scope| {
        let data = &data;
        scope.spawn(move || done.send(put(&writer, "dir/file", data, true)).unwrap());

        publishing.recv_timeout(WAIT).unwrap();
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.store.latest().unwrap().revision, 0);
        let pending = fixture.journal.load().unwrap().unwrap();
        assert!(matches!(
            &pending.local["dir/file"],
            Entry::File { blob, executable: false } if blob.size() == MAX_IO as u64
        ));
        assert_eq!(pending.attempt.unwrap().tree, pending.local);
        assert!(attr(&reader, &lookup(ROOT, "dir")).generation > before);
        let file = attr(&reader, &lookup(parent, "file"));
        assert!(!file.executable);
        assert_eq!(
            File::open(&reader, file.ino, READ_WRITE).read(&reader, MAX_IO as u32),
            *data
        );

        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(()));
    });

    assert_eq!(fixture.store.latest().unwrap().revision, 1);
    assert!(fixture.journal.load().unwrap().is_none());
    let reopened = Fixture {
        store: fixture.store,
        journal: Arc::default(),
    }
    .start();
    let reader = reopened.connect().unwrap();
    let parent = attr(&reader, &lookup(ROOT, "dir")).ino;
    let file = attr(&reader, &lookup(parent, "file"));
    assert_eq!(
        File::open(&reader, file.ino, READ_WRITE).read(&reader, MAX_IO as u32),
        data
    );
}

#[test]
fn spec_direct_004_overwrite() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let writer = coordinator.connect().unwrap();
    let mounted = coordinator.connect().unwrap();
    let file = File::create(&mounted, ROOT, "script");
    file.write(&mounted, 0, b"previous content");
    let before = attr(
        &mounted,
        &Request::SetAttr {
            ino: file.ino,
            handle: Some(file.handle),
            size: None,
            executable: Some(true),
        },
    );
    let parent_before = root_generation(&mounted);

    assert_eq!(put(&writer, "script", b"new", false), Ok(()));
    let after = file.attr(&mounted);
    assert_eq!(after.ino, before.ino);
    assert!(after.executable);
    assert!(after.generation > before.generation);
    assert!(root_generation(&mounted) > parent_before);
    assert_eq!(file.read(&mounted, 32), b"new");
    assert_eq!(attr(&mounted, &lookup(ROOT, "script")), after);
    assert!(matches!(
        fixture.store.latest().unwrap().tree["script"],
        Entry::File {
            executable: true,
            ..
        }
    ));

    assert_eq!(put(&writer, "script", b"", false), Ok(()));
    assert_eq!(file.read(&mounted, 32), b"");
    assert!(file.attr(&mounted).executable);
    assert_eq!(fixture.store.latest().unwrap().revision, 2);
}

#[test]
fn spec_direct_004_barrier() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let mount = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let original = File::create(&mount, ROOT, "target");
    original.write(&mount, 0, b"old");
    let delegated = File::open(&reader, original.ino, READ_WRITE);
    delegate(&reader, delegated);
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, SERVER_WINDOW / 2));
    let (done, result) = sync_channel(1);

    thread::scope(|scope| {
        scope.spawn(|| done.send(put(&writer, "target", b"new", false)).unwrap());
        waiting.recv_timeout(WAIT).unwrap();
        assert!(reader.recall_pending());
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));

        assert_eq!(
            mount.call(&rename(ROOT, "target", ROOT, "moved")),
            Ok(Response::Done)
        );
        let replacement = File::create(&mount, ROOT, "target");
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(()));
        assert_eq!(original.read(&mount, 32), b"old");
        assert_eq!(replacement.read(&mount, 32), b"new");
    });
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert_eq!(clock.take_return_waits(), [SERVER_WINDOW]);

    let orphaned = File::create(&mount, ROOT, "orphaned");
    delegate(&reader, File::open(&reader, orphaned.ino, READ_WRITE));
    drop(reader);
    assert_eq!(put(&writer, "orphaned", b"after expiry", false), Ok(()));
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    assert!(clock.take_return_waits().is_empty());
    assert_eq!(orphaned.read(&mount, 32), b"after expiry");
}

#[test]
fn spec_direct_004_refusal() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let mount = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    mkdir(&mount, "dir");
    File::create(&mount, ROOT, "file");
    let pending = fixture.journal.load().unwrap();

    for (path, bytes, create_only, fault) in [
        ("file", vec![], true, Fault::Exists),
        ("dir", vec![], false, Fault::IsDirectory),
        ("file/child", vec![], false, Fault::NotDirectory),
        ("missing/child", vec![], false, Fault::Missing),
        ("../outside", vec![], false, Fault::Invalid),
        ("large", vec![0; MAX_IO + 1], false, Fault::TooLarge),
    ] {
        assert_eq!(put(&writer, path, &bytes, create_only), Err(fault));
        assert_eq!(fixture.journal.load().unwrap(), pending);
        assert_eq!(fixture.store.latest().unwrap().revision, 0);
    }
}

#[test]
fn spec_direct_004_uncertain() {
    for persisted_attempt in [false, true] {
        let fixture = Fixture::default();
        let coordinator = fixture.start();
        let writer = coordinator.connect().unwrap();
        if persisted_attempt {
            fixture
                .store
                .lose_publish_reply
                .store(true, Ordering::SeqCst);
        } else {
            *fixture.journal.next.lock().unwrap() = Some(Save::LoseReply);
        }
        assert_eq!(
            put(&writer, "first", b"durable", true),
            Err(Fault::Disconnected)
        );
        assert_eq!(
            put(&writer, "second", b"later", true),
            Err(Fault::Disconnected)
        );

        let pending = fixture.journal.load().unwrap().unwrap();
        assert_eq!(pending.attempt.is_some(), persisted_attempt);
        assert!(pending.local.contains_key("first"));
        assert!(!pending.local.contains_key("second"));
        assert_eq!(
            fixture.store.latest().unwrap().revision,
            u64::from(persisted_attempt)
        );
        drop((writer, coordinator));

        let coordinator = fixture.start();
        coordinator.publish().unwrap();
        assert_eq!(fixture.store.latest().unwrap().revision, 1);
        assert!(fixture.journal.load().unwrap().is_none());
        let reader = coordinator.connect().unwrap();
        let file = attr(&reader, &lookup(ROOT, "first"));
        assert_eq!(
            File::open(&reader, file.ino, READ_WRITE).read(&reader, 32),
            b"durable"
        );
    }
}
