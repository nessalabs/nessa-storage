use std::io::{self, ErrorKind};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use nessa_storage_project::coordinated::{
    Access, BrowseWindow, Client, Coordinator, Fault, LeaseClock, ROOT, Request, Response,
};
use nessa_storage_project::{Entry, Journal, Pending};

use super::{JournalFixture, PagedStore, WAIT, fixture, open};

#[derive(Default)]
struct Clock(Mutex<Duration>);

impl LeaseClock for Clock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(*self.0.lock().unwrap())
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        *self.0.lock().unwrap() += delay;
        Ok(())
    }
}

fn start(store: &Arc<PagedStore>, journal: &Arc<JournalFixture>) -> Arc<Coordinator> {
    Arc::new(Coordinator::new(open(store, journal), Arc::new(Clock::default())).unwrap())
}

fn lookup(parent: u64, name: &str) -> Request {
    Request::Lookup {
        parent,
        name: name.into(),
    }
}

fn inode(session: &dyn Client, parent: u64, name: &str) -> u64 {
    let response = session.call(&lookup(parent, name)).unwrap();
    let Response::Attr(attr) = response else {
        panic!("expected attributes, got {response:?}");
    };
    attr.ino
}

fn set_executable(ino: u64, executable: bool) -> Request {
    Request::SetAttr {
        ino,
        handle: None,
        size: None,
        executable: Some(executable),
    }
}

fn assert_executable(response: Result<Response, Fault>, expected: bool) {
    let Response::Attr(attr) = response.unwrap() else {
        panic!("expected attributes");
    };
    assert_eq!(attr.executable, expected);
}

fn run<T: Send + 'static>(operation: impl FnOnce() -> T + Send + 'static) -> Receiver<T> {
    let (completed, result) = sync_channel(1);
    thread::spawn(move || {
        let outcome = operation();
        let _ = completed.send(outcome);
    });
    result
}

struct Verification {
    resume: SyncSender<io::Result<()>>,
    published: Receiver<Result<(), Fault>>,
}

impl Verification {
    fn pause(store: &PagedStore, coordinator: Arc<Coordinator>) -> Self {
        let (waiting, resume) = store.pause_lookup(2, "dir/main");
        let published = run(move || coordinator.publish_pending());
        waiting
            .recv_timeout(WAIT)
            .expect("publisher never reached verification of revision 2");
        assert_eq!(store.latest_revision(), 2);
        Self { resume, published }
    }

    fn finish(self, outcome: io::Result<()>) -> Result<(), Fault> {
        self.resume.send(outcome).unwrap();
        self.published
            .recv_timeout(WAIT)
            .expect("publication did not finish after verification resumed")
    }
}

fn assert_pending_base(pending: &Pending, store: &PagedStore, revision: u64) {
    assert_eq!(pending.base.revision, revision);
    assert_eq!(pending.sparse_base, Some(store.root(revision).fingerprint));
}

fn drain(coordinator: Arc<Coordinator>) {
    run(move || coordinator.publish())
        .recv_timeout(WAIT)
        .expect("final publication did not finish")
        .unwrap();
}

#[test]
fn spec_parallel_004_projection() {
    let (store, journal) = fixture();
    let coordinator = start(&store, &journal);
    let writer = coordinator.connect().unwrap();
    let dir = inode(&writer, ROOT, "dir");
    let main = inode(&writer, dir, "main");
    assert_executable(writer.call(&set_executable(main, true)), true);

    let verification = Verification::pause(&store, coordinator.clone());
    let captured = journal.load().unwrap().unwrap();
    assert_pending_base(&captured, &store, 1);
    let attempt = captured.attempt.unwrap();
    assert_eq!(attempt.revision, 2);
    assert!(!captured.base.tree.contains_key("dir/second"));
    assert!(!attempt.tree.contains_key("dir/second"));

    let removed = run(move || {
        writer.call(&Request::Remove {
            parent: dir,
            name: "second".into(),
            directory: false,
        })
    });
    assert_eq!(
        removed
            .recv_timeout(WAIT)
            .expect("deletion waited for verification"),
        Ok(Response::Done)
    );
    let pending = journal.load().unwrap().unwrap();
    assert_pending_base(&pending, &store, 1);
    assert_eq!(
        pending.base.tree["dir/second"],
        store.root(1).snapshot.tree["dir/second"]
    );
    assert!(!pending.local.contains_key("dir/second"));
    verification.finish(Ok(())).unwrap();

    assert_eq!(store.latest_revision(), 2);
    let accepted = store.root(2);
    assert!(matches!(
        accepted.snapshot.tree["dir/main"],
        Entry::File {
            executable: true,
            ..
        }
    ));
    assert_eq!(
        accepted.snapshot.tree["dir/second"],
        store.root(1).snapshot.tree["dir/second"]
    );
    let pending = journal.load().unwrap().unwrap();
    assert_pending_base(&pending, &store, 2);
    assert!(pending.attempt.is_none());
    assert_eq!(
        pending.base.tree["dir/second"],
        accepted.snapshot.tree["dir/second"]
    );
    assert!(!pending.local.contains_key("dir/second"));
    let reader = coordinator.connect().unwrap();
    let dir = inode(&reader, ROOT, "dir");
    assert_eq!(reader.call(&lookup(dir, "second")), Err(Fault::Missing));
    assert_executable(reader.call(&lookup(dir, "main")), true);
    drop((reader, coordinator));

    let restarted = start(&store, &journal);
    let reader = restarted.connect().unwrap();
    let dir = inode(&reader, ROOT, "dir");
    assert_eq!(reader.call(&lookup(dir, "second")), Err(Fault::Missing));
    assert_executable(reader.call(&lookup(dir, "main")), true);
    drain(restarted);
    assert_eq!(store.latest_revision(), 3);
    let mut expected = accepted.snapshot.tree.clone();
    expected.remove("dir/second");
    assert_eq!(store.root(3).snapshot.tree, expected);
    assert!(journal.load().unwrap().is_none());
}

#[test]
fn spec_parallel_004_reversal() {
    for verification_succeeds in [true, false] {
        let (store, journal) = fixture();
        let coordinator = start(&store, &journal);
        let writer = coordinator.connect().unwrap();
        let dir = inode(&writer, ROOT, "dir");
        let main = inode(&writer, dir, "main");
        assert_executable(writer.call(&set_executable(main, true)), true);

        let verification = Verification::pause(&store, coordinator.clone());
        let captured = journal.load().unwrap().unwrap();
        assert_pending_base(&captured, &store, 1);
        assert_eq!(captured.attempt.as_ref().unwrap().revision, 2);
        let reversed = run(move || writer.call(&set_executable(main, false)));
        assert_executable(
            reversed
                .recv_timeout(WAIT)
                .expect("reversal waited for verification"),
            false,
        );
        let pending = journal.load().unwrap().unwrap();
        assert_eq!(pending.base, captured.base);
        assert_eq!(pending.local, captured.base.tree);
        assert_eq!(pending.attempt, captured.attempt);

        if verification_succeeds {
            verification.finish(Ok(())).unwrap();
            let adopted = journal.load().unwrap().unwrap();
            assert_pending_base(&adopted, &store, 2);
            assert!(adopted.attempt.is_none());
            let reader = coordinator.connect().unwrap();
            let dir = inode(&reader, ROOT, "dir");
            assert_executable(reader.call(&lookup(dir, "main")), false);
        } else {
            let timeout = io::Error::new(ErrorKind::TimedOut, "verification unavailable");
            assert_eq!(verification.finish(Err(timeout)), Err(Fault::Io));
            assert_eq!(journal.load().unwrap(), Some(pending));
        }
        assert_eq!(store.latest_revision(), 2);
        assert!(matches!(
            store.root(2).snapshot.tree["dir/main"],
            Entry::File {
                executable: true,
                ..
            }
        ));
        drop(coordinator);

        let restarted = start(&store, &journal);
        let reader = restarted.connect().unwrap();
        let dir = inode(&reader, ROOT, "dir");
        assert_executable(reader.call(&lookup(dir, "main")), false);
        drain(restarted);
        assert_eq!(store.latest_revision(), 3);
        assert_eq!(store.root(3).snapshot.tree, store.root(1).snapshot.tree);
        assert!(journal.load().unwrap().is_none());
    }
}

#[test]
fn spec_parallel_005_index() {
    let (store, journal) = fixture();
    let coordinator = start(&store, &journal);
    let reader = Arc::new(coordinator.connect().unwrap());
    let writer = coordinator.connect().unwrap();
    let dir = inode(reader.as_ref(), ROOT, "dir");
    let main = inode(reader.as_ref(), dir, "main");
    let open = |client: &dyn Client, write| {
        let response = client
            .call(&Request::Open {
                ino: main,
                access: Access {
                    read: true,
                    write,
                    truncate: false,
                },
            })
            .unwrap();
        let Response::Opened { attr, handle } = response else {
            panic!("expected open handle, got {response:?}");
        };
        (attr, handle)
    };
    let (original, handle) = open(reader.as_ref(), false);
    let (_, writer_handle) = open(&writer, true);
    let read = |known| Request::Read {
        ino: main,
        handle,
        offset: 0,
        size: 32,
        known: Some(known),
        delegate: true,
    };
    let (waiting, resume) = store.pause_lookup(1, "dir/main");
    let delayed = {
        let reader = reader.clone();
        let request = read(original.generation);
        run(move || reader.call(&request))
    };
    waiting
        .recv_timeout(WAIT)
        .expect("read never reached the cold index lookup");

    let updated = run(move || {
        writer.call(&Request::Write {
            ino: main,
            handle: writer_handle,
            offset: 0,
            data: b"modified".to_vec(),
            append: false,
            sync: false,
        })
    });
    assert_eq!(
        updated
            .recv_timeout(WAIT)
            .expect("write waited for the reader's index lookup"),
        Ok(Response::Written(8))
    );
    resume.send(Ok(())).unwrap();
    assert_eq!(
        delayed
            .recv_timeout(WAIT)
            .expect("read did not finish after the index lookup resumed"),
        Ok(Response::Data {
            generation: original.generation,
            file_size: original.size,
            bytes: None,
            delegated: false,
        })
    );

    let reply = reader.call(&read(original.generation)).unwrap();
    let Response::Data {
        generation,
        file_size,
        bytes: Some(bytes),
        delegated: false,
    } = reply
    else {
        panic!("expected updated file data, got {reply:?}");
    };
    assert!(generation > original.generation);
    assert_eq!(bytes, b"modified");
    assert_eq!(
        reader.call(&read(generation)),
        Ok(Response::Data {
            generation,
            file_size,
            bytes: None,
            delegated: true,
        })
    );
}

#[test]
fn spec_browse_004_store_fault() {
    let (store, journal) = fixture();
    let coordinator = start(&store, &journal);
    let reader = coordinator.connect().unwrap();
    let parent = inode(&reader, ROOT, "dir");
    let window = BrowseWindow::Short;
    let existing = Request::Browse(window, Box::new(lookup(parent, "main")));
    let (waiting, resume) = store.pause_lookup(store.latest_revision(), "dir/main");
    thread::scope(|scope| {
        let response = scope.spawn(|| reader.call(&existing));
        waiting.recv_timeout(WAIT).unwrap();
        resume.send(Err(ErrorKind::NotFound.into())).unwrap();
        assert_eq!(response.join().unwrap(), Err(Fault::Missing));
    });
    assert!(matches!(
        reader.call(&existing),
        Ok(Response::Browsed { reply, delegated: true, .. }) if matches!(*reply, Response::Attr(_))
    ));
    let absent = Request::Browse(window, Box::new(lookup(parent, "missing")));
    assert!(matches!(
        reader.call(&absent),
        Ok(Response::Browsed { reply, delegated: true, .. }) if *reply == Response::MissingChild
    ));
}
