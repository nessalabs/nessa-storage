use std::{
    io,
    sync::{Mutex, mpsc::sync_channel},
    thread,
};

use crate::{
    Journal, Pending, Publish, Snapshot, Span, Store, Workspace,
    coordinated::{
        Access, Attr, BrowseWindow, CLIENT_WINDOW, Client, Coordinator, Kind, ROOT, Session,
    },
};

use super::*;

const READ: Access = Access {
    read: true,
    write: false,
    truncate: false,
};
const WRITE: Access = Access {
    write: true,
    ..READ
};

struct EmptyStore;

impl Store for EmptyStore {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(Snapshot::empty())
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        Ok(None)
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish");
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected fetch");
    }
}

#[derive(Default)]
struct MemoryJournal(Mutex<Option<Pending>>);

impl Journal for MemoryJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.0.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        *self.0.lock().unwrap() = Some(pending.clone());
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

#[derive(Default)]
struct TestClock {
    now: Mutex<Duration>,
    wait: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl TestClock {
    fn advance(&self, elapsed: Duration) {
        *self.now.lock().unwrap() += elapsed;
    }
}

impl LeaseClock for TestClock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(*self.now.lock().unwrap())
    }

    fn wait(&self, duration: Duration) -> Result<(), Fault> {
        let wait = self.wait.lock().unwrap().take();
        if let Some(wait) = wait {
            wait();
        }
        self.advance(duration);
        Ok(())
    }
}

struct Fixture {
    reader: Session,
    writer: Session,
    clock: Arc<TestClock>,
    cache: ReadCache,
    calls: Vec<Request>,
    ino: u64,
    editor: u64,
}

impl Fixture {
    fn new(bytes: &[u8]) -> Self {
        let clock = Arc::new(TestClock::default());
        let workspace = Workspace::open(
            Arc::new(EmptyStore),
            Arc::new(MemoryJournal::default()),
            "test".into(),
        )
        .unwrap();
        let coordinator = Arc::new(Coordinator::new(workspace, clock.clone()).unwrap());
        let writer = coordinator.connect().unwrap();
        let reader = coordinator.connect().unwrap();
        let Response::Opened { attr, handle } = writer
            .call(&Request::Create {
                parent: ROOT,
                name: "file".into(),
                executable: false,
                exclusive: true,
                access: WRITE,
            })
            .unwrap()
        else {
            panic!("expected create reply");
        };
        let mut fixture = Self {
            reader,
            writer,
            cache: ReadCache::with_pages(Some(clock.clone()), Box::<Pages>::default()),
            calls: Vec::new(),
            clock,
            ino: attr.ino,
            editor: handle,
        };
        fixture.write(bytes);
        assert_eq!(
            fixture.call(Request::Lookup {
                parent: ROOT,
                name: "file".into(),
            }),
            Ok(Response::Attr(Attr {
                size: bytes.len() as u64,
                generation: attr.generation + u64::from(!bytes.is_empty()),
                ..attr
            }))
        );
        fixture.calls.clear();
        fixture
    }

    fn call(&mut self, request: Request) -> Result<Response, Fault> {
        self.cache.call(&request, |wire| {
            self.calls.push(wire.clone());
            checked(&self.reader, wire)
        })
    }

    fn open(&mut self, access: Access) -> (Attr, u64) {
        let Response::Opened { attr, handle } = self
            .call(Request::Open {
                ino: self.ino,
                access,
            })
            .unwrap()
        else {
            panic!("expected open reply");
        };
        (attr, handle)
    }

    fn write(&self, bytes: &[u8]) {
        assert_eq!(
            checked(&self.writer, &self.write_request(bytes)),
            Ok(Response::Written(bytes.len() as u32))
        );
    }

    fn write_request(&self, bytes: &[u8]) -> Request {
        Request::Write {
            ino: self.ino,
            handle: self.editor,
            offset: 0,
            data: bytes.to_vec(),
            append: false,
            sync: false,
        }
    }

    fn stat_request(&self, handle: u64) -> Request {
        Request::Attr {
            ino: self.ino,
            handle: Some(handle),
        }
    }

    fn read_request(&self, handle: u64, offset: u64, size: u32) -> Request {
        Window::new(self.ino, handle, offset, size)
            .unwrap()
            .request(None, false)
    }

    fn read(&mut self, attr: Attr, handle: u64, offset: u64, size: u32, expected: &[u8]) {
        assert_eq!(
            self.call(self.read_request(handle, offset, size)),
            Ok(data(attr.generation, attr.size, expected.to_vec()))
        );
    }

    fn renew(&mut self) {
        assert!(matches!(
            self.call(Request::Attr {
                ino: ROOT,
                handle: None
            }),
            Ok(Response::Attr(_))
        ));
        assert!(self.cache.has_grant());
    }
}

fn checked(client: &dyn Client, wire: &Request) -> Result<Response, Fault> {
    let reply = client.call(wire)?;
    assert!(wire.accepts(&reply), "{wire:?}: {reply:?}");
    Ok(reply)
}

#[test]
fn spec_sweep_001_warm() {
    let bytes: Vec<u8> = (0..65536).map(|index| (index % 251) as u8).collect();
    let mut fixture = Fixture::new(&bytes);
    let (attr, cold) = fixture.open(READ);
    assert_eq!(
        fixture.call(fixture.stat_request(cold)),
        Ok(Response::Attr(attr))
    );
    fixture.read(attr, cold, 0, 3, &bytes[..3]);
    fixture.read(attr, cold, 3, 65533, &bytes[3..]);
    assert_eq!(fixture.calls.len(), 3);
    assert_eq!(
        fixture.call(Request::Close {
            ino: attr.ino,
            handle: cold
        }),
        Ok(Response::Done)
    );

    fixture.calls.clear();
    let (opened, warm) = fixture.open(READ);
    assert_eq!(opened, attr);
    assert!(warm > cold);
    assert_eq!(
        fixture.call(fixture.stat_request(warm)),
        Ok(Response::Attr(attr))
    );
    fixture.read(attr, warm, 0, 3, &bytes[..3]);
    fixture.read(attr, warm, 3, 65533, &bytes[3..]);
    fixture.read(attr, warm, 65536, 65536, b"");
    assert!(
        matches!(fixture.calls.as_slice(), [Request::Browse(BrowseWindow::Short, open)] if matches!(open.as_ref(), Request::Open { .. }))
    );

    fixture.write(b"new");
    let (edited, reopened) = fixture.open(READ);
    assert!(reopened > warm);
    assert_eq!(edited.size, attr.size);
    assert!(edited.generation > attr.generation);
    assert_eq!(
        fixture.call(fixture.stat_request(reopened)),
        Ok(Response::Attr(edited))
    );
    fixture.read(edited, reopened, 0, 3, b"new");
    assert_eq!(fixture.calls.len(), 3);
    assert!(
        matches!(fixture.calls.last(), Some(Request::Read { handle, .. }) if *handle == reopened)
    );
}

#[test]
fn spec_sweep_001_stale() {
    let mut fixture = Fixture::new(b"old");
    let (before, handle) = fixture.open(READ);
    assert!(matches!(
        fixture.call(Request::Stat),
        Ok(Response::Stat { .. })
    ));
    fixture.write(b"new!");
    fixture.renew();
    fixture.calls.clear();
    let stat = fixture.stat_request(handle);
    let after = Attr {
        size: 4,
        generation: before.generation + 1,
        ..before
    };
    assert_eq!(fixture.call(stat.clone()), Ok(Response::Attr(after)));
    fixture.read(after, handle, 3, 1, b"!");
    assert_eq!(fixture.calls, [stat, fixture.read_request(handle, 3, 1)]);
}

#[test]
fn spec_sweep_001_expiry() {
    let mut fixture = Fixture::new(b"file");
    let (attr, handle) = fixture.open(READ);
    fixture.clock.advance(CLIENT_WINDOW);
    let request = fixture.read_request(handle, 4, 1);
    assert_eq!(
        fixture.call(request.clone()),
        Ok(data(attr.generation, attr.size, vec![]))
    );
    assert_eq!(fixture.calls.last(), Some(&request));
    assert!(!fixture.cache.has_grant());

    fixture.renew();
    let stat = fixture.stat_request(handle);
    assert_eq!(fixture.call(stat.clone()), Ok(Response::Attr(attr)));
    assert_eq!(fixture.calls.last(), Some(&stat));
}

#[test]
fn spec_sweep_001_recall() {
    let mut fixture = Fixture::new(b"old");
    let (attr, handle) = fixture.open(READ);
    let (waiting, entered) = sync_channel(1);
    let (finish, released) = sync_channel(0);
    *fixture.clock.wait.lock().unwrap() = Some(Box::new(move || {
        waiting.send(()).unwrap();
        released.recv_timeout(Duration::from_secs(5)).unwrap();
    }));
    let request = fixture.write_request(b"new!");
    thread::scope(|scope| {
        let writer = &fixture.writer;
        let updated = scope.spawn(|| checked(writer, &request));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(fixture.reader.recall_pending());
        let reader = &fixture.reader;
        assert_eq!(
            fixture
                .cache
                .call(&Request::YieldRead, |wire| checked(reader, wire)),
            Ok(Response::Done)
        );
        assert!(!fixture.cache.has_grant());
        finish.send(()).unwrap();
        assert_eq!(updated.join().unwrap(), Ok(Response::Written(4)));
    });
    fixture.read(
        Attr {
            size: 4,
            generation: attr.generation + 1,
            ..attr
        },
        handle,
        3,
        1,
        b"!",
    );
    assert_eq!(
        fixture.calls.last(),
        Some(&fixture.read_request(handle, 3, 1))
    );
}

#[test]
fn spec_sweep_001_isolation() {
    let mut fixture = Fixture::new(b"file");
    let (attr, writable) = fixture.open(WRITE);
    let (_, first) = fixture.open(READ);
    let (_, second) = fixture.open(READ);
    let close = Request::Close {
        ino: attr.ino,
        handle: first,
    };
    assert_eq!(fixture.call(close), Ok(Response::Done));
    assert!(fixture.cache.has_grant());
    let before = fixture.calls.len();
    assert_eq!(
        fixture.call(fixture.stat_request(second)),
        Ok(Response::Attr(attr))
    );
    assert_eq!(fixture.calls.len(), before);
    let stale = fixture.stat_request(first);
    assert_eq!(fixture.call(stale.clone()), Err(Fault::BadHandle));
    assert_eq!(fixture.calls.last(), Some(&stale));
    fixture.renew();
    let writable = fixture.stat_request(writable);
    assert_eq!(fixture.call(writable.clone()), Ok(Response::Attr(attr)));
    assert_eq!(fixture.calls.last(), Some(&writable));

    let (_, fresh) = fixture.open(READ);
    assert_eq!(
        fixture
            .cache
            .call(&Request::YieldRead, |_| Err(Fault::Disconnected)),
        Err(Fault::Disconnected)
    );
    fixture.renew();
    let stat = fixture.stat_request(fresh);
    assert_eq!(fixture.call(stat.clone()), Ok(Response::Attr(attr)));
    assert_eq!(fixture.calls.last(), Some(&stat));
}

#[test]
fn delayed_or_denied_open_cannot_use_a_later_grant() {
    for delegated in [false, true] {
        let clock = Arc::new(TestClock::default());
        let mut cache = ReadCache::new(Some(clock.clone()));
        let file = Attr {
            ino: ROOT + 1,
            kind: Kind::File,
            size: 0,
            executable: false,
            linked: true,
            generation: 1,
        };
        let open = Request::Open {
            ino: file.ino,
            access: READ,
        };
        let reply = Response::Opened {
            attr: file,
            handle: 1,
        };
        assert_eq!(
            cache.call(&open, |wire| {
                if delegated {
                    clock.advance(CLIENT_WINDOW);
                }
                let response = Response::Browsed {
                    window: BrowseWindow::Short,
                    epoch: 1,
                    delegated,
                    reply: Box::new(reply.clone()),
                };
                assert!(wire.accepts(&response));
                Ok(response)
            }),
            Ok(reply)
        );
        assert!(!cache.has_grant());
        let root = Request::Attr {
            ino: ROOT,
            handle: None,
        };
        let directory = Response::Attr(Attr {
            ino: ROOT,
            kind: Kind::Directory,
            executable: true,
            ..file
        });
        assert_eq!(
            cache.call(&root, |wire| {
                let response = Response::Browsed {
                    window: if delegated {
                        BrowseWindow::Long
                    } else {
                        BrowseWindow::Short
                    },
                    epoch: 1,
                    delegated: true,
                    reply: Box::new(directory.clone()),
                };
                assert!(wire.accepts(&response));
                Ok(response)
            }),
            Ok(directory)
        );
        let stat = Request::Attr {
            ino: file.ino,
            handle: Some(1),
        };
        let mut called = false;
        assert_eq!(
            cache.call(&stat, |wire| {
                assert_eq!(wire, &stat);
                called = true;
                Ok(Response::Attr(file))
            }),
            Ok(Response::Attr(file))
        );
        assert!(called);
    }
}
