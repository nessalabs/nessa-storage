use std::{
    io::ErrorKind,
    os::unix::net::UnixStream,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use nessa_storage_project::{
    Workspace,
    coordinated::{
        Attr, BrowseWindow, Client, Coordinator, Fault, Kind, LeaseClock, ROOT, Request, Response,
        Session,
    },
};

use super::super::{RECALL, Remote, codec, frame, handshake, server::serve_peer};
use super::{
    EmptyStorage, FakeClock, NO_HEARTBEAT, Peer, TEST_TIMEOUT, assert_closed, assert_seeded,
    expect_read, read_data, read_match, read_request, seed_grant, send_read, send_result,
    test_deadline,
};

struct RecallPeer {
    pending: AtomicBool,
    generation: AtomicU64,
    surrendered: mpsc::Sender<()>,
}

impl Client for RecallPeer {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        match request {
            Request::Read {
                known: None,
                delegate: false,
                ..
            } => Ok(read_data(1, 7, b"abc")),
            Request::Read {
                known: Some(1),
                delegate: true,
                ..
            } => {
                if self.pending.load(Ordering::Acquire) {
                    panic!("read overtook surrender");
                }
                match self.generation.load(Ordering::Acquire) {
                    1 => Ok(read_match(1, 7, true)),
                    2 => Ok(read_data(2, 7, b"def")),
                    generation => panic!("unexpected generation: {generation}"),
                }
            }
            Request::YieldRead => {
                assert!(self.pending.swap(false, Ordering::AcqRel));
                self.generation.store(2, Ordering::Release);
                self.surrendered.send(()).unwrap();
                Ok(Response::Done)
            }
            _ => panic!("unexpected request: {request:?}"),
        }
    }

    fn recall_pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }
}

#[test]
fn spec_recall_002_idle() {
    let (client, server) = UnixStream::pair().unwrap();
    let (surrendered, received) = mpsc::channel();
    let peer = RecallPeer {
        pending: AtomicBool::new(false),
        generation: AtomicU64::new(1),
        surrendered,
    };
    let read = read_request(4, 8);
    thread::scope(|scope| {
        let server =
            scope.spawn(|| serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT));
        handshake(&client, test_deadline()).unwrap();
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(Arc::new(FakeClock::default())),
        )
        .unwrap();
        assert_seeded(&remote, &read);
        peer.pending.store(true, Ordering::Release);
        received.recv_timeout(TEST_TIMEOUT).unwrap();
        assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
        drop(remote);
        assert_eq!(
            server.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
}

#[test]
fn spec_recall_002_crossed() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote = Remote::from_stream(
        client,
        NO_HEARTBEAT,
        TEST_TIMEOUT,
        TEST_TIMEOUT,
        Some(Arc::new(FakeClock::default())),
    )
    .unwrap();
    let read = read_request(4, 8);
    let stat = Response::Stat {
        entries: 1,
        capacity: 2,
    };
    thread::scope(|scope| {
        scope.spawn(|| {
            seed_grant(&server, &read);
            expect_request(&server, 3, &Request::Stat);
            send_recall(&server);
            send_result(&server, 3, Ok(stat.clone()));
            expect_read(&server, 4, &read, Some(1), true);
            send_read(&server, 4, read_data(2, 7, b"def"));
        });
        assert_seeded(&remote, &read);
        assert_eq!(remote.call(&Request::Stat), Ok(stat.clone()));
        assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
    });

    crossed_heartbeat(TEST_TIMEOUT, Duration::ZERO);
}

#[test]
fn surrender_uses_the_request_timeout_after_a_crossed_heartbeat() {
    let heartbeat_timeout = Duration::from_millis(100);
    crossed_heartbeat(heartbeat_timeout, 2 * heartbeat_timeout);
}

fn crossed_heartbeat(heartbeat_timeout: Duration, surrender_delay: Duration) {
    let read = read_request(4, 8);
    let (client, server) = UnixStream::pair().unwrap();
    let remote = Remote::from_stream(
        client,
        Duration::from_millis(20),
        heartbeat_timeout,
        TEST_TIMEOUT,
        Some(Arc::new(FakeClock::default())),
    )
    .unwrap();
    let (surrendered, received) = mpsc::channel();
    thread::scope(|scope| {
        scope.spawn(|| {
            seed_grant(&server, &read);
            assert!(
                frame::read_frame(&server, test_deadline())
                    .unwrap()
                    .is_empty()
            );
            send_recall(&server);
            frame::write_frame(&server, &[], test_deadline()).unwrap();
            expect_request(&server, 3, &Request::YieldRead);
            thread::sleep(surrender_delay);
            send_result(&server, 3, Ok(Response::Done));
            surrendered.send(()).unwrap();
            expect_read(&server, 4, &read, Some(1), true);
            send_read(&server, 4, read_data(2, 7, b"def"));
        });
        assert_seeded(&remote, &read);
        received.recv_timeout(TEST_TIMEOUT).unwrap();
        assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
    });
}

#[test]
fn spec_recall_002_malformed() {
    for invalid_ack in [false, true] {
        let (client, server) = UnixStream::pair().unwrap();
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(Arc::new(FakeClock::default())),
        )
        .unwrap();
        let read = read_request(4, 8);
        thread::scope(|scope| {
            let peer = scope.spawn(|| {
                seed_grant(&server, &read);
                if invalid_ack {
                    send_recall(&server);
                    expect_request(&server, 3, &Request::YieldRead);
                    send_result(&server, 4, Ok(Response::Done));
                } else {
                    frame::write_frame(&server, b"recall\0", test_deadline()).unwrap();
                }
                assert_closed(&server);
            });
            assert_seeded(&remote, &read);
            peer.join().unwrap();
            assert_eq!(remote.call(&read), Err(Fault::Disconnected));
            assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
        });
    }

    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let peer = Peer(|request: &Request| {
                panic!("malformed request reached application: {request:?}")
            });
            serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT)
                .unwrap_err()
                .kind()
        });
        handshake(&client, test_deadline()).unwrap();
        send_recall(&client);
        assert_eq!(worker.join().unwrap(), ErrorKind::InvalidData);
    });
}

fn expect_request(stream: &UnixStream, sequence: u64, request: &Request) {
    let deadline = test_deadline();
    loop {
        let body = frame::read_frame(stream, deadline).unwrap();
        if !body.is_empty() {
            assert_eq!(
                codec::decode_request(&body).unwrap(),
                (sequence, request.clone())
            );
            return;
        }
        frame::write_frame(stream, &[], deadline).unwrap();
    }
}

fn send_recall(stream: &UnixStream) {
    frame::write_frame(stream, RECALL, test_deadline()).unwrap();
}

#[test]
fn spec_browse_003_recall() {
    struct BrowsePeer {
        pending: AtomicBool,
        generation: AtomicU64,
        observations: AtomicU64,
        surrendered: mpsc::Sender<()>,
    }

    impl Client for BrowsePeer {
        fn call(&self, request: &Request) -> Result<Response, Fault> {
            match request {
                Request::Browse(window, inner)
                    if **inner
                        == (Request::Attr {
                            ino: ROOT,
                            handle: None,
                        }) =>
                {
                    assert!(!self.pending.load(Ordering::Acquire));
                    self.observations.fetch_add(1, Ordering::AcqRel);
                    let generation = self.generation.load(Ordering::Acquire);
                    Ok(Response::Browsed {
                        window: *window,
                        epoch: generation,
                        delegated: true,
                        reply: Box::new(root_attr(generation)),
                    })
                }
                Request::YieldRead => {
                    assert!(self.pending.swap(false, Ordering::AcqRel));
                    self.generation.store(2, Ordering::Release);
                    self.surrendered.send(()).unwrap();
                    Ok(Response::Done)
                }
                _ => panic!("unexpected request: {request:?}"),
            }
        }

        fn recall_pending(&self) -> bool {
            self.pending.load(Ordering::Acquire)
        }
    }

    let (client, server) = UnixStream::pair().unwrap();
    let (surrendered, received) = mpsc::channel();
    let peer = BrowsePeer {
        pending: AtomicBool::new(false),
        generation: AtomicU64::new(1),
        observations: AtomicU64::new(0),
        surrendered,
    };
    let attr = Request::Attr {
        ino: ROOT,
        handle: None,
    };
    thread::scope(|scope| {
        let worker =
            scope.spawn(|| serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT));
        handshake(&client, test_deadline()).unwrap();
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(Arc::new(FakeClock::default())),
        )
        .unwrap();
        assert_eq!(remote.call(&attr), Ok(root_attr(1)));
        assert_eq!(remote.call(&attr), Ok(root_attr(1)));
        assert_eq!(peer.observations.load(Ordering::Acquire), 1);
        peer.pending.store(true, Ordering::Release);
        received.recv_timeout(TEST_TIMEOUT).unwrap();
        assert_eq!(remote.call(&attr), Ok(root_attr(2)));
        assert_eq!(peer.observations.load(Ordering::Acquire), 2);
        drop(remote);
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
}

fn root_attr(generation: u64) -> Response {
    Response::Attr(Attr {
        ino: ROOT,
        kind: Kind::Directory,
        size: 0,
        executable: true,
        linked: true,
        generation,
    })
}

struct WriterClock {
    clock: FakeClock,
    waiting: mpsc::Sender<Duration>,
    returned: Mutex<mpsc::Receiver<()>>,
}

impl LeaseClock for WriterClock {
    fn now(&self) -> Result<Duration, Fault> {
        self.clock.now()
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        self.clock.wait(delay)
    }

    fn wait_for_return(&self, delay: Duration) -> Result<(), Fault> {
        self.waiting.send(delay).map_err(|_| Fault::Io)?;
        self.returned
            .lock()
            .unwrap()
            .recv_timeout(TEST_TIMEOUT)
            .map_err(|_| Fault::Io)?;
        self.clock.wait(Duration::from_nanos(1))
    }
}

struct DelayedReader<'a> {
    session: Session,
    clock: &'a FakeClock,
    late: bool,
    returned: mpsc::Sender<()>,
}

impl Client for DelayedReader<'_> {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let response = self.session.call(request)?;
        match request {
            Request::Browse(window, _) => {
                assert_eq!(response.protection(), Some(window.server_window()));
                if *window == BrowseWindow::Short || self.late {
                    self.clock.wait(window.client_window())?;
                }
            }
            Request::YieldRead => self.returned.send(()).unwrap(),
            _ => panic!("unexpected reader request: {request:?}"),
        }
        Ok(response)
    }

    fn recall_pending(&self) -> bool {
        self.session.recall_pending()
    }
}

#[test]
fn spec_distance_001_recall() {
    for late in [false, true] {
        let (client, server) = UnixStream::pair().unwrap();
        let (waiting, barrier) = mpsc::channel();
        let (returned, surrender) = mpsc::channel();
        let workspace = Workspace::open(
            Arc::new(EmptyStorage),
            Arc::new(EmptyStorage),
            "test".into(),
        )
        .unwrap();
        let coordinator = Arc::new(
            Coordinator::new(
                workspace,
                Arc::new(WriterClock {
                    clock: FakeClock::default(),
                    waiting,
                    returned: Mutex::new(surrender),
                }),
            )
            .unwrap(),
        );
        let writer = coordinator.connect().unwrap();
        let clock = Arc::new(FakeClock::default());
        let reader = DelayedReader {
            session: coordinator.connect().unwrap(),
            clock: &clock,
            late,
            returned,
        };
        let attr = Request::Attr {
            ino: ROOT,
            handle: None,
        };
        thread::scope(|scope| {
            let worker =
                scope.spawn(|| serve_peer(&server, &reader, &AtomicBool::new(false), TEST_TIMEOUT));
            handshake(&client, test_deadline()).unwrap();
            let remote = Remote::from_stream(
                client,
                NO_HEARTBEAT,
                TEST_TIMEOUT,
                TEST_TIMEOUT,
                Some(clock.clone()),
            )
            .unwrap();
            assert!(matches!(remote.call(&attr), Ok(Response::Attr(_))));
            assert!(!remote.connection.lock().unwrap().cache.has_grant());
            assert!(matches!(remote.call(&attr), Ok(Response::Attr(_))));
            assert_eq!(remote.connection.lock().unwrap().cache.has_grant(), !late);
            clock.wait(BrowseWindow::Long.client_window()).unwrap();
            assert_eq!(
                remote.call(&Request::Forget {
                    ino: ROOT,
                    count: 0
                }),
                Ok(Response::Done)
            );
            assert!(!remote.connection.lock().unwrap().cache.has_grant());

            thread::sleep(BrowseWindow::Short.server_window());
            let mutation = scope.spawn(|| {
                writer.call(&Request::Mkdir {
                    parent: ROOT,
                    name: "writer".into(),
                })
            });
            assert_eq!(
                barrier.recv_timeout(TEST_TIMEOUT).unwrap(),
                BrowseWindow::Long.server_window()
            );
            assert!(matches!(mutation.join().unwrap(), Ok(Response::Attr(_))));
            drop(remote);
            assert_eq!(
                worker.join().unwrap().unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        });
    }
}

#[test]
fn recall_crossing_an_ordinary_reply_surrenders_the_long_grant() {
    let (client, server) = UnixStream::pair().unwrap();
    let clock = Arc::new(FakeClock::default());
    let remote = Remote::from_stream(
        client,
        NO_HEARTBEAT,
        TEST_TIMEOUT,
        TEST_TIMEOUT,
        Some(clock.clone()),
    )
    .unwrap();
    let attr = Request::Attr {
        ino: ROOT,
        handle: None,
    };
    let stat = Response::Stat {
        entries: 1,
        capacity: 2,
    };
    thread::scope(|scope| {
        scope.spawn(|| {
            for (sequence, window) in [(1, BrowseWindow::Short), (2, BrowseWindow::Long)] {
                expect_request(
                    &server,
                    sequence,
                    &Request::Browse(window, Box::new(attr.clone())),
                );
                clock.wait(BrowseWindow::Short.client_window()).unwrap();
                send_result(
                    &server,
                    sequence,
                    Ok(Response::Browsed {
                        window,
                        epoch: 1,
                        delegated: true,
                        reply: Box::new(root_attr(1)),
                    }),
                );
            }
            expect_request(&server, 3, &Request::Stat);
            send_recall(&server);
            send_result(&server, 3, Ok(stat.clone()));
            expect_request(
                &server,
                4,
                &Request::Browse(BrowseWindow::Long, Box::new(attr.clone())),
            );
            send_result(
                &server,
                4,
                Ok(Response::Browsed {
                    window: BrowseWindow::Long,
                    epoch: 2,
                    delegated: true,
                    reply: Box::new(root_attr(2)),
                }),
            );
        });
        assert_eq!(remote.call(&attr), Ok(root_attr(1)));
        assert_eq!(remote.call(&attr), Ok(root_attr(1)));
        assert_eq!(remote.call(&attr), Ok(root_attr(1)));
        assert_eq!(remote.call(&Request::Stat), Ok(stat.clone()));
        assert_eq!(remote.call(&attr), Ok(root_attr(2)));
    });
}
