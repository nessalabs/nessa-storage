use std::{
    fs::{self, DirBuilder},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use nessa_storage_project::{
    Journal, Pending, Publish, Snapshot, Span, Store, Workspace,
    coordinated::{
        Access, Attr, BrowseWindow, CLIENT_WINDOW, Coordinator, Kind, Lock, MAX_IO, ROOT,
        SERVER_WINDOW,
    },
};

use super::{codec::MAX_FRAME, server::serve_peer, *};

mod handles;
mod recall;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const NO_HEARTBEAT: Duration = Duration::from_secs(300);

pub(super) struct Fixture(pub(super) PathBuf);

impl Fixture {
    pub(super) fn private() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let path = std::env::temp_dir().join(format!(
                "nessa-link-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
                Err(error) => panic!("could not create socket fixture: {error}"),
            }
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

struct Peer<F>(F);

impl<F: Fn(&Request) -> Result<Response, Fault> + Send + Sync> Client for Peer<F> {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        (self.0)(request)
    }
}

fn test_deadline() -> Instant {
    Instant::now() + TEST_TIMEOUT
}

fn write_request(data: Vec<u8>) -> Request {
    Request::Write {
        ino: 2,
        handle: 3,
        offset: 4,
        data,
        append: true,
        sync: true,
    }
}

#[test]
fn spec_coord_005_roundtrip() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    bound.listener.set_nonblocking(false).unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        BoundSocket::bind(&path).err().unwrap().kind(),
        ErrorKind::AddrInUse
    );
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let (stream, _) = bound.listener.accept().unwrap();
            socket::check_peer(&stream).unwrap();
            let data = Mutex::new(None);
            let peer = Peer(|request: &Request| match request {
                Request::Write {
                    ino: 2,
                    handle: 3,
                    offset: 4,
                    data: bytes,
                    append: true,
                    sync: true,
                } => {
                    let length = u32::try_from(bytes.len()).unwrap();
                    *data.lock().unwrap() = Some(bytes.clone());
                    Ok(Response::Written(length))
                }
                Request::Read {
                    ino: 2,
                    handle: 3,
                    offset: 4,
                    size,
                    known: None,
                    delegate: false,
                } => {
                    let bytes: Vec<u8> = data.lock().unwrap().take().unwrap();
                    assert_eq!(*size as usize, bytes.len());
                    Ok(read_data(1, 4 + MAX_IO as u64, bytes))
                }
                Request::Stat => Err(Fault::Denied),
                _ => panic!("unexpected request: {request:?}"),
            });
            let error =
                serve_peer(&stream, &peer, &AtomicBool::new(false), TEST_TIMEOUT).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
        });
        let remote = Remote::connect(&path, None).unwrap();
        assert_eq!(remote.call(&Request::Stat), Err(Fault::Denied));
        let data = (0..=255).cycle().take(MAX_IO).collect::<Vec<_>>();
        assert_eq!(
            remote.call(&write_request(data.clone())),
            Ok(Response::Written(MAX_IO as u32))
        );
        assert_eq!(
            remote.call(&Request::Read {
                ino: 2,
                handle: 3,
                offset: 4,
                size: MAX_IO as u32,
                known: None,
                delegate: false,
            }),
            Ok(read_data(1, 4 + MAX_IO as u64, data))
        );
        drop(remote);
        server.join().unwrap();
    });
    drop(bound);
    assert!(!path.exists());
}

#[test]
fn spec_coord_005_malformed() {
    let replies = [
        ((MAX_FRAME + 1) as u32).to_be_bytes().to_vec(),
        packet(
            &codec::encode_response(
                2,
                &Ok(Response::Stat {
                    entries: 1,
                    capacity: 2,
                }),
            )
            .unwrap(),
        ),
        packet(&codec::encode_response(1, &Ok(Response::Done)).unwrap()),
        packet(&[0; 14]),
    ];
    for reply in replies {
        let (client, mut server) = UnixStream::pair().unwrap();
        let remote =
            Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
        thread::scope(|scope| {
            let server = scope.spawn(move || {
                receive_stat(&server);
                server.write_all(&reply).unwrap();
                assert_closed(&server);
            });
            assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
            assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
            server.join().unwrap();
        });
    }

    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let peer = Peer(|_: &Request| panic!("invalid sequence reached application"));
            serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT)
                .unwrap_err()
                .kind()
        });
        handshake(&client, test_deadline()).unwrap();
        frame::write_frame(
            &client,
            &codec::encode_request(2, &Request::Stat).unwrap(),
            test_deadline(),
        )
        .unwrap();
        assert_eq!(worker.join().unwrap(), ErrorKind::InvalidData);
    });

    let (client, mut server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            for byte in [0, 0, 0, 1, 0] {
                if server.write_all(&[byte]).is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(40));
            }
        });
        assert_eq!(
            frame::read_frame(&client, Instant::now() + Duration::from_millis(100))
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut,
        );
        drop(client);
    });
}

#[test]
fn spec_coord_005_lost() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    bound.listener.set_nonblocking(false).unwrap();
    let data = b"accepted once".to_vec();
    let journal = Mutex::new(Vec::new());
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (server, _) = bound.listener.accept().unwrap();
            reply_to_handshake(&server);
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            let (sequence, request) = codec::decode_request(&body).unwrap();
            assert_eq!(sequence, 1);
            assert_eq!(request, write_request(data.clone()));
            let Request::Write { data, .. } = request else {
                unreachable!()
            };
            journal.lock().unwrap().push(data);
            server.shutdown(Shutdown::Write).unwrap();
            assert_closed(&server);
        });
        let remote = Remote::connect(&path, None).unwrap();
        assert_eq!(
            remote.call(&write_request(data.clone())),
            Err(Fault::Disconnected)
        );
        assert_eq!(
            remote.call(&write_request(data.clone())),
            Err(Fault::Disconnected)
        );
        worker.join().unwrap();
    });
    bound.listener.set_nonblocking(true).unwrap();
    assert_eq!(
        bound.listener.accept().unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert_eq!(*journal.lock().unwrap(), vec![data]);
}

#[test]
fn malformed_stat_releases_a_remote_lock_before_mount_teardown() {
    const ACCESS: Access = Access {
        read: true,
        write: true,
        truncate: false,
    };
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    bound.listener.set_nonblocking(false).unwrap();
    let workspace = Workspace::open(
        Arc::new(EmptyStorage),
        Arc::new(EmptyStorage),
        "test".into(),
    )
    .unwrap();
    let coordinator =
        Arc::new(Coordinator::new(workspace, Arc::new(FakeClock::default())).unwrap());
    let contender = coordinator.connect().unwrap();

    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (stream, _) = bound.listener.accept().unwrap();
            let session = coordinator.connect().unwrap();
            reply_to_handshake(&stream);
            loop {
                let body = frame::read_frame(&stream, test_deadline()).unwrap();
                if body.is_empty() {
                    frame::write_frame(&stream, &[], test_deadline()).unwrap();
                    continue;
                }
                let (sequence, request) = codec::decode_request(&body).unwrap();
                if request == Request::Stat {
                    let mut reply = codec::encode_response(
                        sequence,
                        &Ok(Response::Stat {
                            entries: 1,
                            capacity: 2,
                        }),
                    )
                    .unwrap();
                    reply.truncate(reply.len() - 8);
                    reply.extend_from_slice(&0_u64.to_be_bytes());
                    frame::write_frame(&stream, &reply, test_deadline()).unwrap();
                    assert_closed(&stream);
                    break;
                }
                let reply = codec::encode_response(sequence, &session.call(&request)).unwrap();
                frame::write_frame(&stream, &reply, test_deadline()).unwrap();
            }
        });
        let remote = Remote::connect(&path, None).unwrap();
        let Ok(Response::Opened { attr, handle }) = remote.call(&Request::Create {
            parent: ROOT,
            name: "locked".into(),
            executable: false,
            exclusive: true,
            access: ACCESS,
        }) else {
            panic!("create did not return a handle");
        };
        assert_eq!(
            remote.call(&Request::Lock {
                ino: attr.ino,
                handle,
                lock: Lock::Exclusive,
            }),
            Ok(Response::Done),
        );
        assert!(matches!(
            contender.call(&Request::Lookup { parent: ROOT, name: "locked".into() }),
            Ok(Response::Attr(found)) if found.ino == attr.ino
        ));
        let Ok(Response::Opened { handle, .. }) = contender.call(&Request::Open {
            ino: attr.ino,
            access: ACCESS,
        }) else {
            panic!("contender did not open the locked file");
        };
        let lock = Request::Lock {
            ino: attr.ino,
            handle,
            lock: Lock::Exclusive,
        };
        assert_eq!(contender.call(&lock), Err(Fault::Busy));

        assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
        worker.join().unwrap();
        assert_eq!(contender.call(&lock), Ok(Response::Done));
        assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));
    });
}

pub(super) struct EmptyStorage;

impl Store for EmptyStorage {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(Snapshot::empty())
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        Ok(None)
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish")
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected payload read")
    }
}

impl Journal for EmptyStorage {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        panic!("unexpected journal clear")
    }
}

#[test]
fn idle_heartbeats_retain_a_session_and_fence_a_partition() {
    let (client, server) = UnixStream::pair().unwrap();
    let interval = Duration::from_millis(20);
    let idle = Duration::from_millis(500);
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let peer = Peer(|request: &Request| {
                assert_eq!(request, &Request::Stat);
                Ok(Response::Stat {
                    entries: 1,
                    capacity: 2,
                })
            });
            assert_eq!(
                serve_peer(&server, &peer, &AtomicBool::new(false), idle)
                    .unwrap_err()
                    .kind(),
                ErrorKind::UnexpectedEof,
            );
        });
        handshake(&client, test_deadline()).unwrap();
        let remote =
            Remote::from_stream(client, interval, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
        thread::sleep(2 * idle);
        assert_eq!(
            remote.call(&Request::Stat),
            Ok(Response::Stat {
                entries: 1,
                capacity: 2
            })
        );
        drop(remote);
        worker.join().unwrap();
    });

    let (client, server) = UnixStream::pair().unwrap();
    let remote = Remote::from_stream(
        client,
        interval,
        Duration::from_millis(100),
        TEST_TIMEOUT,
        None,
    )
    .unwrap();
    assert!(
        frame::read_frame(&server, test_deadline())
            .unwrap()
            .is_empty()
    );
    assert_closed(&server);
    assert_eq!(remote.call(&Request::Stat), Err(Fault::Disconnected));

    let (_client, server) = UnixStream::pair().unwrap();
    let peer = Peer(|_: &Request| panic!("silent connection reached application"));
    assert_eq!(
        serve_peer(
            &server,
            &peer,
            &AtomicBool::new(false),
            Duration::from_millis(100)
        )
        .unwrap_err()
        .kind(),
        ErrorKind::TimedOut,
    );
}

#[test]
fn socket_reservation_cleans_up_when_activation_fails() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let result = (|| {
        let _reservation = BoundSocket::bind(&path)?;
        assert_eq!(
            BoundSocket::bind(&path).err().unwrap().kind(),
            ErrorKind::AddrInUse,
        );
        Err::<(), _>(io::Error::from(ErrorKind::PermissionDenied))
    })();
    assert_eq!(result.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert!(!path.exists());
    let _reservation = BoundSocket::bind(&path).unwrap();
}

#[test]
fn socket_refuses_a_public_parent_and_preserves_existing_paths() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o750)).unwrap();
    assert_eq!(
        BoundSocket::bind(&path).err().unwrap().kind(),
        ErrorKind::PermissionDenied
    );
    fs::set_permissions(&fixture.0, fs::Permissions::from_mode(0o700)).unwrap();
    let target = fixture.0.join("other");
    fs::write(&target, b"keep").unwrap();
    symlink(&target, &path).unwrap();
    assert_eq!(
        BoundSocket::bind(&path).err().unwrap().kind(),
        ErrorKind::AddrInUse
    );
    assert_eq!(
        socket::connect(&path, test_deadline()).unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert_eq!(fs::read(&target).unwrap(), b"keep");
    assert_eq!(fs::read_link(&path).unwrap(), target);
}

fn packet(body: &[u8]) -> Vec<u8> {
    let length = u32::try_from(body.len()).unwrap();
    [length.to_be_bytes().as_slice(), body].concat()
}

fn reply_to_handshake(stream: &UnixStream) {
    assert_eq!(
        frame::read_frame(stream, test_deadline()).unwrap(),
        PROTOCOL_VERSION
    );
    frame::write_frame(stream, PROTOCOL_VERSION, test_deadline()).unwrap();
}

fn receive_stat(stream: &UnixStream) {
    let body = frame::read_frame(stream, test_deadline()).unwrap();
    assert_eq!(codec::decode_request(&body).unwrap(), (1, Request::Stat));
}

fn assert_closed(mut stream: &UnixStream) {
    stream.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    assert_eq!(stream.read(&mut [0]).unwrap(), 0);
}

pub(super) struct FakeClock(Mutex<Option<Duration>>);

impl Default for FakeClock {
    fn default() -> Self {
        Self(Mutex::new(Some(Duration::ZERO)))
    }
}

impl FakeClock {
    fn set(&self, time: Option<Duration>) {
        *self.0.lock().unwrap() = time;
    }
}

impl LeaseClock for FakeClock {
    fn now(&self) -> Result<Duration, Fault> {
        self.0.lock().unwrap().ok_or(Fault::Io)
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        let mut time = self.0.lock().unwrap();
        *time = Some(time.unwrap_or_default() + delay);
        Ok(())
    }
}

fn read_request(offset: u64, size: u32) -> Request {
    Request::Read {
        ino: 2,
        handle: 3,
        offset,
        size,
        known: None,
        delegate: false,
    }
}

fn read_data(generation: u64, file_size: u64, bytes: impl Into<Vec<u8>>) -> Response {
    Response::Data {
        generation,
        file_size,
        bytes: Some(bytes.into()),
        delegated: false,
    }
}

fn read_match(generation: u64, file_size: u64, delegated: bool) -> Response {
    Response::Data {
        generation,
        file_size,
        bytes: None,
        delegated,
    }
}

fn expect_read(
    stream: &UnixStream,
    sequence: u64,
    expected: &Request,
    generation: Option<u64>,
    delegation: bool,
) {
    let body = loop {
        let body = frame::read_frame(stream, test_deadline()).unwrap();
        if !body.is_empty() {
            break body;
        }
        frame::write_frame(stream, &[], test_deadline()).unwrap();
    };
    let mut wire_request = expected.clone();
    let Request::Read {
        known, delegate, ..
    } = &mut wire_request
    else {
        panic!("test expected a read");
    };
    *known = generation;
    *delegate = delegation;
    assert_eq!(
        codec::decode_request(&body).unwrap(),
        (sequence, wire_request)
    );
}

fn send_result(stream: &UnixStream, sequence: u64, response: Result<Response, Fault>) {
    let body = codec::encode_response(sequence, &response).unwrap();
    frame::write_frame(stream, &body, test_deadline()).unwrap();
}

fn send_read(stream: &UnixStream, sequence: u64, response: Response) {
    send_result(stream, sequence, Ok(response));
}

fn seed_grant(stream: &UnixStream, read: &Request) {
    expect_read(stream, 1, read, None, false);
    send_read(stream, 1, read_data(1, 7, b"abc"));
    expect_read(stream, 2, read, Some(1), true);
    send_read(stream, 2, read_match(1, 7, true));
}

fn assert_seeded(remote: &Remote, read: &Request) {
    assert_eq!(remote.call(read), Ok(read_data(1, 7, b"abc")));
    assert_eq!(remote.call(read), Ok(read_data(1, 7, b"abc")));
}

#[test]
fn failed_speculative_read_returns_io_and_next_call_uses_a_fresh_sequence() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote =
        Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
    let first = read_request(0, 2);
    let demand = read_request(2, 2);
    thread::scope(|scope| {
        scope.spawn(|| {
            expect_read(&server, 1, &first, None, false);
            send_read(&server, 1, read_data(1, 16, b"ab"));
            expect_read(&server, 2, &read_request(2, 4), None, false);
            send_result(&server, 2, Err(Fault::Io));
            expect_read(&server, 3, &demand, None, false);
            send_read(&server, 3, read_data(1, 16, b"cd"));
        });
        assert_eq!(remote.call(&first), Ok(read_data(1, 16, b"ab")));
        assert_eq!(remote.call(&demand), Err(Fault::Io));
        assert_eq!(remote.call(&demand), Ok(read_data(1, 16, b"cd")));
    });
}

#[test]
fn spec_lease_003_range() {
    let read = read_request(4, 8);
    let misses = [
        read_request(3, 2),
        read_request(10, 3),
        read_request(u64::MAX, 1),
        Request::Read {
            ino: 5,
            handle: 3,
            offset: 4,
            size: 8,
            known: None,
            delegate: false,
        },
        Request::Read {
            ino: 2,
            handle: 6,
            offset: 4,
            size: 8,
            known: None,
            delegate: false,
        },
    ];
    for miss in misses {
        let (client, server) = UnixStream::pair().unwrap();
        let clock = Arc::new(FakeClock::default());
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(clock),
        )
        .unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                seed_grant(&server, &read);
                expect_read(&server, 3, &miss, None, false);
                send_read(&server, 3, read_data(2, 0, b""));
            });
            assert_seeded(&remote, &read);
            assert_eq!(remote.call(&read_request(5, 4)), Ok(read_data(1, 7, b"bc")));
            assert_eq!(remote.call(&read_request(8, 4)), Ok(read_data(1, 7, b"")));
            assert_eq!(remote.call(&miss), Ok(read_data(2, 0, b"")));
        });
    }
}

#[test]
fn spec_lease_003_expiry() {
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
    let read = read_request(4, 8);
    thread::scope(|scope| {
        scope.spawn(|| {
            seed_grant(&server, &read);
            expect_read(&server, 3, &read, Some(1), true);
            send_read(&server, 3, read_data(2, 7, b"def"));
        });
        assert_seeded(&remote, &read);
        clock.set(Some(CLIENT_WINDOW - Duration::from_millis(1)));
        assert_eq!(remote.call(&read), Ok(read_data(1, 7, b"abc")));
        clock.set(Some(CLIENT_WINDOW));
        assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
    });
}

#[test]
fn spec_lease_003_delayed() {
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
    let read = read_request(4, 8);
    thread::scope(|scope| {
        scope.spawn(|| {
            expect_read(&server, 1, &read, None, false);
            send_read(&server, 1, read_data(1, 7, b"abc"));
            expect_read(&server, 2, &read, Some(1), true);
            clock.set(Some(CLIENT_WINDOW + Duration::from_millis(1)));
            send_read(&server, 2, read_match(1, 7, true));
            expect_read(&server, 3, &read, Some(1), true);
            send_read(&server, 3, read_data(2, 7, b"def"));
        });
        assert_seeded(&remote, &read);
        assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
    });
}

#[test]
fn spec_lease_003_clock() {
    let started = Duration::from_millis(5);
    for invalid in [None, Some(started - Duration::from_millis(1))] {
        let (client, server) = UnixStream::pair().unwrap();
        let clock = Arc::new(FakeClock::default());
        clock.set(Some(started));
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(clock.clone()),
        )
        .unwrap();
        let read = read_request(4, 8);
        thread::scope(|scope| {
            scope.spawn(|| {
                seed_grant(&server, &read);
                expect_read(&server, 3, &read, Some(1), false);
                send_read(&server, 3, read_data(2, 7, b"def"));
                expect_read(&server, 4, &read, Some(2), false);
                send_read(&server, 4, read_match(2, 7, false));
            });
            assert_seeded(&remote, &read);
            clock.set(invalid);
            assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
            clock.set(Some(started));
            assert_eq!(remote.call(&read), Ok(read_data(2, 7, b"def")));
        });
    }
}

#[test]
fn spec_lease_003_fence() {
    let (client, server) = UnixStream::pair().unwrap();
    let clock = Arc::new(FakeClock::default());
    let remote = Remote::from_stream(
        client,
        Duration::from_millis(20),
        Duration::from_millis(100),
        TEST_TIMEOUT,
        Some(clock),
    )
    .unwrap();
    let read = read_request(4, 8);
    thread::scope(|scope| {
        let peer = scope.spawn(|| {
            seed_grant(&server, &read);
            assert!(
                frame::read_frame(&server, test_deadline())
                    .unwrap()
                    .is_empty()
            );
            server.shutdown(Shutdown::Write).unwrap();
            assert_closed(&server);
        });
        assert_seeded(&remote, &read);
        peer.join().unwrap();
        assert_eq!(remote.call(&read), Err(Fault::Disconnected));
    });
}

#[test]
fn spec_lease_004_lost() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote =
        Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT, None).unwrap();
    let read = read_request(4, 8);
    thread::scope(|scope| {
        scope.spawn(|| {
            expect_read(&server, 1, &read, None, false);
            send_read(&server, 1, read_data(1, 7, b"abc"));
            expect_read(&server, 2, &read, Some(1), false);
            send_read(&server, 2, read_match(1, 7, false));
            expect_read(&server, 3, &read, Some(1), false);
            server.shutdown(Shutdown::Write).unwrap();
            assert_closed(&server);
        });
        assert_eq!(remote.call(&read), Ok(read_data(1, 7, b"abc")));
        assert_eq!(remote.call(&read), Ok(read_data(1, 7, b"abc")));
        assert_eq!(remote.call(&read), Err(Fault::Disconnected));
        assert_eq!(remote.call(&read), Err(Fault::Disconnected));
    });
}

#[test]
fn ordinary_requests_surrender_read_permission_and_close_discards_bytes() {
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
    let close = Request::Close { ino: 2, handle: 3 };
    let stat = Response::Stat {
        entries: 0,
        capacity: 1,
    };
    thread::scope(|scope| {
        scope.spawn(|| {
            seed_grant(&server, &read);
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            assert_eq!(codec::decode_request(&body).unwrap(), (3, Request::Stat));
            send_result(&server, 3, Ok(stat.clone()));
            expect_read(&server, 4, &read, Some(1), true);
            send_read(&server, 4, read_match(1, 7, true));
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            assert_eq!(
                codec::decode_request(&body).unwrap(),
                (
                    5,
                    Request::Browse(BrowseWindow::Short, Box::new(close.clone()))
                )
            );
            send_result(
                &server,
                5,
                Ok(Response::Browsed {
                    window: BrowseWindow::Short,
                    epoch: 1,
                    delegated: true,
                    reply: Box::new(Response::Done),
                }),
            );
            expect_read(&server, 6, &read, None, false);
            send_result(&server, 6, Err(Fault::BadHandle));
        });
        assert_seeded(&remote, &read);
        assert_eq!(remote.call(&Request::Stat), Ok(stat.clone()));
        assert_eq!(remote.call(&read), Ok(read_data(1, 7, b"abc")));
        assert_eq!(remote.call(&close), Ok(Response::Done));
        assert_eq!(remote.call(&read), Err(Fault::BadHandle));
    });
}

#[test]
fn mixed_protocols_refuse_attach_and_never_admit_requests() {
    for incompatible in [
        b"".as_slice(),
        b"nessa-storage-coordinator/5".as_slice(),
        b"nessa-storage-coordinator/6".as_slice(),
    ] {
        let fixture = Fixture::private();
        let path = fixture.0.join("rpc");
        let bound = BoundSocket::bind(&path).unwrap();
        bound.listener.set_nonblocking(false).unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                let (stream, _) = bound.listener.accept().unwrap();
                assert_eq!(
                    frame::read_frame(&stream, test_deadline()).unwrap(),
                    PROTOCOL_VERSION
                );
                frame::write_frame(&stream, incompatible, test_deadline()).unwrap();
                assert_closed(&stream);
            });
            assert!(matches!(
                Remote::connect(&path, None),
                Err(error) if error.kind() == ErrorKind::InvalidData
            ));
        });

        let (client, server) = UnixStream::pair().unwrap();
        frame::write_frame(&client, incompatible, test_deadline()).unwrap();
        let requests = [
            write_request(b"must not reach the application".to_vec()),
            Request::Lock {
                ino: 2,
                handle: 3,
                lock: Lock::Exclusive,
            },
        ];
        for (index, request) in requests.iter().enumerate() {
            let body = codec::encode_request(index as u64 + 1, request).unwrap();
            frame::write_frame(&client, &body, test_deadline()).unwrap();
        }
        let peer = Peer(|request: &Request| {
            panic!("unnegotiated request reached application: {request:?}")
        });
        assert_eq!(
            serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData,
        );
        drop(server);
        assert!(matches!(
            frame::read_frame(&client, test_deadline())
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
        ));
    }
}

#[test]
fn inconsistent_conditional_file_size_fences_connection() {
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
        scope.spawn(|| {
            expect_read(&server, 1, &read, None, false);
            send_read(&server, 1, read_data(1, 7, b"abc"));
            expect_read(&server, 2, &read, Some(1), true);
            send_read(&server, 2, read_match(1, 8, true));
            assert_closed(&server);
        });
        assert_eq!(remote.call(&read), Ok(read_data(1, 7, b"abc")));
        assert_eq!(remote.call(&read), Err(Fault::Disconnected));
        assert_eq!(remote.call(&read), Err(Fault::Disconnected));
    });
}

#[test]
fn unexpected_browse_replies_fence_the_connection() {
    let attr = Request::Attr {
        ino: ROOT,
        handle: None,
    };
    let responses = [
        Response::Browsed {
            window: BrowseWindow::Short,
            epoch: 1,
            delegated: true,
            reply: Box::new(Response::MissingChild),
        },
        Response::Browsed {
            window: BrowseWindow::Short,
            epoch: 1,
            delegated: true,
            reply: Box::new(Response::Done),
        },
        Response::Browsed {
            window: BrowseWindow::Long,
            epoch: 1,
            delegated: true,
            reply: Box::new(Response::Attr(Attr {
                ino: ROOT,
                kind: Kind::Directory,
                size: 0,
                executable: true,
                linked: true,
                generation: 1,
            })),
        },
    ];
    for response in responses {
        let (client, server) = UnixStream::pair().unwrap();
        let remote = Remote::from_stream(
            client,
            NO_HEARTBEAT,
            TEST_TIMEOUT,
            TEST_TIMEOUT,
            Some(Arc::new(FakeClock::default())),
        )
        .unwrap();
        thread::scope(|scope| {
            scope.spawn(|| {
                let body = frame::read_frame(&server, test_deadline()).unwrap();
                assert_eq!(
                    codec::decode_request(&body).unwrap(),
                    (
                        1,
                        Request::Browse(BrowseWindow::Short, Box::new(attr.clone()))
                    )
                );
                send_result(&server, 1, Ok(response));
                assert_closed(&server);
            });
            assert_eq!(remote.call(&attr), Err(Fault::Disconnected));
            assert_eq!(remote.call(&attr), Err(Fault::Disconnected));
        });
    }
}

#[test]
fn spec_browse_003_lost() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    bound.listener.set_nonblocking(false).unwrap();
    let workspace = Workspace::open(
        Arc::new(EmptyStorage),
        Arc::new(EmptyStorage),
        "test".into(),
    )
    .unwrap();
    let server_clock = Arc::new(FakeClock::default());
    let coordinator = Arc::new(Coordinator::new(workspace, server_clock.clone()).unwrap());
    assert!(matches!(
        coordinator.connect().unwrap().call(&Request::Mkdir {
            parent: ROOT,
            name: "folder".into(),
        }),
        Ok(Response::Attr(_))
    ));

    let lookup = Request::Lookup {
        parent: ROOT,
        name: "folder".into(),
    };
    let observer = coordinator.connect().unwrap();
    let lost_ino = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (stream, _) = bound.listener.accept().unwrap();
            let session = coordinator.connect().unwrap();
            reply_to_handshake(&stream);
            let body = frame::read_frame(&stream, test_deadline()).unwrap();
            let (sequence, request) = codec::decode_request(&body).unwrap();
            assert_eq!(sequence, 1);
            assert_eq!(
                request,
                Request::Browse(BrowseWindow::Short, Box::new(lookup.clone()))
            );
            let response = session.call(&request).unwrap();
            assert!(request.accepts(&response));
            assert!(response.delegated());
            let Response::Browsed { reply, .. } = response else {
                panic!("expected a Browse reply");
            };
            let Response::Attr(attr) = *reply else {
                panic!("lookup did not acquire a reference");
            };
            let acquired = Request::Attr {
                ino: attr.ino,
                handle: None,
            };
            assert_eq!(observer.call(&acquired), Ok(Response::Attr(attr)));
            stream.shutdown(Shutdown::Write).unwrap();
            assert_closed(&stream);
            drop(session);
            attr.ino
        });
        let remote = Remote::connect(&path, Some(Arc::new(FakeClock::default()))).unwrap();
        assert_eq!(remote.call(&lookup), Err(Fault::Disconnected));
        assert_eq!(remote.call(&lookup), Err(Fault::Disconnected));
        worker.join().unwrap()
    });

    bound.listener.set_nonblocking(true).unwrap();
    assert_eq!(
        bound.listener.accept().unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    server_clock.set(Some(server_clock.now().unwrap() + SERVER_WINDOW));
    assert_eq!(
        observer.call(&Request::Attr {
            ino: lost_ino,
            handle: None,
        }),
        Err(Fault::Stale)
    );
    let Ok(Response::Attr(rebound)) = observer.call(&lookup) else {
        panic!("expected the linked directory to remain reachable");
    };
    assert_ne!(rebound.ino, lost_ino);
}

#[test]
fn spec_browse_004_connection() {
    let (client, server) = UnixStream::pair().unwrap();
    let remote = Remote::from_stream(
        client,
        NO_HEARTBEAT,
        TEST_TIMEOUT,
        TEST_TIMEOUT,
        Some(Arc::new(FakeClock::default())),
    )
    .unwrap();
    let request = Request::Lookup {
        parent: ROOT,
        name: "missing".into(),
    };
    let window = BrowseWindow::Short;
    let wrapped = Request::Browse(window, Box::new(request.clone()));
    thread::scope(|scope| {
        scope.spawn(|| {
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            assert_eq!(codec::decode_request(&body).unwrap(), (1, wrapped));
            send_result(
                &server,
                1,
                Ok(Response::Browsed {
                    window,
                    epoch: 1,
                    delegated: true,
                    reply: Box::new(Response::MissingChild),
                }),
            );
            let body = frame::read_frame(&server, test_deadline()).unwrap();
            assert_eq!(
                codec::decode_request(&body).unwrap(),
                (2, Request::YieldRead)
            );
            send_result(&server, 2, Ok(Response::Done));
        });

        assert_eq!(remote.call(&request), Err(Fault::Missing));
        let watch = remote.connection.lock().unwrap().watch_until;
        assert!(watch.is_some());
        assert_eq!(remote.call(&request), Err(Fault::Missing));
        assert_eq!(remote.connection.lock().unwrap().watch_until, watch);
        assert_eq!(remote.call(&Request::YieldRead), Ok(Response::Done));
        assert!(remote.connection.lock().unwrap().watch_until.is_none());
    });
}
