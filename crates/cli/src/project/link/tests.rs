use std::{
    fs::{self, DirBuilder},
    io::{Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt, symlink},
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use nessa_storage_project::{
    Journal, Pending, Publish, Snapshot, Span, Store, Workspace,
    coordinated::{Access, Coordinator, Lock, MAX_IO, ROOT},
};

use super::{codec::MAX_FRAME, server::serve_peer, *};

const TEST_TIMEOUT: Duration = Duration::from_secs(3);
const NO_HEARTBEAT: Duration = Duration::from_secs(300);

struct Fixture(PathBuf);

impl Fixture {
    fn private() -> Self {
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
                } => {
                    let bytes: Vec<u8> = data.lock().unwrap().take().unwrap();
                    assert_eq!(*size as usize, bytes.len());
                    Ok(Response::Data(bytes))
                }
                Request::Stat => Err(Fault::Denied),
                _ => panic!("unexpected request: {request:?}"),
            });
            let error =
                serve_peer(&stream, &peer, &AtomicBool::new(false), TEST_TIMEOUT).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
        });
        let remote = Remote::connect(&path).unwrap();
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
            }),
            Ok(Response::Data(data))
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
        let remote = Remote::from_stream(client, NO_HEARTBEAT, TEST_TIMEOUT, TEST_TIMEOUT).unwrap();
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
    frame::write_frame(
        &client,
        &codec::encode_request(2, &Request::Stat).unwrap(),
        test_deadline(),
    )
    .unwrap();
    let peer = Peer(|_: &Request| panic!("invalid sequence reached application"));
    assert_eq!(
        serve_peer(&server, &peer, &AtomicBool::new(false), TEST_TIMEOUT)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData,
    );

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
            assert!(
                frame::read_frame(&server, test_deadline())
                    .unwrap()
                    .is_empty()
            );
            frame::write_frame(&server, &[], test_deadline()).unwrap();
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
        let remote = Remote::connect(&path).unwrap();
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
    let coordinator = Arc::new(Coordinator::new(workspace));
    let contender = coordinator.connect().unwrap();

    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let (stream, _) = bound.listener.accept().unwrap();
            let session = coordinator.connect().unwrap();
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
        let remote = Remote::connect(&path).unwrap();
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

struct EmptyStorage;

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
    let remote = Remote::from_stream(client, interval, TEST_TIMEOUT, TEST_TIMEOUT).unwrap();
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
    let remote =
        Remote::from_stream(client, interval, Duration::from_millis(100), TEST_TIMEOUT).unwrap();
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

fn receive_stat(stream: &UnixStream) {
    let body = frame::read_frame(stream, test_deadline()).unwrap();
    assert_eq!(codec::decode_request(&body).unwrap(), (1, Request::Stat));
}

fn assert_closed(mut stream: &UnixStream) {
    stream.set_read_timeout(Some(TEST_TIMEOUT)).unwrap();
    assert_eq!(stream.read(&mut [0]).unwrap(), 0);
}
