use std::{
    io::Write,
    net::Shutdown,
    sync::{Arc, Mutex, mpsc},
    thread,
};

use nessa_storage_project::{
    Journal, Pending, Publish, Snapshot, Span, Store, Workspace,
    coordinated::{Coordinator, Kind, ROOT, Request, Response},
};

use super::{
    super::{
        server::{serve_bound, serve_peer},
        socket::BoundSocket,
        tests::{EmptyStorage, FakeClock, Fixture},
    },
    *,
};

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

struct Peer<F>(F);

impl<F> Client for Peer<F>
where
    F: Fn(&DirectRequest, &mut dyn Output) -> Result<(), Fault> + Send + Sync,
{
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        panic!("unexpected mount request {request:?}")
    }

    fn direct(&self, request: &DirectRequest, output: &mut dyn Output) -> Result<(), Fault> {
        (self.0)(request, output)
    }
}

#[derive(Default)]
struct Collected {
    rows: Vec<(String, Kind, u64, bool)>,
    matches: Vec<String>,
    bytes: Vec<u8>,
}

impl Output for Collected {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        match item {
            Item::Listing {
                path,
                kind,
                size,
                executable,
            } => self.rows.push((path.into(), kind, size, executable)),
            Item::Match(path) => self.matches.push(path.into()),
            Item::Bytes(bytes) => self.bytes.extend_from_slice(bytes),
        }
        Ok(())
    }
}

fn deadline() -> Instant {
    Instant::now() + TEST_TIMEOUT
}

fn process(
    client: &UnixStream,
    request: &DirectRequest,
    output: &mut dyn Output,
) -> io::Result<()> {
    handshake(client, deadline(), HELLO)?;
    exchange(
        client,
        &protocol::encode_request(request).unwrap(),
        request,
        output,
        None,
    )
}

fn serve_request(
    stream: &UnixStream,
    direct: impl Fn(&DirectRequest, &mut dyn Output) -> Result<(), Fault> + Send + Sync,
) -> io::Result<()> {
    serve_peer(stream, &Peer(direct), &AtomicBool::new(false), TEST_TIMEOUT)
}

fn send_hello(client: &UnixStream) {
    frame::write_frame(client, HELLO, deadline()).unwrap();
    assert_eq!(frame::read_frame(client, deadline()).unwrap(), HELLO);
}

fn read_hello(server: &UnixStream) {
    assert_eq!(frame::read_frame(server, deadline()).unwrap(), HELLO);
    frame::write_frame(server, HELLO, deadline()).unwrap();
}

#[test]
fn spec_direct_005_roundtrip() {
    let data = (0..=255).cycle().take(MAX_IO).collect::<Vec<_>>();
    let requests = [
        DirectRequest::List {
            path: String::new(),
        },
        DirectRequest::Search {
            needle: vec![0, 255],
            paths: vec!["dir".into()],
        },
        DirectRequest::Cat {
            path: "file".into(),
            offset: 3,
            length: Some(MAX_IO as u64 + 1),
        },
        DirectRequest::Put {
            path: "file".into(),
            data: data.clone(),
            create_only: true,
        },
        DirectRequest::Put {
            path: "empty".into(),
            data: Vec::new(),
            create_only: false,
        },
    ];
    let matches: Vec<_> = (0..512)
        .map(|i| format!("dir/{:04}-{}", i, "x".repeat(120)))
        .collect();
    for request in &requests {
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            let matches = &matches;
            let data = &data;
            let worker = scope.spawn(move || {
                serve_request(&server, |received, output| {
                    assert_eq!(received, request);
                    match request {
                        DirectRequest::List { .. } => output.emit(Item::Listing {
                            path: "file",
                            kind: Kind::File,
                            size: MAX_IO as u64,
                            executable: true,
                        }),
                        DirectRequest::Search { .. } => {
                            for path in matches {
                                output.emit(Item::Match(path))?;
                            }
                            Ok(())
                        }
                        DirectRequest::Cat { .. } => {
                            output.emit(Item::Bytes(data))?;
                            output.emit(Item::Bytes(&[0]))
                        }
                        DirectRequest::Put { .. } => Ok(()),
                    }
                })
                .unwrap();
            });
            let mut output = Collected::default();
            process(&client, request, &mut output).unwrap();
            worker.join().unwrap();
            match request {
                DirectRequest::List { .. } => assert_eq!(
                    output.rows,
                    [("file".into(), Kind::File, MAX_IO as u64, true)]
                ),
                DirectRequest::Search { .. } => assert_eq!(&output.matches, matches),
                DirectRequest::Cat { .. } => {
                    assert_eq!(&output.bytes[..MAX_IO], data);
                    assert_eq!(output.bytes[MAX_IO..], [0]);
                }
                DirectRequest::Put { .. } => assert!(
                    output.rows.is_empty() && output.matches.is_empty() && output.bytes.is_empty()
                ),
            }
        });
    }
}

#[test]
fn spec_direct_005_invalid() {
    let put = DirectRequest::Put {
        path: "file".into(),
        data: Vec::new(),
        create_only: true,
    };
    let header = protocol::encode_request(&put).unwrap();
    let mut bad_flag = header.clone();
    *bad_flag.last_mut().unwrap() = 2;
    let mut trailing = header.clone();
    trailing.push(0);
    let mut invalid_path = header.clone();
    invalid_path[5] = b'/';
    for body in [bad_flag, trailing, invalid_path, header.clone()] {
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            let worker = scope
                .spawn(|| serve_request(&server, |_, _| panic!("invalid put reached coordinator")));
            send_hello(&client);
            frame::write_frame(&client, &body, deadline()).unwrap();
            if body == header {
                let mut client = &client;
                client
                    .write_all(&((MAX_IO + 1) as u32).to_be_bytes())
                    .unwrap();
            } else if body[5] == b'/' {
                frame::write_frame(&client, &[], deadline()).unwrap();
            } else {
                client.shutdown(Shutdown::Write).unwrap();
            }
            assert_eq!(
                worker.join().unwrap().unwrap_err().kind(),
                ErrorKind::InvalidData
            );
        });
    }

    let request = DirectRequest::Cat {
        path: "file".into(),
        offset: 0,
        length: Some(1),
    };
    for packet in [
        &[DONE, 0][..],
        &[FAULT, 0],
        &[ROWS, 1],
        &[BYTES],
        &[BYTES, 1, 2],
    ] {
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            scope.spawn(move || {
                read_hello(&server);
                protocol::read_request(&server, deadline()).unwrap();
                frame::write_frame(&server, packet, deadline()).unwrap();
            });
            let mut output = Collected::default();
            assert_eq!(
                process(&client, &request, &mut output).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(output.bytes.is_empty());
        });
    }
}

#[test]
fn spec_direct_005_interrupted() {
    let request = DirectRequest::Cat {
        path: "file".into(),
        offset: 0,
        length: None,
    };
    for send_fault in [false, true] {
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            scope.spawn(move || {
                read_hello(&server);
                protocol::read_request(&server, deadline()).unwrap();
                frame::write_frame(&server, &[BYTES, 7], deadline()).unwrap();
                if send_fault {
                    frame::write_frame(&server, &[FAULT, fault_tag(Fault::Io)], deadline())
                        .unwrap();
                }
            });
            let mut output = Collected::default();
            let error = process(&client, &request, &mut output).unwrap_err();
            assert_eq!(
                error.kind(),
                if send_fault {
                    ErrorKind::Other
                } else {
                    ErrorKind::UnexpectedEof
                }
            );
            assert_eq!(output.bytes, [7]);
        });
    }

    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            read_hello(&server);
            assert!(matches!(
                protocol::read_request(&server, deadline()).unwrap(),
                DirectRequest::Put { .. }
            ));
        });
        let request = DirectRequest::Put {
            path: "file".into(),
            data: vec![1],
            create_only: false,
        };
        let error = process(&client, &request, &mut Collected::default()).unwrap_err();
        assert!(error.to_string().contains("publication is uncertain"));
    });

    let (client, server) = UnixStream::pair().unwrap();
    let (entered, wait_entry) = mpsc::channel();
    let (closed, wait_close) = mpsc::channel();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let wait_close = Mutex::new(wait_close);
            serve_request(&server, |_, output| {
                entered.send(()).unwrap();
                wait_close
                    .lock()
                    .unwrap()
                    .recv_timeout(TEST_TIMEOUT)
                    .unwrap();
                let until = deadline();
                while output.check().is_ok() {
                    assert!(Instant::now() < until);
                    thread::sleep(PEER_CHECK_INTERVAL);
                }
                Err(Fault::Disconnected)
            })
        });
        send_hello(&client);
        let request = DirectRequest::Search {
            needle: vec![0],
            paths: Vec::new(),
        };
        frame::write_frame(
            &client,
            &protocol::encode_request(&request).unwrap(),
            deadline(),
        )
        .unwrap();
        wait_entry.recv_timeout(TEST_TIMEOUT).unwrap();
        drop(client);
        closed.send(()).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::ConnectionAborted
        );
    });
}

#[test]
fn progress_frames_keep_a_read_alive_and_never_complete_it() {
    let request = DirectRequest::Search {
        needle: vec![0],
        paths: Vec::new(),
    };
    for finish in [false, true] {
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            scope.spawn(move || {
                let now = Instant::now();
                let stopped = AtomicBool::new(false);
                let mut output = SocketOutput {
                    stream: &server,
                    stopped: &stopped,
                    tag: MATCHES,
                    batch: Writer(Vec::new()),
                    failure: None,
                    last_write: now - HEARTBEAT,
                    next_check: now,
                };
                output.check().unwrap();
                output.check().unwrap();
                output.last_write = Instant::now() - HEARTBEAT;
                output.next_check = Instant::now();
                output.check().unwrap();
                if finish {
                    frame::write_frame(&server, &[DONE], deadline()).unwrap();
                }
            });
            assert_eq!(frame::read_frame(&client, deadline()).unwrap(), [PROGRESS]);
            let mut output = Collected::default();
            let result = receive(&client, &request, &mut output, None);
            if finish {
                assert_eq!(result.unwrap(), None);
            } else {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::UnexpectedEof);
            }
            assert!(output.matches.is_empty());
        });
    }
}

#[test]
fn output_failure_aborts_the_client() {
    struct Refusing;
    impl Output for Refusing {
        fn emit(&mut self, _: Item<'_>) -> Result<(), Fault> {
            Err(Fault::Full)
        }
    }

    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            read_hello(&server);
            protocol::read_request(&server, deadline()).unwrap();
            frame::write_frame(&server, &[BYTES, 7], deadline()).unwrap();
            assert_eq!(
                frame::read_frame(&server, deadline()).unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        });
        let request = DirectRequest::Cat {
            path: "file".into(),
            offset: 0,
            length: None,
        };
        assert_eq!(
            process(&client, &request, &mut Refusing)
                .unwrap_err()
                .kind(),
            ErrorKind::StorageFull
        );
        drop(client);
    });
}

#[test]
fn cat_rejects_bytes_beyond_the_project_file_limit() {
    let limit = MAX_FILE_BYTES as u64;
    for (offset, length, valid_bytes) in [
        (limit, None, &[][..]),
        (limit + 1, None, &[][..]),
        (limit - 1, Some(2), &[1][..]),
    ] {
        let request = DirectRequest::Cat {
            path: "file".into(),
            offset,
            length,
        };
        let mut output = Collected::default();
        let error = receive_fixture(&request, &[&[BYTES, 1], &[BYTES, 2], &[DONE]], &mut output)
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(output.bytes, valid_bytes);
    }
}

#[test]
fn listing_rejects_invalid_metadata_and_paths_before_emitting_the_batch() {
    let request = DirectRequest::List { path: "dir".into() };
    for invalid in [
        Item::Listing {
            path: "dir/z",
            kind: Kind::File,
            size: u64::MAX,
            executable: false,
        },
        Item::Listing {
            path: "dir/z",
            kind: Kind::Directory,
            size: 1,
            executable: true,
        },
        Item::Listing {
            path: "dir/z",
            kind: Kind::Directory,
            size: 0,
            executable: false,
        },
        Item::Listing {
            path: "dir/sub/z",
            kind: Kind::File,
            size: 0,
            executable: false,
        },
    ] {
        let mut frame = Writer(vec![ROWS]);
        protocol::write_item(
            &mut frame,
            Item::Listing {
                path: "dir/a",
                kind: Kind::File,
                size: MAX_FILE_BYTES as u64,
                executable: false,
            },
        )
        .unwrap();
        protocol::write_item(&mut frame, invalid).unwrap();
        let mut output = Collected::default();
        let error = receive_fixture(&request, &[&frame.0, &[DONE]], &mut output).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(output.rows.is_empty());
    }
}

#[test]
fn search_rejects_duplicate_descending_and_out_of_scope_paths_across_batches() {
    let request = DirectRequest::Search {
        needle: vec![0],
        paths: vec!["dir".into()],
    };
    let mut first = Writer(vec![MATCHES]);
    protocol::write_item(&mut first, Item::Match("dir/b")).unwrap();
    for path in ["dir/b", "dir/a", "dir0/a"] {
        let mut second = Writer(vec![MATCHES]);
        protocol::write_item(&mut second, Item::Match(path)).unwrap();
        let mut output = Collected::default();
        let error = receive_fixture(
            &request,
            &[&first.0, &[PROGRESS], &second.0, &[DONE]],
            &mut output,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(output.matches, ["dir/b"]);
    }
}

fn receive_fixture(
    request: &DirectRequest,
    replies: &[&[u8]],
    output: &mut dyn Output,
) -> io::Result<Option<Fault>> {
    let (client, server) = UnixStream::pair()?;
    for reply in replies {
        frame::write_frame(&server, reply, deadline())?;
    }
    drop(server);
    receive(&client, request, output, None)
}

#[test]
fn spec_agent_001_reuse() {
    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            serve_request(&server, |request, output| match request {
                DirectRequest::Search { needle, .. } => {
                    assert_eq!(needle, &[1]);
                    output.emit(Item::Match("file"))
                }
                DirectRequest::Cat { path, .. } => {
                    assert_eq!(path, "file");
                    output.emit(Item::Bytes(&[1, 2]))
                }
                _ => panic!("unexpected direct request {request:?}"),
            })
        });
        let mut session = DirectSession::negotiate(client, deadline()).unwrap();
        let search = DirectRequest::Search {
            needle: vec![1],
            paths: Vec::new(),
        };
        let cat = DirectRequest::Cat {
            path: "file".into(),
            offset: 0,
            length: Some(2),
        };
        let mut output = Collected::default();
        session.request(&search, &mut output).unwrap();
        session.request(&cat, &mut output).unwrap();
        session.request(&search, &mut output).unwrap();
        assert_eq!(output.matches, ["file", "file"]);
        assert_eq!(output.bytes, [1, 2]);
        drop(session);
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
}

#[test]
fn spec_agent_001_changed() {
    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    let storage = Arc::new(PublishedStorage(Mutex::new(Snapshot::empty())));
    let workspace = Workspace::open(storage.clone(), storage.clone(), "test".into()).unwrap();
    let coordinator =
        Arc::new(Coordinator::new(workspace, Arc::new(FakeClock::default())).unwrap());
    let writer = coordinator.connect().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            assert!(frame::readable(&bound.listener, TEST_TIMEOUT).unwrap());
            let (stream, _) = bound.listener.accept().unwrap();
            let session = coordinator.connect().unwrap();
            serve_peer(&stream, &session, &AtomicBool::new(false), TEST_TIMEOUT)
        });
        let mut session = DirectSession::connect(&path).unwrap();
        let list = DirectRequest::List {
            path: String::new(),
        };
        let mut output = Collected::default();
        session.request(&list, &mut output).unwrap();
        assert!(output.rows.is_empty());
        assert!(matches!(
            writer.call(&Request::Mkdir {
                parent: ROOT,
                name: "new".into(),
            }),
            Ok(Response::Attr(_))
        ));
        coordinator.publish().unwrap();
        assert_eq!(storage.latest().unwrap().revision, 1);
        session.request(&list, &mut output).unwrap();
        assert_eq!(output.rows, [("new".into(), Kind::Directory, 0, true)]);
        drop(session);
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
}

#[test]
fn spec_agent_001_malformed() {
    let (mut client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            serve_request(&server, |_, _| panic!("malformed hello reached admission"))
        });
        client.write_all(&u32::MAX.to_be_bytes()).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    });

    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            serve_request(&server, |_, _| {
                panic!("malformed request reached admission")
            })
        });
        handshake(&client, deadline(), SESSION_HELLO).unwrap();
        frame::write_frame(&client, &[0], deadline()).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(
            frame::read_frame(&client, deadline()).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });

    for reply in [vec![DONE, 0], vec![FAULT, fault_tag(Fault::Missing)]] {
        let expected = if reply[0] == DONE {
            ErrorKind::InvalidData
        } else {
            ErrorKind::NotFound
        };
        let (client, server) = UnixStream::pair().unwrap();
        thread::scope(|scope| {
            let request = DirectRequest::List {
                path: String::new(),
            };
            let worker = scope.spawn(move || {
                reply_to_session_hello(&server);
                protocol::read_request(&server, deadline()).unwrap();
                frame::write_frame(&server, &protocol::acknowledgment(1), deadline()).unwrap();
                frame::write_frame(&server, &reply, deadline()).unwrap();
                assert_eq!(
                    frame::read_frame(&server, deadline()).unwrap_err().kind(),
                    ErrorKind::UnexpectedEof
                );
            });
            let mut session = DirectSession::negotiate(client, deadline()).unwrap();
            let mut output = Collected::default();
            assert_eq!(
                session.request(&request, &mut output).unwrap_err().kind(),
                expected
            );
            assert_eq!(
                session.request(&request, &mut output).unwrap_err().kind(),
                ErrorKind::ConnectionAborted
            );
            worker.join().unwrap();
        });
    }
}

#[test]
fn pipelined_session_requests_abort_the_active_exchange() {
    let (client, server) = UnixStream::pair().unwrap();
    let (admitted, wait_for_admission) = mpsc::channel();
    let (queued, wait_for_queue) = mpsc::channel();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let queued = Mutex::new(wait_for_queue);
            serve_request(&server, |_, _| {
                admitted.send(()).unwrap();
                queued.lock().unwrap().recv_timeout(TEST_TIMEOUT).unwrap();
                Ok(())
            })
        });
        handshake(&client, deadline(), SESSION_HELLO).unwrap();
        let request = DirectRequest::List {
            path: String::new(),
        };
        let body = protocol::encode_request(&request).unwrap();
        frame::write_frame(&client, &body, deadline()).unwrap();
        wait_for_admission.recv_timeout(TEST_TIMEOUT).unwrap();
        assert_eq!(
            frame::read_frame(&client, deadline()).unwrap(),
            protocol::acknowledgment(1)
        );
        frame::write_frame(&client, &body, deadline()).unwrap();
        queued.send(()).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::ConnectionAborted
        );
        assert!(matches!(
            frame::read_frame(&client, deadline()).unwrap_err().kind(),
            ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof
        ));
    });
}

#[test]
fn spec_agent_001_interrupted() {
    let (client, server) = UnixStream::pair().unwrap();
    let put = DirectRequest::Put {
        path: "file".into(),
        data: vec![1],
        create_only: false,
    };
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            reply_to_session_hello(&server);
            assert_eq!(protocol::read_request(&server, deadline()).unwrap(), put);
            frame::write_frame(&server, &protocol::acknowledgment(1), deadline()).unwrap();
            server.shutdown(Shutdown::Write).unwrap();
            assert_eq!(
                frame::read_frame(&server, deadline()).unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        });
        let mut session = DirectSession::negotiate(client, deadline()).unwrap();
        let mut output = Collected::default();
        let error = session.request(&put, &mut output).unwrap_err();
        assert!(error.to_string().contains("publication is uncertain"));
        assert_eq!(
            session.request(&put, &mut output).unwrap_err().kind(),
            ErrorKind::ConnectionAborted
        );
        worker.join().unwrap();
    });
}

#[test]
fn stale_completion_cannot_acknowledge_a_later_put() {
    assert_uncertain_put_with_stale_frame(&[DONE]);
}

#[test]
fn put_rejects_acknowledgment_for_previous_command() {
    assert_uncertain_put_with_stale_frame(&protocol::acknowledgment(1));
}

fn assert_uncertain_put_with_stale_frame(stale: &[u8]) {
    let (client, server) = UnixStream::pair().unwrap();
    let list = DirectRequest::List {
        path: String::new(),
    };
    let put = DirectRequest::Put {
        path: "file".into(),
        data: vec![1],
        create_only: false,
    };
    thread::scope(|scope| {
        let worker = scope.spawn(|| {
            reply_to_session_hello(&server);
            assert_eq!(protocol::read_request(&server, deadline()).unwrap(), list);
            frame::write_frame(&server, &protocol::acknowledgment(1), deadline()).unwrap();
            frame::write_frame(&server, &[DONE], deadline()).unwrap();
            assert_eq!(protocol::read_request(&server, deadline()).unwrap(), put);
            frame::write_frame(&server, stale, deadline()).unwrap();
            assert_eq!(
                frame::read_frame(&server, deadline()).unwrap_err().kind(),
                ErrorKind::UnexpectedEof
            );
        });
        let mut session = DirectSession::negotiate(client, deadline()).unwrap();
        let mut output = Collected::default();
        session.request(&list, &mut output).unwrap();
        let error = session.request(&put, &mut output).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(error.to_string().contains("publication is uncertain"));
        worker.join().unwrap();
    });
}

#[test]
fn spec_agent_001_idle() {
    let (client, server) = UnixStream::pair().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let peer = Peer(|_: &DirectRequest, _: &mut dyn Output| {
                panic!("idle connection reached admission")
            });
            assert_eq!(
                frame::read_frame(&server, deadline()).unwrap(),
                SESSION_HELLO
            );
            serve_session(
                &server,
                &peer,
                &AtomicBool::new(false),
                Duration::from_millis(20),
                None,
            )
        });
        handshake(&client, deadline(), SESSION_HELLO).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::TimedOut
        );
        assert_eq!(
            frame::read_frame(&client, deadline()).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });

    let fixture = Fixture::private();
    let path = fixture.0.join("rpc");
    let bound = BoundSocket::bind(&path).unwrap();
    let coordinator = empty_coordinator();
    let stopped = AtomicBool::new(false);
    thread::scope(|scope| {
        let worker = scope.spawn(|| serve_bound(&bound.listener, &coordinator, &stopped));
        let session = DirectSession::connect(&path);
        stopped.store(true, Ordering::Release);
        let session = session.unwrap();
        assert_eq!(
            frame::read_frame(&session.pending.as_ref().unwrap().0, deadline())
                .unwrap_err()
                .kind(),
            ErrorKind::UnexpectedEof
        );
        worker.join().unwrap().unwrap();
    });
}

fn empty_coordinator() -> Arc<Coordinator> {
    let workspace = Workspace::open(
        Arc::new(EmptyStorage),
        Arc::new(EmptyStorage),
        "test".into(),
    )
    .unwrap();
    Arc::new(Coordinator::new(workspace, Arc::new(FakeClock::default())).unwrap())
}

fn reply_to_session_hello(server: &UnixStream) {
    assert_eq!(
        frame::read_frame(server, deadline()).unwrap(),
        SESSION_HELLO
    );
    frame::write_frame(server, SESSION_HELLO, deadline()).unwrap();
}

struct PublishedStorage(Mutex<Snapshot>);

impl Store for PublishedStorage {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self.0.lock().unwrap().clone())
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        let latest = self.latest()?;
        Ok((latest.revision == revision).then_some(latest))
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        *self.0.lock().unwrap() = candidate.clone();
        Ok(Publish::Created(candidate.clone()))
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected payload read")
    }
}

impl Journal for PublishedStorage {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        Ok(())
    }
}
