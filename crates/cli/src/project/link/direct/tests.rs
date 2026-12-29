use std::{
    io::Write,
    net::Shutdown,
    sync::{Mutex, mpsc},
    thread,
};

use nessa_storage_project::coordinated::{Kind, Request, Response};

use super::{super::server::serve_peer, *};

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
    exchange(
        client,
        deadline(),
        &protocol::encode_request(request).unwrap(),
        request,
        output,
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
            let result = receive(&client, &request, &mut output);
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
    receive(&client, request, output)
}
