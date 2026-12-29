use std::{net::Shutdown, os::unix::net::UnixStream, sync::atomic::AtomicBool};

use nessa_storage_project::coordinated::{
    Access, Attr, BrowseWindow, Client, HandleOperation, Kind, Lock, direct::Output,
};
use serde_json::Value;

use super::{
    super::{codec, direct, frame, handshake, server},
    *,
};

const TIMEOUT: Duration = Duration::from_secs(3);

struct TestSource {
    nonce: u128,
    tick: AtomicU64,
}

impl Source for TestSource {
    fn nonce(&self) -> io::Result<u128> {
        Ok(self.nonce)
    }

    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.tick.fetch_add(1, Ordering::Relaxed))
    }
}

fn source(nonce: u128) -> TestSource {
    TestSource {
        nonce,
        tick: AtomicU64::new(0),
    }
}

fn scope(trace_mount_reads: bool) -> ServiceScope {
    ServiceScope {
        tenant: "tenant-a".into(),
        project: "project-1".into(),
        fork: Some("canary".into()),
        base: Some(9),
        trace_mount_reads,
    }
}

fn captured(nonce: u128, trace_mount_reads: bool) -> (Audit, mpsc::Receiver<Value>) {
    let (send, records) = mpsc::channel();
    let (audit, _) = Audit::new(
        scope(trace_mount_reads),
        source(nonce),
        Box::new(move |bytes| {
            send.send(serde_json::from_slice(bytes).unwrap()).unwrap();
            Ok(())
        }),
    )
    .unwrap();
    (audit, records)
}

fn receive(records: &mpsc::Receiver<Value>) -> Value {
    records.recv_timeout(TIMEOUT).unwrap()
}

fn pair(records: &mpsc::Receiver<Value>) -> (Value, Value) {
    let started = receive(records);
    let finished = receive(records);
    assert_eq!(started["event"], "scoped_request_started");
    assert_eq!(finished["event"], "scoped_request_finished");
    for key in [
        "scope",
        "request_id",
        "server",
        "session",
        "request",
        "protocol",
        "operation",
        "started_ns",
    ] {
        assert_eq!(started[key], finished[key]);
    }
    (started, finished)
}

struct Peer<F>(F);

impl<F: Fn(&DirectRequest) -> Result<(), Fault> + Send + Sync> Client for Peer<F> {
    fn call(&self, _: &Request) -> Result<Response, Fault> {
        Err(Fault::Denied)
    }

    fn direct(&self, request: &DirectRequest, _: &mut dyn Output) -> Result<(), Fault> {
        (self.0)(request)
    }
}

fn unused_direct(_: &DirectRequest) -> Result<(), Fault> {
    panic!("unexpected direct request")
}

fn deadline() -> Instant {
    Instant::now() + TIMEOUT
}

fn start_direct(stream: &UnixStream, hello: &[u8]) {
    frame::write_frame(stream, hello, deadline()).unwrap();
    assert_eq!(frame::read_frame(stream, deadline()).unwrap(), hello);
}

fn put(stream: &UnixStream, path: &str, data: &[u8]) {
    let mut header = codec::Writer(vec![4]);
    header.bytes(path.as_bytes(), 4096).unwrap();
    header.flag(false);
    frame::write_frame(stream, &header.0, deadline()).unwrap();
    frame::write_frame(stream, data, deadline()).unwrap();
}

#[test]
fn spec_trace_001_distinct() {
    use std::collections::HashSet;

    let mut identities = HashSet::new();
    for nonce in [1, 2] {
        let (audit, records) = captured(nonce, false);
        thread::scope(|workers| {
            for _ in 0..4 {
                workers.spawn(|| {
                    let session = audit.session().unwrap();
                    for _ in 0..2 {
                        session
                            .start(Protocol::Agent, "cat")
                            .unwrap()
                            .finish(Some(Ok(())), Ok(()));
                    }
                });
            }
        });
        let mut sessions = HashSet::new();
        for _ in 0..16 {
            let event = receive(&records);
            if event["event"] == "scoped_request_started" {
                assert!(identities.insert(event["request_id"].as_str().unwrap().to_owned()));
                sessions.insert(event["session"].as_u64().unwrap());
            }
        }
        assert_eq!(sessions.len(), 4);
        audit.sessions.store(u64::MAX, Ordering::Relaxed);
        assert!(audit.session().is_err());
        assert_eq!(audit.sessions.load(Ordering::Relaxed), u64::MAX);
        audit.requests.store(u64::MAX, Ordering::Relaxed);
        let session = Session {
            audit: &audit,
            id: 1,
        };
        assert!(session.start_mount(&Request::Stat).is_err());
        assert_eq!(audit.requests.load(Ordering::Relaxed), u64::MAX);
    }
    assert_eq!(identities.len(), 16);
}

#[test]
fn spec_trace_001_mount() {
    let (audit, records) = captured(5, true);
    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(unused_direct),
                &AtomicBool::new(false),
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        handshake(&client, deadline()).unwrap();
        frame::write_frame(
            &client,
            &codec::encode_request(1, &Request::Stat).unwrap(),
            deadline(),
        )
        .unwrap();
        let reply = frame::read_frame(&client, deadline()).unwrap();
        assert_eq!(
            codec::decode_response(&reply).unwrap(),
            (1, Err(Fault::Denied))
        );
        frame::write_frame(
            &client,
            &codec::encode_request(3, &Request::Stat).unwrap(),
            deadline(),
        )
        .unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    });
    let (started, finished) = pair(&records);
    assert_eq!(
        started["scope"],
        serde_json::json!({"tenant":"tenant-a","project":"project-1","fork":"canary","base":9})
    );
    assert_eq!(started["protocol"], "mount");
    assert_eq!(started["operation"], "stat");
    assert_eq!(finished["outcome"], "fault");
    assert_eq!(finished["fault"], "denied");
    assert_eq!(finished["delivery"], "delivered");
    let (rejected, finished) = pair(&records);
    assert_ne!(started["request_id"], rejected["request_id"]);
    assert_eq!(started["session"], rejected["session"]);
    assert_eq!(finished["outcome"], "not_run");
    assert_eq!(finished["delivery"], "invalid");
}

#[test]
fn spec_trace_001_direct() {
    use std::sync::Mutex;

    let (sink_entered, entered) = mpsc::channel();
    let (release_sink, wait_sink) = mpsc::channel();
    let mut first = true;
    let (audit, drained) = Audit::new(
        scope(false),
        source(6),
        Box::new(move |_| {
            if first {
                first = false;
                sink_entered.send(()).unwrap();
                wait_sink.recv_timeout(TIMEOUT).unwrap();
            }
            Err(ErrorKind::BrokenPipe.into())
        }),
    )
    .unwrap();
    let (admit, wait_admit) = mpsc::channel();
    let wait_admit = Mutex::new(wait_admit);
    let applied = AtomicU64::new(0);
    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(|request: &DirectRequest| {
                    assert!(matches!(request, DirectRequest::Put { .. }));
                    wait_admit.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                    applied.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                }),
                &AtomicBool::new(false),
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        start_direct(&client, direct::SESSION_HELLO);
        put(&client, "file", b"content");
        entered.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(
            frame::read_frame(&client, deadline()).unwrap(),
            [134, 0, 0, 0, 0, 0, 0, 0, 1]
        );
        assert_eq!(applied.load(Ordering::Relaxed), 0);
        admit.send(()).unwrap();
        assert_eq!(frame::read_frame(&client, deadline()).unwrap(), [128]);
        assert_eq!(applied.load(Ordering::Relaxed), 1);
        client.shutdown(Shutdown::Both).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
    release_sink.send(()).unwrap();
    drop(audit);
    drained.recv_timeout(TIMEOUT).unwrap();
}

#[test]
fn spec_trace_001_failure() {
    let (audit, records) = captured(8, false);
    let stopped = AtomicBool::new(false);
    let applied = AtomicU64::new(0);
    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(|request: &DirectRequest| {
                    assert!(matches!(request, DirectRequest::Put { .. }));
                    applied.fetch_add(1, Ordering::Relaxed);
                    stopped.store(true, Ordering::Release);
                    Ok(())
                }),
                &stopped,
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        start_direct(&client, direct::HELLO);
        put(&client, "file", b"content");
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::ConnectionAborted
        );
    });
    assert_eq!(applied.load(Ordering::Relaxed), 1);
    let (started, finished) = pair(&records);
    assert_eq!(started["protocol"], "direct");
    assert_eq!(started["operation"], "put");
    assert_eq!(finished["outcome"], "succeeded");
    assert_eq!(finished["delivery"], "disconnected");

    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(unused_direct),
                &AtomicBool::new(false),
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        start_direct(&client, direct::HELLO);
        let mut header = codec::Writer(vec![4]);
        header.bytes(b"interrupted", 4096).unwrap();
        header.flag(false);
        frame::write_frame(&client, &header.0, deadline()).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
    });
    let (_, interrupted) = pair(&records);
    assert_eq!(interrupted["outcome"], "not_run");
    assert_eq!(interrupted["delivery"], "disconnected");
}

#[test]
fn spec_trace_001_redaction() {
    let (audit, records) = captured(13, false);
    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(unused_direct),
                &AtomicBool::new(false),
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        start_direct(&client, direct::HELLO);
        put(&client, "../private_path", b"private_payload");
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    });
    let (started, finished) = pair(&records);
    assert_eq!(started["operation"], "put");
    assert_eq!(finished["delivery"], "invalid");
    for event in [started, finished] {
        let encoded = event.to_string();
        assert!(!encoded.contains("private_path"));
        assert!(!encoded.contains("private_payload"));
    }

    let (client, peer) = UnixStream::pair().unwrap();
    thread::scope(|workers| {
        let worker = workers.spawn(|| {
            server::serve_session(
                &peer,
                &Peer(|request: &DirectRequest| {
                    assert!(matches!(request, DirectRequest::Search { .. }));
                    Err(Fault::Missing)
                }),
                &AtomicBool::new(false),
                TIMEOUT,
                Some(audit.session().unwrap()),
            )
        });
        start_direct(&client, direct::HELLO);
        let mut header = codec::Writer(vec![3]);
        header.bytes(b"private_query", 4096).unwrap();
        header.length(0, 1).unwrap();
        frame::write_frame(&client, &header.0, deadline()).unwrap();
        assert_eq!(frame::read_frame(&client, deadline()).unwrap()[0], 129);
        worker.join().unwrap().unwrap();
    });
    let (started, finished) = pair(&records);
    assert_eq!(started["operation"], "search");
    assert_eq!(finished["fault"], "missing");
    for event in [started, finished] {
        assert!(!event.to_string().contains("private_query"));
    }

    let error = io::Error::other("private_error_text");
    audit
        .session()
        .unwrap()
        .start_mount(&Request::Stat)
        .unwrap()
        .finish(None, Err(&error));
    let finished = receive(&records);
    assert_eq!(finished["event"], "scoped_request_finished");
    assert_eq!(finished["delivery"], "io");
    assert!(!finished.to_string().contains("private_error_text"));
}

#[test]
fn overflow_is_reported_when_the_sink_recovers() {
    let (entered, blocked) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let (send, records) = mpsc::channel();
    let mut first = true;
    let (audit, drained) = Audit::new(
        scope(false),
        source(21),
        Box::new(move |bytes| {
            if first {
                first = false;
                entered.send(()).unwrap();
                wait.recv_timeout(TIMEOUT).unwrap();
            }
            send.send(serde_json::from_slice(bytes).unwrap()).unwrap();
            Ok(())
        }),
    )
    .unwrap();

    audit.publication_failed(Fault::Io, PublicationPhase::Background);
    blocked.recv_timeout(TIMEOUT).unwrap();
    let overflow = 7;
    for _ in 0..QUEUE_CAPACITY + overflow {
        audit.publication_failed(Fault::Busy, PublicationPhase::Background);
    }
    release.send(()).unwrap();
    drop(audit);
    drained.recv_timeout(TIMEOUT).unwrap();

    let first = receive(&records);
    assert_eq!(first["fault"], "io");
    assert_eq!(first["dropped_events"], 0);
    let recovered = receive(&records);
    assert_eq!(recovered["fault"], "busy");
    assert_eq!(recovered["dropped_events"], overflow);
    for _ in 1..QUEUE_CAPACITY {
        assert_eq!(receive(&records)["dropped_events"], 0);
    }
    assert!(matches!(
        records.recv_timeout(TIMEOUT),
        Err(mpsc::RecvTimeoutError::Disconnected)
    ));
}

#[test]
fn spec_trace_001_volume() {
    let read_only = Access {
        read: true,
        write: false,
        truncate: false,
    };
    let routine = [
        Request::Lookup {
            parent: 1,
            name: "file".into(),
        },
        Request::Browse(
            BrowseWindow::Short,
            Box::new(Request::Lookup {
                parent: 1,
                name: "file".into(),
            }),
        ),
        Request::Attr {
            ino: 2,
            handle: Some(3),
        },
        Request::Read {
            ino: 2,
            handle: 3,
            offset: 0,
            size: 4,
            known: None,
            delegate: false,
        },
        Request::Open {
            ino: 2,
            access: read_only,
        },
        Request::Close { ino: 2, handle: 3 },
        Request::Forget { ino: 2, count: 1 },
        Request::OpenDir { ino: 1 },
        Request::ReadDir {
            ino: 1,
            handle: 4,
            offset: 0,
        },
        Request::Stat,
        Request::YieldRead,
    ];
    let retained = [
        (
            Request::Open {
                ino: 2,
                access: Access {
                    write: true,
                    ..read_only
                },
            },
            "open",
        ),
        (
            Request::Open {
                ino: 2,
                access: Access {
                    truncate: true,
                    ..read_only
                },
            },
            "open",
        ),
        (
            Request::Write {
                ino: 2,
                handle: 3,
                offset: 0,
                data: vec![1],
                append: false,
                sync: false,
            },
            "write",
        ),
        (
            Request::Lock {
                ino: 2,
                handle: 3,
                lock: Lock::Exclusive,
            },
            "lock",
        ),
        (Request::Sync { ino: 2, handle: 3 }, "sync"),
    ];

    for full in [false, true] {
        let (audit, records) = captured(24, full);
        let session = audit.session().unwrap();
        for request in &routine {
            session
                .start_mount(request)
                .unwrap()
                .finish(Some(Ok(())), Ok(()));
        }
        for (request, _) in &retained {
            session
                .start_mount(request)
                .unwrap()
                .finish(Some(Ok(())), Ok(()));
        }
        session
            .start_mount(&Request::Stat)
            .unwrap()
            .finish(Some(Err(Fault::Denied)), Ok(()));
        let lost = io::Error::from(ErrorKind::BrokenPipe);
        session
            .start_mount(&Request::Stat)
            .unwrap()
            .finish(Some(Ok(())), Err(&lost));
        session
            .start(Protocol::Direct, "cat")
            .unwrap()
            .finish(Some(Ok(())), Ok(()));
        drop(audit);

        if full {
            for (index, _) in routine.iter().enumerate() {
                let (start, finish) = pair(&records);
                assert_eq!(start["request"], index + 1);
                assert_eq!(finish["outcome"], "succeeded");
            }
        }
        let mut next = routine.len() + 1;
        for (_, operation) in &retained {
            let (start, finish) = pair(&records);
            assert_eq!(start["request"], next);
            assert_eq!(start["operation"], *operation);
            assert_eq!(finish["outcome"], "succeeded");
            next += 1;
        }
        for (outcome, delivery) in [("fault", "delivered"), ("succeeded", "disconnected")] {
            if full {
                let start = receive(&records);
                assert_eq!(start["event"], "scoped_request_started");
                assert_eq!(start["request"], next);
            }
            let finish = receive(&records);
            assert_eq!(finish["event"], "scoped_request_finished");
            assert_eq!(finish["request"], next);
            assert_eq!(finish["session"], 1);
            assert_eq!(finish["scope"]["tenant"], "tenant-a");
            assert_eq!(finish["protocol"], "mount");
            assert_eq!(finish["operation"], "stat");
            assert_eq!(finish["outcome"], outcome);
            assert_eq!(finish["delivery"], delivery);
            assert!(
                finish["request_id"]
                    .as_str()
                    .unwrap()
                    .ends_with(&format!("-{next}"))
            );
            next += 1;
        }
        let (start, finish) = pair(&records);
        assert_eq!(start["request"], next);
        assert_eq!(start["protocol"], "direct");
        assert_eq!(finish["outcome"], "succeeded");
        assert!(matches!(
            records.recv_timeout(TIMEOUT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }
}

#[test]
fn handle_batch_audit_records_each_operation_and_fault() {
    for trace_all in [false, true] {
        let (audit, records) = captured(25, trace_all);
        let session = audit.session().unwrap();
        let request = Request::Browse(
            BrowseWindow::Short,
            Box::new(Request::HandleBatch(vec![
                HandleOperation::Open { ino: 2 },
                HandleOperation::Close { ino: 3, handle: 4 },
            ])),
        );
        let attr = Attr {
            ino: 2,
            kind: Kind::File,
            size: 0,
            executable: false,
            linked: true,
            generation: 1,
        };
        let reply = Ok(Response::Browsed {
            window: BrowseWindow::Short,
            epoch: 1,
            delegated: false,
            reply: Box::new(Response::Handles(vec![
                Ok(Response::Opened { attr, handle: 5 }),
                Err(Fault::BadHandle),
            ])),
        });
        session
            .start_mount_request(&request)
            .unwrap()
            .finish(Some(&reply), Ok(()));
        drop(audit);

        if trace_all {
            let open = receive(&records);
            let close = receive(&records);
            let finished = receive(&records);
            assert_eq!(open["operation"], "open");
            assert_eq!(close["operation"], "close");
            assert_eq!(finished["request_id"], open["request_id"]);
            assert_eq!(finished["outcome"], "succeeded");
            assert_ne!(close["request_id"], open["request_id"]);
        }
        let finished = receive(&records);
        assert_eq!(finished["operation"], "close");
        assert_eq!(finished["outcome"], "fault");
        assert_eq!(finished["fault"], "bad_handle");
        assert_eq!(finished["delivery"], "delivered");
        assert!(records.recv_timeout(TIMEOUT).is_err());
    }
}

#[test]
fn spec_browse_004_audit() {
    let (audit, records) = captured(26, false);
    let session = audit.session().unwrap();
    let window = BrowseWindow::Short;
    let request = Request::Browse(
        window,
        Box::new(Request::Lookup {
            parent: 1,
            name: "private_child".into(),
        }),
    );
    let reply = Ok(Response::Browsed {
        window,
        epoch: 1,
        delegated: true,
        reply: Box::new(Response::MissingChild),
    });
    let lost = io::Error::from(io::ErrorKind::BrokenPipe);
    for (delivery, expected) in [(Ok(()), "delivered"), (Err(&lost), "disconnected")] {
        session
            .start_mount_request(&request)
            .unwrap()
            .finish(Some(&reply), delivery);
        let finished = receive(&records);
        assert_eq!(finished["operation"], "lookup");
        assert_eq!(finished["outcome"], "fault");
        assert_eq!(finished["fault"], "missing");
        assert_eq!(finished["delivery"], expected);
        assert!(!finished.to_string().contains("private_child"));
    }
}
