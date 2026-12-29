use std::{
    io::Write,
    process::ExitCode,
    sync::{Mutex, atomic::AtomicU64},
};

use nessa_storage_project::{
    Journal, Pending, Publish, Snapshot, Span, Store, Workspace,
    coordinated::{ROOT, Request},
};
use serde_json::Value;

use super::{
    super::tests::{FakeClock, Fixture},
    *,
};

const TIMEOUT: Duration = Duration::from_secs(3);

struct RetryStorage {
    snapshot: Mutex<Snapshot>,
    attempts: AtomicU64,
    attempted: mpsc::Sender<u64>,
}

impl Store for RetryStorage {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self.snapshot.lock().unwrap().clone())
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        let latest = self.latest()?;
        Ok((latest.revision == revision).then_some(latest))
    }

    fn publish(&self, snapshot: &Snapshot) -> io::Result<Publish> {
        let attempt = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;
        self.attempted.send(attempt).unwrap();
        if attempt == 1 {
            return Err(io::Error::other("private_provider_key"));
        }
        *self.snapshot.lock().unwrap() = snapshot.clone();
        Ok(Publish::Created(snapshot.clone()))
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected payload read")
    }
}

impl Journal for RetryStorage {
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

#[test]
fn scoped_publication_retries_and_joins_while_sink_is_blocked() {
    let (attempted, attempts) = mpsc::channel();
    let storage = Arc::new(RetryStorage {
        snapshot: Mutex::new(Snapshot::empty()),
        attempts: AtomicU64::new(0),
        attempted,
    });
    let workspace = Workspace::open(storage.clone(), storage.clone(), "test".into()).unwrap();
    let coordinator =
        Arc::new(Coordinator::new(workspace, Arc::new(FakeClock::default())).unwrap());
    assert!(matches!(
        coordinator.connect().unwrap().call(&Request::Mkdir {
            parent: ROOT,
            name: "private_path".into(),
        }),
        Ok(Response::Attr(_))
    ));

    let (send, events) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let (audit, drained) = Audit::new(
        ServiceScope {
            tenant: "tenant-a".into(),
            project: "project-a".into(),
            fork: None,
            base: None,
            trace_mount_reads: false,
        },
        audit::SystemSource::new(),
        Box::new(move |bytes| {
            send.send(serde_json::from_slice::<Value>(bytes).unwrap())
                .unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
            Err(ErrorKind::BrokenPipe.into())
        }),
    )
    .unwrap();

    let stopped = AtomicBool::new(false);
    thread::scope(|scope| {
        let (stop, publication_stopped) = mpsc::channel();
        let publisher =
            scope.spawn(|| publish(&coordinator, &stopped, publication_stopped, Some(&audit)));
        assert_eq!(attempts.recv_timeout(TIMEOUT).unwrap(), 1);
        let event = events.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(event["event"], "scoped_publication_failed");
        assert_eq!(event["scope"]["tenant"], "tenant-a");
        assert_eq!(event["scope"]["project"], "project-a");
        assert_eq!(event["fault"], "io");
        assert_eq!(event["phase"], "background");
        assert!(event.get("request_id").is_none());
        assert!(!event.to_string().contains("private_provider_key"));
        assert!(!event.to_string().contains("private_path"));

        assert_eq!(attempts.recv_timeout(TIMEOUT).unwrap(), 2);
        stop.send(()).unwrap();
        publisher.join().unwrap().unwrap();
    });
    assert_eq!(storage.latest().unwrap().revision, 1);
    release.send(()).unwrap();
    drop(audit);
    drained.recv_timeout(TIMEOUT).unwrap();
}

#[test]
fn scoped_shutdown_failure_exits_without_writing_to_stderr() {
    struct NoStderr;

    impl Write for NoStderr {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            panic!("scoped exit attempted a synchronous stderr write")
        }

        fn flush(&mut self) -> io::Result<()> {
            panic!("scoped exit attempted a synchronous stderr flush")
        }
    }

    let fixture = Fixture::private();
    let bound = BoundSocket::bind(&fixture.0.join("rpc")).unwrap();
    let (attempted, attempts) = mpsc::channel();
    let storage = Arc::new(RetryStorage {
        snapshot: Mutex::new(Snapshot::empty()),
        attempts: AtomicU64::new(0),
        attempted,
    });
    let workspace = Workspace::open(storage.clone(), storage, "test".into()).unwrap();
    let coordinator =
        Arc::new(Coordinator::new(workspace, Arc::new(FakeClock::default())).unwrap());
    assert!(matches!(
        coordinator.connect().unwrap().call(&Request::Mkdir {
            parent: ROOT,
            name: "private_path".into(),
        }),
        Ok(Response::Attr(_))
    ));

    let (send, events) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let mut first = true;
    let (audit, drained) = Audit::new(
        ServiceScope {
            tenant: "tenant-a".into(),
            project: "project-a".into(),
            fork: None,
            base: None,
            trace_mount_reads: false,
        },
        audit::SystemSource::new(),
        Box::new(move |bytes| {
            send.send(serde_json::from_slice::<Value>(bytes).unwrap())
                .unwrap();
            if first {
                first = false;
                wait.recv_timeout(TIMEOUT).unwrap();
            }
            Ok(())
        }),
    )
    .unwrap();

    let stopped = AtomicBool::new(true);
    let result = serve_listener(&bound.listener, &coordinator, &stopped, Some(&audit));
    assert_eq!(attempts.recv_timeout(TIMEOUT).unwrap(), 1);
    let event = events.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(event["event"], "scoped_publication_failed");
    assert_eq!(event["phase"], "shutdown");
    assert_eq!(event["fault"], "io");
    assert!(!event.to_string().contains("private_provider_key"));
    assert_eq!(
        crate::project::exit(result, &mut NoStderr),
        ExitCode::FAILURE
    );

    release.send(()).unwrap();
    let event = events.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(event["event"], "scoped_server_failed");
    assert_eq!(event["error"], "io");
    assert!(!event.to_string().contains("private_provider_key"));
    drop(audit);
    drained.recv_timeout(TIMEOUT).unwrap();

    let mut stderr = Vec::new();
    assert_eq!(
        crate::project::exit(Err(io::Error::other("startup refused")), &mut stderr),
        ExitCode::FAILURE
    );
    assert_eq!(stderr, b"nessa-storage: startup refused\n");
}
