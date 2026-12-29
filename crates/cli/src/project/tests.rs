use std::{cell::RefCell, collections::BTreeMap, sync::Mutex};

use nessa_storage_project::coordinated::{Fault, MAX_SERVER_WINDOW};
use nessa_storage_project::{
    CHUNK_BYTES, IndexPublish, Pending, ProjectIndex, ProjectRoot, Publish, Snapshot, Span, Tree,
    chunks_blob, digest, local_blob,
};
use serde_json::json;

use super::*;
use crate::{Cli, Command, Parser};

mod forks;
mod scope;

const URI: &str = "s3://bucket/my-project";
const PATH: &str = "src/data.bin";
const DATA: [u8; 4] = [0, 255, b'\n', 0];

const OWNER_ID: [u8; 32] = [42; 32];
const SOCKET: &str = "/private/project.sock";
const JOURNAL: &str = "/private/work.pending";

const MOUNT_ARGS: &[&str] = &[
    "mount",
    URI,
    "/mount",
    "--agent",
    "alice",
    "--journal",
    JOURNAL,
];

const SERVE_ARGS: &[&str] = &[
    "serve",
    URI,
    SOCKET,
    "--agent",
    "alice",
    "--journal",
    JOURNAL,
];

#[derive(Clone, Debug, PartialEq, Eq)]
enum Request {
    ValidateScopeSocket(PathBuf),
    Bind(PathBuf),
    DropListener(PathBuf),
    OpenCoordinatorJournal(ObjectLocation, PathBuf, PathBuf),
    OpenFork(Fork),
    Claim(Option<[u8; 32]>),
    Serve(PathBuf),
    ServeScoped(PathBuf, String, String, Option<String>, Option<u64>, bool),
    Attach(PathBuf, PathBuf, bool, u32, CoordinatedWorkers),
    MountSnapshot(PathBuf, u64),
    Wait(Duration),
    Latest,
    Revision(u64),
    OpenIndex(Option<u64>),
    Lookup(u64, String),
    Read(Span),
    Write(usize),
    Flush,
}

#[derive(Default)]
struct ProjectStore {
    snapshots: BTreeMap<u64, Snapshot>,
    payloads: BTreeMap<Span, Arc<[u8]>>,
    requests: Mutex<Vec<Request>>,
    refuse_claim: bool,
}

impl Store for ProjectStore {
    fn claim(&self, owner_id: Option<[u8; 32]>) -> io::Result<()> {
        self.requests.lock().unwrap().push(Request::Claim(owner_id));
        if self.refuse_claim {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(())
    }

    fn latest(&self) -> io::Result<Snapshot> {
        self.requests.lock().unwrap().push(Request::Latest);
        Ok(self
            .snapshots
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, snapshot)| snapshot.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        self.requests
            .lock()
            .unwrap()
            .push(Request::Revision(revision));
        Ok(self.snapshots.get(&revision).cloned())
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish")
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.requests.lock().unwrap().push(Request::Read(span));
        self.payloads
            .get(&span)
            .cloned()
            .ok_or_else(|| ErrorKind::NotFound.into())
    }
}

struct PagedStore(Arc<ProjectStore>);

impl Store for PagedStore {
    fn latest(&self) -> io::Result<Snapshot> {
        panic!("unexpected full tree load")
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        panic!("unexpected full tree load")
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        self.0
            .requests
            .lock()
            .unwrap()
            .push(Request::OpenIndex(revision));
        let snapshot = match revision {
            Some(revision) => self.0.snapshots.get_key_value(&revision),
            None => self.0.snapshots.last_key_value(),
        };
        Ok(match snapshot {
            Some((&revision, _)) => Some(ProjectRoot::Paged(Arc::new(PagedIndex {
                store: self.0.clone(),
                revision,
            }))),
            None if revision.is_none() => Some(ProjectRoot::Flat(Snapshot::empty())),
            None => None,
        })
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish")
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.0.read(span)
    }
}

struct PagedIndex {
    store: Arc<ProjectStore>,
    revision: u64,
}

impl ProjectIndex for PagedIndex {
    fn revision(&self) -> u64 {
        self.revision
    }

    fn author(&self) -> &str {
        &self.store.snapshots[&self.revision].author
    }

    fn fingerprint(&self) -> [u8; 32] {
        panic!("unexpected fingerprint")
    }

    fn len(&self) -> usize {
        self.store.snapshots[&self.revision].tree.len()
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::Lookup(self.revision, path.into()));
        Ok(self.store.snapshots[&self.revision].tree.get(path).cloned())
    }

    fn scan(&self, _: &str, _: usize) -> io::Result<Tree> {
        panic!("unexpected page scan")
    }

    fn publish(&self, _: &Tree, _: &Snapshot) -> io::Result<IndexPublish> {
        panic!("unexpected publish")
    }

    fn matches(&self, _: &Tree, _: &Snapshot, _: &ProjectRoot) -> io::Result<bool> {
        panic!("unexpected publication check")
    }
}

struct RecordingOutput<'a> {
    requests: &'a Mutex<Vec<Request>>,
    bytes: Vec<u8>,
}

impl Write for RecordingOutput<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.requests
            .lock()
            .unwrap()
            .push(Request::Write(bytes.len()));
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.requests.lock().unwrap().push(Request::Flush);
        Ok(())
    }
}

struct TestJournal {
    refuse_recovery: bool,
}

impl Journal for TestJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        if self.refuse_recovery {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        panic!("unexpected journal save")
    }

    fn clear(&self) -> io::Result<()> {
        panic!("unexpected journal clear")
    }
}

struct FakeClock {
    store: Arc<ProjectStore>,
    elapsed: Mutex<Duration>,
    refuse_wait: bool,
}

impl LeaseClock for FakeClock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(*self.elapsed.lock().unwrap())
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::Wait(delay));
        if self.refuse_wait {
            return Err(Fault::Io);
        }
        *self.elapsed.lock().unwrap() += delay;
        Ok(())
    }
}

#[derive(Default)]
struct Fixture {
    store: Arc<ProjectStore>,
    store_locations: RefCell<Vec<ObjectLocation>>,
    store_budgets: RefCell<Vec<ProjectCacheBudget>>,
    journal_attempts: RefCell<Vec<(ObjectLocation, String, PathBuf, PathBuf)>>,
    mount_attempts: RefCell<Vec<(PathBuf, u64, MountOptions)>>,
    refuse_journal: bool,
    open_store_error: Option<ErrorKind>,
    mount_error: Option<ErrorKind>,
    refuse_recovery: bool,
    missing_fork_base: bool,
    refuse_bind: bool,
    refuse_snapshot: bool,
    refuse_wait: bool,
    paged: bool,
}

impl Effects for Fixture {
    fn open_store(
        &self,
        location: &ProjectLocation,
        budget: ProjectCacheBudget,
    ) -> io::Result<Arc<dyn Store>> {
        self.store_budgets.borrow_mut().push(budget);
        match location {
            ProjectLocation::Main(location) => {
                self.store_locations.borrow_mut().push(location.clone());
            }
            ProjectLocation::Fork(fork) => {
                self.store
                    .requests
                    .lock()
                    .unwrap()
                    .push(Request::OpenFork(fork.clone()));
                if self.missing_fork_base {
                    return Err(ErrorKind::NotFound.into());
                }
            }
        }
        if let Some(kind) = self.open_store_error {
            return Err(kind.into());
        }
        if self.paged {
            Ok(Arc::new(PagedStore(self.store.clone())))
        } else {
            Ok(self.store.clone())
        }
    }

    fn open_journal(
        &self,
        location: &ObjectLocation,
        agent: &str,
        mountpoint: &Path,
        journal: &Path,
    ) -> io::Result<(Arc<dyn Journal>, PathBuf)> {
        self.journal_attempts.borrow_mut().push((
            location.clone(),
            agent.to_owned(),
            mountpoint.to_owned(),
            journal.to_owned(),
        ));
        if self.refuse_journal {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "journal unavailable",
            ));
        }
        Ok((
            Arc::new(TestJournal {
                refuse_recovery: self.refuse_recovery,
            }),
            mountpoint.to_owned(),
        ))
    }

    fn open_coordinator_journal(
        &self,
        location: &ObjectLocation,
        journal: &Path,
        socket: &Path,
    ) -> io::Result<(Arc<dyn Journal>, [u8; 32])> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::OpenCoordinatorJournal(
                location.clone(),
                journal.into(),
                socket.into(),
            ));
        if self.refuse_journal {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok((
            Arc::new(TestJournal {
                refuse_recovery: self.refuse_recovery,
            }),
            OWNER_ID,
        ))
    }

    fn mount(
        &self,
        workspace: Arc<Workspace>,
        mountpoint: &Path,
        options: MountOptions,
    ) -> io::Result<()> {
        self.mount_attempts.borrow_mut().push((
            mountpoint.to_owned(),
            workspace.revision(),
            options,
        ));
        self.mount_error.map_or(Ok(()), |kind| Err(kind.into()))
    }

    fn mount_snapshot(&self, published: PublishedView, mountpoint: &Path) -> io::Result<()> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::MountSnapshot(
                mountpoint.into(),
                published.revision(),
            ));
        if self.refuse_snapshot {
            return Err(ErrorKind::DirectoryNotEmpty.into());
        }
        Ok(())
    }

    fn validate_scope_socket(&self, socket: &Path) -> io::Result<()> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::ValidateScopeSocket(socket.into()));
        Ok(())
    }

    fn bind(&self, socket: &Path) -> io::Result<Box<dyn Listener>> {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::Bind(socket.into()));
        if self.refuse_bind {
            return Err(ErrorKind::AddrInUse.into());
        }
        Ok(Box::new(TestListener {
            socket: socket.into(),
            store: Arc::clone(&self.store),
        }))
    }

    fn server_clock(&self) -> Arc<dyn LeaseClock> {
        Arc::new(FakeClock {
            store: Arc::clone(&self.store),
            elapsed: Mutex::default(),
            refuse_wait: self.refuse_wait,
        })
    }

    #[cfg(target_os = "linux")]
    fn client_clock(&self) -> Arc<dyn LeaseClock> {
        self.server_clock()
    }

    fn attach(
        &self,
        socket: &Path,
        mountpoint: &Path,
        clock: Option<Arc<dyn LeaseClock>>,
        cache_mib: u32,
        workers: CoordinatedWorkers,
    ) -> io::Result<()> {
        self.store.requests.lock().unwrap().push(Request::Attach(
            socket.into(),
            mountpoint.into(),
            clock.is_some(),
            cache_mib,
            workers,
        ));
        Ok(())
    }
}

struct TestListener {
    socket: PathBuf,
    store: Arc<ProjectStore>,
}

impl Listener for TestListener {
    fn serve(
        self: Box<Self>,
        _: Arc<Coordinator>,
        scope: Option<link::ServiceScope>,
    ) -> io::Result<()> {
        let request = match scope {
            None => Request::Serve(self.socket.clone()),
            Some(scope) => Request::ServeScoped(
                self.socket.clone(),
                scope.tenant,
                scope.project,
                scope.fork,
                scope.base,
                scope.trace_mount_reads,
            ),
        };
        self.store.requests.lock().unwrap().push(request);
        Ok(())
    }
}

impl Drop for TestListener {
    fn drop(&mut self) {
        self.store
            .requests
            .lock()
            .unwrap()
            .push(Request::DropListener(self.socket.clone()));
    }
}

impl Fixture {
    fn with_history() -> Self {
        Self {
            store: Arc::new(ProjectStore {
                snapshots: BTreeMap::from([
                    (1, file_snapshot(1, "alice", Blob::Stored(file_span()))),
                    (
                        2,
                        Snapshot {
                            revision: 2,
                            author: "bob".into(),
                            tree: BTreeMap::new(),
                        },
                    ),
                ]),
                payloads: BTreeMap::from([(file_span(), Arc::from(DATA))]),
                ..ProjectStore::default()
            }),
            ..Self::default()
        }
    }

    fn with_chunked_file() -> (Self, [Span; 4], [Vec<u8>; 4]) {
        let payloads = [
            vec![255; CHUNK_BYTES],
            vec![0; CHUNK_BYTES],
            DATA.to_vec(),
            vec![b'\n'],
        ];
        let spans = [
            span(1, CHUNK_BYTES as u64, &payloads[0]),
            span(1, 0, &payloads[1]),
            span(2, 0, &payloads[2]),
            span(3, 0, &payloads[3]),
        ];
        let snapshot = |revision, tail| {
            let pieces = vec![
                Blob::Stored(spans[0]),
                Blob::Stored(spans[1]),
                Blob::Stored(tail),
            ];
            file_snapshot(revision, "alice", chunks_blob(pieces).unwrap())
        };
        let fixture = Self {
            store: Arc::new(ProjectStore {
                snapshots: BTreeMap::from([(2, snapshot(2, spans[2])), (3, snapshot(3, spans[3]))]),
                payloads: spans
                    .into_iter()
                    .zip(payloads.iter().map(|data| Arc::from(data.as_slice())))
                    .collect(),
                ..ProjectStore::default()
            }),
            ..Self::default()
        };
        (fixture, spans, payloads)
    }

    fn execute(&self, args: &[&str], stdout: &mut dyn Write) -> io::Result<()> {
        let Command::Project { command } = parse(args).unwrap().command else {
            panic!("expected a project command");
        };
        execute(command, self, stdout)
    }

    fn run(&self, args: &[&str]) -> (io::Result<()>, Vec<u8>) {
        let mut stdout = Vec::new();
        (self.execute(args, &mut stdout), stdout)
    }

    fn recording_stdout(&self) -> RecordingOutput<'_> {
        RecordingOutput {
            requests: &self.store.requests,
            bytes: Vec::new(),
        }
    }

    fn assert_no_effects(&self) {
        assert!(self.store.requests.lock().unwrap().is_empty());
        assert!(self.store_locations.borrow().is_empty());
        assert!(self.store_budgets.borrow().is_empty());
        assert!(self.journal_attempts.borrow().is_empty());
        assert!(self.mount_attempts.borrow().is_empty());
    }
}

fn file_snapshot(revision: u64, author: &str, blob: Blob) -> Snapshot {
    Snapshot {
        revision,
        author: author.into(),
        tree: BTreeMap::from([
            ("src".into(), Entry::Directory),
            (
                PATH.into(),
                Entry::File {
                    blob,
                    executable: false,
                },
            ),
        ]),
    }
}

fn file_span() -> Span {
    span(1, 0, &DATA)
}

fn span(revision: u64, offset: u64, data: &[u8]) -> Span {
    Span {
        revision,
        offset,
        size: data.len() as u64,
        digest: digest(data),
    }
}

fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(
        ["nessa-storage", "project"]
            .into_iter()
            .chain(args.iter().copied()),
    )
}

#[test]
fn spec_lazy_007_log() {
    let fixture = Fixture {
        paged: true,
        ..Fixture::with_history()
    };

    let (result, stdout) = fixture.run(&["log", URI]);
    result.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&stdout).unwrap(),
        json!([{"revision": 2, "author": "bob"}, {"revision": 1, "author": "alice"}]),
    );
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::OpenIndex(None), Request::OpenIndex(Some(1))]
    );
}

#[test]
fn spec_lazy_007_cat() {
    let fixture = Fixture {
        paged: true,
        ..Fixture::with_history()
    };

    let (result, stdout) = fixture.run(&["cat", URI, PATH]);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
    assert!(stdout.is_empty());

    let (result, stdout) = fixture.run(&["cat", URI, PATH, "--revision", "1"]);
    result.unwrap();
    assert_eq!(stdout, DATA);
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenIndex(None),
            Request::Lookup(2, "src".into()),
            Request::OpenIndex(Some(1)),
            Request::Lookup(1, "src".into()),
            Request::Lookup(1, PATH.into()),
            Request::Read(file_span()),
        ]
    );
}

#[test]
fn project_log_respects_limit_and_reads_latest_first() {
    let fixture = Fixture::with_history();
    let (result, stdout) = fixture.run(&["log", URI, "--limit", "1"]);
    result.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&stdout).unwrap(),
        json!([{"revision": 2, "author": "bob"}]),
    );
    assert_eq!(*fixture.store.requests.lock().unwrap(), [Request::Latest]);

    let fixture = Fixture::with_history();
    let (result, stdout) = fixture.run(&["log", URI]);
    result.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&stdout).unwrap(),
        json!([{"revision": 2, "author": "bob"}, {"revision": 1, "author": "alice"}]),
    );
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Latest, Request::Revision(1)]
    );
    assert_eq!(*fixture.store_locations.borrow(), [URI.parse().unwrap()]);
}

#[test]
fn project_log_has_an_empty_json_array_before_first_revision_or_with_zero_limit() {
    let fixture = Fixture::default();
    let (result, stdout) = fixture.run(&["log", URI]);
    result.unwrap();
    assert_eq!(stdout, b"[]\n");
    assert_eq!(*fixture.store.requests.lock().unwrap(), [Request::Latest]);

    let fixture = Fixture::with_history();
    let (result, stdout) = fixture.run(&["log", URI, "--limit", "0"]);
    result.unwrap();
    assert_eq!(stdout, b"[]\n");
    fixture.assert_no_effects();
}

#[test]
fn project_cat_reads_historical_binary_data() {
    let fixture = Fixture::with_history();
    let (result, stdout) = fixture.run(&["cat", URI, PATH, "--revision", "1"]);
    result.unwrap();
    assert_eq!(stdout, DATA);
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Revision(1), Request::Read(file_span())]
    );
}

#[test]
fn project_cat_streams_latest_and_historical_chunks_in_file_order() {
    for (args, lookup, tail) in [
        (vec!["cat", URI, PATH], Request::Latest, 3),
        (
            vec!["cat", URI, PATH, "--revision", "2"],
            Request::Revision(2),
            2,
        ),
    ] {
        let (fixture, spans, payloads) = Fixture::with_chunked_file();
        let mut stdout = fixture.recording_stdout();
        fixture.execute(&args, &mut stdout).unwrap();
        assert_eq!(
            stdout.bytes,
            [payloads[0].as_slice(), &payloads[1], &payloads[tail]].concat(),
        );
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [
                lookup,
                Request::Read(spans[0]),
                Request::Write(CHUNK_BYTES),
                Request::Read(spans[1]),
                Request::Write(CHUNK_BYTES),
                Request::Read(spans[tail]),
                Request::Write(payloads[tail].len()),
                Request::Flush,
            ],
        );
    }
}

#[test]
fn project_cat_stops_streaming_after_a_short_chunk() {
    let (mut fixture, spans, payloads) = Fixture::with_chunked_file();
    Arc::get_mut(&mut fixture.store)
        .unwrap()
        .payloads
        .insert(spans[1], Arc::from([0]));
    let mut stdout = fixture.recording_stdout();
    let error = fixture
        .execute(&["cat", URI, PATH], &mut stdout)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    assert_eq!(stdout.bytes, payloads[0]);
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::Latest,
            Request::Read(spans[0]),
            Request::Write(CHUNK_BYTES),
            Request::Read(spans[1]),
        ],
    );
}

#[test]
fn project_cat_verifies_empty_stored_files() {
    let empty = span(1, 0, &[]);
    let corrupt = Span {
        digest: digest(&DATA),
        ..empty
    };
    for (span, response, expected_error) in [
        (empty, Some(&[][..]), None),
        (empty, None, Some(ErrorKind::NotFound)),
        (corrupt, Some(&[][..]), Some(ErrorKind::InvalidData)),
        (empty, Some(DATA.as_slice()), Some(ErrorKind::InvalidData)),
    ] {
        let fixture = Fixture {
            store: Arc::new(ProjectStore {
                snapshots: BTreeMap::from([(2, file_snapshot(2, "alice", Blob::Stored(span)))]),
                payloads: response
                    .into_iter()
                    .map(|bytes| (span, Arc::from(bytes)))
                    .collect(),
                ..ProjectStore::default()
            }),
            ..Fixture::default()
        };
        let mut stdout = fixture.recording_stdout();
        let result = fixture.execute(&["cat", URI, PATH, "--revision", "2"], &mut stdout);
        assert_eq!(result.err().map(|error| error.kind()), expected_error);
        assert!(stdout.bytes.is_empty());
        let mut requests = vec![Request::Revision(2), Request::Read(span)];
        if expected_error.is_none() {
            requests.push(Request::Flush);
        }
        assert_eq!(*fixture.store.requests.lock().unwrap(), requests);
    }
}

#[test]
fn project_cat_rejects_missing_revisions_and_files_and_directory_paths() {
    let fixture = Fixture::with_history();
    for (args, expected) in [
        (vec!["cat", URI, PATH], ErrorKind::NotFound),
        (
            vec!["cat", URI, PATH, "--revision", "7"],
            ErrorKind::NotFound,
        ),
        (
            vec!["cat", URI, "src", "--revision", "1"],
            ErrorKind::IsADirectory,
        ),
    ] {
        let (result, stdout) = fixture.run(&args);
        assert_eq!(result.unwrap_err().kind(), expected);
        assert!(stdout.is_empty());
    }
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Latest, Request::Revision(7), Request::Revision(1)]
    );
}

#[test]
fn invalid_projects_paths_and_agents_do_not_open_adapters() {
    let fixture = Fixture::default();
    for args in [
        vec!["log", "invalid-uri"],
        vec!["snapshot", "invalid-uri", "/mount", "--revision", "1"],
        vec!["log", "s3://bucket/project/"],
        vec!["log", "s3://bucket/a/../project"],
        vec!["cat", URI, "../data.bin"],
        vec!["serve", URI, SOCKET, "--agent", "..", "--journal", JOURNAL],
        vec![
            "mount",
            URI,
            "/mount",
            "--agent",
            "..",
            "--journal",
            "/outside/work.pending",
        ],
    ] {
        let (result, stdout) = fixture.run(&args);
        assert_eq!(
            result.unwrap_err().kind(),
            ErrorKind::InvalidInput,
            "{args:?}"
        );
        assert!(stdout.is_empty());
    }
    fixture.assert_no_effects();
}

#[test]
fn project_snapshot_requires_an_explicit_positive_revision() {
    assert!(parse(&["snapshot", URI, "/mount"]).is_err());
    assert!(parse(&["snapshot", URI, "/mount", "--revision", "0"]).is_err());
}

#[test]
fn spec_pinned_001_revision() {
    let fixture = Fixture {
        paged: true,
        ..Fixture::with_history()
    };
    let (result, stdout) = fixture.run(&["snapshot", URI, "/mount", "--revision", "1"]);
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(*fixture.store_locations.borrow(), [URI.parse().unwrap()]);
    assert!(fixture.journal_attempts.borrow().is_empty());
    assert!(fixture.mount_attempts.borrow().is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenIndex(Some(1)),
            Request::MountSnapshot("/mount".into(), 1)
        ]
    );
}

#[test]
fn spec_pinned_001_missing() {
    let fixture = Fixture {
        paged: true,
        ..Fixture::with_history()
    };
    let (result, stdout) = fixture.run(&["snapshot", URI, "/mount", "--revision", "7"]);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
    assert!(stdout.is_empty());
    assert!(fixture.journal_attempts.borrow().is_empty());
    assert!(fixture.mount_attempts.borrow().is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::OpenIndex(Some(7))]
    );
}

#[test]
fn project_snapshot_rejects_invalid_roots() {
    for snapshot in [
        file_snapshot(2, "alice", Blob::Stored(file_span())),
        file_snapshot(1, "alice", local_blob(DATA.to_vec())),
    ] {
        let fixture = Fixture {
            store: Arc::new(ProjectStore {
                snapshots: BTreeMap::from([(1, snapshot)]),
                ..ProjectStore::default()
            }),
            ..Fixture::default()
        };
        let (result, stdout) = fixture.run(&["snapshot", URI, "/mount", "--revision", "1"]);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        assert!(stdout.is_empty());
        assert!(fixture.journal_attempts.borrow().is_empty());
        assert!(fixture.mount_attempts.borrow().is_empty());
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [Request::Revision(1)]
        );
    }
}

#[test]
fn spec_pinned_001_refusal() {
    let fixture = Fixture {
        paged: true,
        refuse_snapshot: true,
        ..Fixture::with_history()
    };
    let (result, stdout) = fixture.run(&["snapshot", URI, "/mount", "--revision", "1"]);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::DirectoryNotEmpty);
    assert!(stdout.is_empty());
    assert!(fixture.journal_attempts.borrow().is_empty());
    assert!(fixture.mount_attempts.borrow().is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenIndex(Some(1)),
            Request::MountSnapshot("/mount".into(), 1)
        ]
    );
}

#[test]
fn project_mount_requires_agent_and_journal_and_rejects_short_poll_intervals() {
    assert!(parse(&["mount", URI, "/mount", "--agent", "alice"]).is_err());
    assert!(parse(&["mount", URI, "/mount", "--journal", "/outside/work.pending"]).is_err());
    let args = [
        "mount",
        URI,
        "/mount",
        "--agent",
        "alice",
        "--journal",
        "/outside/work.pending",
    ];
    let mut short = args.to_vec();
    short.extend(["--poll-ms", "9"]);
    assert!(parse(&short).is_err());

    let fixture = Fixture::default();
    let (result, stdout) = fixture.run(&args);
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.journal_attempts.borrow(),
        [(
            URI.parse().unwrap(),
            "alice".into(),
            "/mount".into(),
            "/outside/work.pending".into(),
        )]
    );
    assert_eq!(
        *fixture.mount_attempts.borrow(),
        [(
            "/mount".into(),
            0,
            MountOptions {
                poll: Duration::from_millis(100),
                sync_events: false,
                backend: ProjectMountBackend::Default
            }
        )]
    );
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Latest, Request::Claim(None)]
    );

    let fixture = Fixture::with_history();
    let mut explicit = args.to_vec();
    explicit.extend(["--poll-ms", "10"]);
    let (result, _) = fixture.run(&explicit);
    result.unwrap();
    assert_eq!(
        *fixture.mount_attempts.borrow(),
        [(
            "/mount".into(),
            2,
            MountOptions {
                poll: Duration::from_millis(10),
                sync_events: false,
                backend: ProjectMountBackend::Default
            }
        )]
    );
}

#[test]
fn project_mount_stops_after_a_journal_failure() {
    let fixture = Fixture {
        refuse_journal: true,
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(&[
        "mount",
        URI,
        "/mount",
        "--agent",
        "alice",
        "--journal",
        "/outside/work.pending",
    ]);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert!(stdout.is_empty());
    assert!(fixture.store_locations.borrow().is_empty());
    assert!(fixture.mount_attempts.borrow().is_empty());
}

#[test]
fn project_serve_recovers_waits_and_binds_before_claiming_with_the_journal_owner_id() {
    assert!(parse(&["serve", URI, SOCKET, "--agent", "alice"]).is_err());
    assert!(parse(&["serve", URI, SOCKET, "--journal", JOURNAL]).is_err());

    let fixture = Fixture::default();
    let (result, stdout) = fixture.run(SERVE_ARGS);
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenCoordinatorJournal(URI.parse().unwrap(), JOURNAL.into(), SOCKET.into()),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
            Request::Bind(SOCKET.into()),
            Request::Claim(Some(OWNER_ID)),
            Request::Serve(SOCKET.into()),
            Request::DropListener(SOCKET.into()),
        ]
    );
}

#[test]
fn writable_startup_stops_before_claim_on_recovery_failure() {
    for args in [MOUNT_ARGS, SERVE_ARGS] {
        let fixture = Fixture {
            refuse_recovery: true,
            ..Fixture::default()
        };
        let (result, stdout) = fixture.run(args);
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidData);
        assert!(stdout.is_empty());
        assert_eq!(*fixture.store_locations.borrow(), [URI.parse().unwrap()]);
        let requests = fixture.store.requests.lock().unwrap();
        let expected =
            Request::OpenCoordinatorJournal(URI.parse().unwrap(), JOURNAL.into(), SOCKET.into());
        if args == SERVE_ARGS {
            assert_eq!(requests.as_slice(), &[expected]);
        } else {
            assert!(requests.is_empty());
        }
        assert!(fixture.mount_attempts.borrow().is_empty());
    }
}

#[test]
fn project_serve_stops_before_claim_on_bind_failure() {
    let fixture = Fixture {
        refuse_bind: true,
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(SERVE_ARGS);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::AddrInUse);
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenCoordinatorJournal(URI.parse().unwrap(), JOURNAL.into(), SOCKET.into()),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
            Request::Bind(SOCKET.into()),
        ],
    );
}

#[test]
fn project_serve_stops_before_binding_or_claiming_when_startup_grace_fails() {
    let fixture = Fixture {
        refuse_wait: true,
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(SERVE_ARGS);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::Other);
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenCoordinatorJournal(URI.parse().unwrap(), JOURNAL.into(), SOCKET.into()),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
        ],
    );
}

#[test]
fn project_serve_drops_bound_listener_on_claim_failure() {
    let fixture = Fixture {
        store: Arc::new(ProjectStore {
            refuse_claim: true,
            ..ProjectStore::default()
        }),
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(SERVE_ARGS);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [
            Request::OpenCoordinatorJournal(URI.parse().unwrap(), JOURNAL.into(), SOCKET.into()),
            Request::Latest,
            Request::Wait(MAX_SERVER_WINDOW),
            Request::Bind(SOCKET.into()),
            Request::Claim(Some(OWNER_ID)),
            Request::DropListener(SOCKET.into()),
        ],
    );
}

#[test]
fn project_mount_stops_after_claim_failure() {
    let fixture = Fixture {
        store: Arc::new(ProjectStore {
            refuse_claim: true,
            ..ProjectStore::default()
        }),
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(MOUNT_ARGS);
    assert_eq!(result.unwrap_err().kind(), ErrorKind::PermissionDenied);
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Latest, Request::Claim(None)]
    );
    assert!(fixture.mount_attempts.borrow().is_empty());
}

#[test]
fn spec_budget_001_default() {
    let fixture = Fixture::default();
    fixture.run(MOUNT_ARGS).0.unwrap();
    assert_eq!(fixture.store_budgets.borrow()[0].to_string(), "48");
}

#[test]
fn spec_budget_001_boundaries() {
    for budget in ["0", "1024"] {
        let fixture = Fixture::default();
        fixture
            .run(&[MOUNT_ARGS, &["--cache-mib", budget]].concat())
            .0
            .unwrap();
        assert_eq!(fixture.store_budgets.borrow()[0].to_string(), budget);
    }
}

#[test]
fn spec_budget_001_refusal() {
    for budget in ["-1", "1025", "65536", "1.5", "many"] {
        assert!(parse(&[MOUNT_ARGS, &["--cache-mib", budget]].concat()).is_err());
    }
}

#[test]
fn spec_budget_002_main() {
    let fixture = Fixture::default();
    fixture
        .run(&[MOUNT_ARGS, &["--cache-mib", "81"]].concat())
        .0
        .unwrap();
    assert_eq!(*fixture.store_locations.borrow(), [URI.parse().unwrap()]);
    assert_eq!(fixture.store_budgets.borrow()[0].to_string(), "81");
}

#[test]
fn spec_budget_002_fork() {
    let fixture = Fixture::default();
    fixture
        .run(
            &[
                MOUNT_ARGS,
                &["--fork", "build", "--from", "2", "--cache-mib", "1"],
            ]
            .concat(),
        )
        .0
        .unwrap();
    let opened = Fork::new(&URI.parse().unwrap(), "build", NonZeroU64::new(2).unwrap()).unwrap();
    assert!(
        fixture
            .store
            .requests
            .lock()
            .unwrap()
            .contains(&Request::OpenFork(opened))
    );
    assert_eq!(fixture.store_budgets.borrow()[0].to_string(), "1");
}

#[test]
fn spec_parallel_008_default() {
    let fixture = Fixture::default();
    let (result, stdout) = fixture.run(&["attach", SOCKET, "/mount"]);
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Attach(
            SOCKET.into(),
            "/mount".into(),
            false,
            0,
            CoordinatedWorkers::One
        )],
    );
    assert!(fixture.store_locations.borrow().is_empty());
    assert!(fixture.journal_attempts.borrow().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn project_attach_injects_the_client_clock_when_read_delegations_are_enabled() {
    let fixture = Fixture::default();
    let (result, stdout) = fixture.run(&["attach", SOCKET, "/mount", "--read-delegations"]);
    result.unwrap();
    assert!(stdout.is_empty());
    assert_eq!(
        *fixture.store.requests.lock().unwrap(),
        [Request::Attach(
            SOCKET.into(),
            "/mount".into(),
            true,
            0,
            CoordinatedWorkers::One
        )],
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn project_attach_rejects_read_delegations_on_other_platforms() {
    assert!(parse(&["attach", SOCKET, "/mount", "--read-delegations"]).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn project_attach_passes_the_cache_budget_independently_of_read_delegations() {
    for (args, delegations, budget) in [
        (vec!["--cache-mib", "0"], false, 0),
        (vec!["--cache-mib", "1"], false, 1),
        (
            vec!["--cache-mib", "1024", "--read-delegations"],
            true,
            1024,
        ),
    ] {
        let fixture = Fixture::default();
        let (result, stdout) = fixture.run(&[&["attach", SOCKET, "/mount"][..], &args].concat());
        result.unwrap();
        assert!(stdout.is_empty());
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [Request::Attach(
                SOCKET.into(),
                "/mount".into(),
                delegations,
                budget,
                CoordinatedWorkers::One,
            )],
        );
    }

    for budget in ["-1", "1025", "many"] {
        assert!(parse(&["attach", SOCKET, "/mount", "--cache-mib", budget]).is_err());
    }
}

#[cfg(not(target_os = "linux"))]
#[test]
fn project_attach_rejects_the_cache_budget_on_other_platforms() {
    assert!(parse(&["attach", SOCKET, "/mount", "--cache-mib", "1"]).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn spec_parallel_008_selected() {
    for (flag, workers) in [
        ("1", CoordinatedWorkers::One),
        ("2", CoordinatedWorkers::Two),
        ("4", CoordinatedWorkers::Four),
    ] {
        let fixture = Fixture::default();
        let (result, stdout) = fixture.run(&["attach", SOCKET, "/mount", "--workers", flag]);
        result.unwrap();
        assert!(stdout.is_empty());
        assert_eq!(
            *fixture.store.requests.lock().unwrap(),
            [Request::Attach(
                SOCKET.into(),
                "/mount".into(),
                false,
                0,
                workers
            )],
        );
    }
}

#[test]
fn spec_parallel_008_invalid() {
    #[cfg(target_os = "linux")]
    let invalid = ["0", "3", "5", "-1", "many"];
    #[cfg(not(target_os = "linux"))]
    let invalid = ["1", "2", "4"];

    for workers in invalid {
        assert!(parse(&["attach", SOCKET, "/mount", "--workers", workers]).is_err());
    }
}

#[test]
fn spec_reconnect_001_optional() {
    for (enabled, extra) in [(false, &[][..]), (true, &["--sync-events"][..])] {
        let fixture = Fixture::default();
        let mut args = MOUNT_ARGS.to_vec();
        args.extend_from_slice(extra);
        let (result, stdout) = fixture.run(&args);
        result.unwrap();
        assert!(stdout.is_empty());
        assert_eq!(
            *fixture.mount_attempts.borrow(),
            [(
                "/mount".into(),
                0,
                MountOptions {
                    poll: Duration::from_millis(100),
                    sync_events: enabled,
                    backend: ProjectMountBackend::Default
                }
            )]
        );
    }
    let mut args = SERVE_ARGS.to_vec();
    args.push("--sync-events");
    assert!(Cli::try_parse_from(["nessa-storage", "project"].into_iter().chain(args)).is_err());
}

#[test]
fn spec_reconnect_009_platform() {
    let mut args = MOUNT_ARGS.to_vec();
    args.extend_from_slice(&["--fskit", "--sync-events"]);
    #[cfg(target_os = "macos")]
    {
        let fixture = Fixture::default();
        let (result, stdout) = fixture.run(&args);
        result.unwrap();
        assert!(stdout.is_empty());
        assert_eq!(
            *fixture.mount_attempts.borrow(),
            [(
                "/mount".into(),
                0,
                MountOptions {
                    poll: Duration::from_millis(100),
                    sync_events: true,
                    backend: ProjectMountBackend::FsKit,
                }
            )],
        );
    }
    #[cfg(not(target_os = "macos"))]
    assert!(Cli::try_parse_from(["nessa-storage", "project"].into_iter().chain(args)).is_err());

    let mut args = SERVE_ARGS.to_vec();
    args.push("--fskit");
    assert!(Cli::try_parse_from(["nessa-storage", "project"].into_iter().chain(args)).is_err());
}

#[test]
fn spec_reconnect_006_exit() {
    for session in [None, Some(io::ErrorKind::BrokenPipe.into())] {
        let failure = io::Error::new(
            ErrorKind::PermissionDenied,
            ProjectFinalSyncFailure::new(ErrorKind::PermissionDenied.into(), session),
        );
        let mut stderr = Vec::new();
        assert_eq!(exit(Err(failure), &mut stderr), ExitCode::from(3));
        assert!(
            String::from_utf8(stderr)
                .unwrap()
                .contains("final project sync failed")
        );
    }
    assert_eq!(
        exit(
            Err(io::ErrorKind::ConnectionRefused.into()),
            &mut Vec::new()
        ),
        ExitCode::FAILURE,
    );
}

#[test]
fn spec_reconnect_007_permanent() {
    let mut args = MOUNT_ARGS.to_vec();
    args.push("--sync-events");
    for kind in [
        ErrorKind::Unsupported,
        ErrorKind::InvalidInput,
        ErrorKind::PermissionDenied,
        ErrorKind::AlreadyExists,
        ErrorKind::InvalidData,
        ErrorKind::NotFound,
        ErrorKind::DirectoryNotEmpty,
        ErrorKind::NotADirectory,
    ] {
        let fixture = Fixture {
            open_store_error: Some(kind),
            ..Fixture::default()
        };
        let (result, stdout) = fixture.run(&args);
        assert!(stdout.is_empty());
        assert!(fixture.mount_attempts.borrow().is_empty());
        let error = result.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(exit(Err(error), &mut Vec::new()), ExitCode::from(4));
    }

    let fixture = Fixture {
        store: Arc::new(ProjectStore {
            refuse_claim: true,
            ..ProjectStore::default()
        }),
        ..Fixture::default()
    };
    let (result, stdout) = fixture.run(&args);
    assert!(stdout.is_empty());
    assert!(fixture.mount_attempts.borrow().is_empty());
    assert_eq!(exit(result, &mut Vec::new()), ExitCode::from(4));
}

#[test]
fn spec_reconnect_007_transient() {
    let mut args = MOUNT_ARGS.to_vec();
    args.push("--sync-events");
    for kind in [
        ErrorKind::TimedOut,
        ErrorKind::ConnectionRefused,
        ErrorKind::Other,
    ] {
        let fixture = Fixture {
            open_store_error: Some(kind),
            ..Fixture::default()
        };
        let (result, stdout) = fixture.run(&args);
        assert!(stdout.is_empty());
        assert!(fixture.mount_attempts.borrow().is_empty());
        let error = result.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(exit(Err(error), &mut Vec::new()), ExitCode::FAILURE);
    }
}

#[test]
fn spec_reconnect_007_legacy() {
    let fixture = Fixture {
        open_store_error: Some(ErrorKind::PermissionDenied),
        ..Fixture::default()
    };
    let (result, _) = fixture.run(MOUNT_ARGS);
    assert_eq!(exit(result, &mut Vec::new()), ExitCode::FAILURE);
    let (result, _) = fixture.run(&["snapshot", URI, "/mount", "--revision", "1"]);
    assert_eq!(exit(result, &mut Vec::new()), ExitCode::FAILURE);

    let fixture = Fixture {
        mount_error: Some(ErrorKind::PermissionDenied),
        ..Fixture::default()
    };
    let mut args = MOUNT_ARGS.to_vec();
    args.push("--sync-events");
    let (result, _) = fixture.run(&args);
    assert_eq!(exit(result, &mut Vec::new()), ExitCode::FAILURE);
}
