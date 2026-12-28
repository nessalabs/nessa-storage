use std::{cell::RefCell, collections::BTreeMap, sync::Mutex};

use nessa_storage_project::{Pending, Publish, Span, digest};
use serde_json::json;

use super::*;
use crate::{Cli, Command, Parser};

const URI: &str = "s3://bucket/my-project";
const PATH: &str = "src/data.bin";
const DATA: [u8; 4] = [0, 255, b'\n', 0];

#[derive(Clone, Debug, PartialEq, Eq)]
enum Request {
    Latest,
    Revision(u64),
    Read(Span),
}

#[derive(Default)]
struct ProjectStore {
    snapshots: BTreeMap<u64, Snapshot>,
    requests: Mutex<Vec<Request>>,
}

impl Store for ProjectStore {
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
        Ok(Arc::from(DATA))
    }
}

struct CleanJournal;

impl Journal for CleanJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        panic!("unexpected journal save")
    }

    fn clear(&self) -> io::Result<()> {
        panic!("unexpected journal clear")
    }
}

#[derive(Default)]
struct Fixture {
    store: Arc<ProjectStore>,
    store_locations: RefCell<Vec<ObjectLocation>>,
    journal_attempts: RefCell<Vec<(ObjectLocation, String, PathBuf, PathBuf)>>,
    mount_attempts: RefCell<Vec<(PathBuf, Duration, u64)>>,
    refuse_journal: bool,
}

impl Effects for Fixture {
    fn open_store(&self, location: &ObjectLocation) -> io::Result<Arc<dyn Store>> {
        self.store_locations.borrow_mut().push(location.clone());
        Ok(self.store.clone())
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
        Ok((Arc::new(CleanJournal), mountpoint.to_owned()))
    }

    fn mount(
        &self,
        workspace: Arc<Workspace>,
        mountpoint: &Path,
        poll: Duration,
    ) -> io::Result<()> {
        self.mount_attempts
            .borrow_mut()
            .push((mountpoint.to_owned(), poll, workspace.revision()));
        Ok(())
    }
}

impl Fixture {
    fn with_history() -> Self {
        Self {
            store: Arc::new(ProjectStore {
                snapshots: BTreeMap::from([
                    (
                        1,
                        Snapshot {
                            revision: 1,
                            author: "alice".into(),
                            tree: BTreeMap::from([
                                ("src".into(), Entry::Directory),
                                (
                                    PATH.into(),
                                    Entry::File {
                                        blob: Blob::Stored(file_span()),
                                        executable: false,
                                    },
                                ),
                            ]),
                        },
                    ),
                    (
                        2,
                        Snapshot {
                            revision: 2,
                            author: "bob".into(),
                            tree: BTreeMap::new(),
                        },
                    ),
                ]),
                ..ProjectStore::default()
            }),
            ..Self::default()
        }
    }

    fn run(&self, args: &[&str]) -> (io::Result<()>, Vec<u8>) {
        let Command::Project { command } = parse(args).unwrap().command else {
            panic!("expected a project command");
        };
        let mut stdout = Vec::new();
        (execute(command, self, &mut stdout), stdout)
    }

    fn assert_no_effects(&self) {
        assert!(self.store_locations.borrow().is_empty());
        assert!(self.journal_attempts.borrow().is_empty());
        assert!(self.mount_attempts.borrow().is_empty());
    }
}

fn file_span() -> Span {
    Span {
        revision: 1,
        offset: 0,
        size: DATA.len() as u64,
        digest: digest(&DATA),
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
        vec!["log", "s3://bucket/project/"],
        vec!["log", "s3://bucket/a/../project"],
        vec!["cat", URI, "../data.bin"],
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
        [("/mount".into(), Duration::from_millis(100), 0)]
    );

    let fixture = Fixture::with_history();
    let mut explicit = args.to_vec();
    explicit.extend(["--poll-ms", "10"]);
    let (result, _) = fixture.run(&explicit);
    result.unwrap();
    assert_eq!(
        *fixture.mount_attempts.borrow(),
        [("/mount".into(), Duration::from_millis(10), 2)]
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
