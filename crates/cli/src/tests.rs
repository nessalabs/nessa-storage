use std::{cell::RefCell, collections::VecDeque, sync::Mutex};

use nessa_storage_reader::RangeSource;
use serde_json::{Value, json};

use super::*;

const URI: &str = "s3://bucket/media/clip.mov";
const DATA: [u8; 12] = [0, 255, 42, 1, 2, 3, 4, 5, 6, 7, 8, 9];

#[derive(Default)]
struct RecordingSource {
    ranges: Mutex<Vec<(u64, u64)>>,
}

impl RangeSource for RecordingSource {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        self.ranges.lock().unwrap().push((start, end));
        Ok(DATA[start as usize..end as usize].to_vec())
    }
}

#[derive(Default)]
struct RecordingOpener {
    source: Arc<RecordingSource>,
    opened: RefCell<Vec<ObjectLocation>>,
    unavailable: bool,
}

impl SourceOpener for RecordingOpener {
    fn open(&self, location: &ObjectLocation) -> io::Result<OpenedSource> {
        self.opened.borrow_mut().push(location.clone());
        if self.unavailable {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "object unavailable",
            ));
        }

        Ok(OpenedSource {
            size: DATA.len() as u64,
            source: self.source.clone(),
        })
    }
}

struct MountRequest {
    filename: String,
    mountpoint: PathBuf,
    reader: Arc<Reader>,
}

#[derive(Default)]
struct RecordingMount(RefCell<Vec<MountRequest>>);

impl MountRunner for RecordingMount {
    fn mount(&self, reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()> {
        self.0.borrow_mut().push(MountRequest {
            filename: filename.to_owned(),
            mountpoint: mountpoint.to_owned(),
            reader,
        });
        Ok(())
    }
}

#[derive(Default)]
struct FakeClock(RefCell<VecDeque<Duration>>);

impl Clock for FakeClock {
    fn now(&self) -> Duration {
        self.0
            .borrow_mut()
            .pop_front()
            .expect("unexpected clock read")
    }
}

#[derive(Default)]
struct Fixture {
    opener: RecordingOpener,
    mount: RecordingMount,
    clock: FakeClock,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl Fixture {
    fn run(&mut self, args: &[&str]) -> ExitCode {
        let Command::Object(command) =
            Cli::try_parse_from(["nessa-storage"].into_iter().chain(args.iter().copied()))
                .unwrap()
                .command
        else {
            panic!("expected an object command");
        };
        CommandRunner {
            opener: &self.opener,
            mount: &self.mount,
            clock: &self.clock,
            stdout: &mut self.stdout,
            stderr: &mut self.stderr,
        }
        .run(command)
    }

    fn assert_opened_once(&self) {
        let opened = self.opener.opened.borrow();
        assert_eq!(opened.len(), 1);
        assert_eq!(opened[0].bucket(), "bucket");
        assert_eq!(opened[0].key(), "media/clip.mov");
    }
}

#[test]
fn spec_read_004_read_output() {
    let mut fixture = Fixture::default();

    assert_eq!(
        fixture.run(&["read", URI, "--offset", "1", "--length", "3", "--stats"]),
        ExitCode::SUCCESS
    );
    fixture.assert_opened_once();
    assert_eq!(*fixture.opener.source.ranges.lock().unwrap(), [(0, 12)]);
    assert!(fixture.mount.0.borrow().is_empty());
    assert_eq!(fixture.stdout, DATA[1..4]);
    assert_eq!(
        serde_json::from_slice::<Value>(&fixture.stderr).unwrap(),
        json!({
            "hits": 0,
            "misses": 1,
            "fetches": 1,
            "fetched_bytes": 12,
            "resident_bytes": 12,
            "evictions": 0,
        })
    );
}

#[test]
fn spec_read_004_probe_reuse() {
    let mut fixture = Fixture {
        clock: FakeClock(RefCell::new(
            [0, 11, 20, 37, 40, 43]
                .into_iter()
                .map(Duration::from_micros)
                .collect(),
        )),
        ..Fixture::default()
    };

    assert_eq!(
        fixture.run(&[
            "probe",
            URI,
            "--offsets",
            "0,8,0",
            "--length",
            "2",
            "--block-size",
            "4",
            "--cache-bytes",
            "8",
        ]),
        ExitCode::SUCCESS
    );
    fixture.assert_opened_once();
    assert_eq!(
        *fixture.opener.source.ranges.lock().unwrap(),
        [(0, 4), (8, 12)]
    );
    assert!(fixture.clock.0.borrow().is_empty());
    assert!(fixture.stderr.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&fixture.stdout).unwrap(),
        json!({
            "object_size": 12,
            "length": 2,
            "block_size": 4,
            "cache_bytes": 8,
            "reads": [
                {"offset": 0, "bytes": 2, "elapsed_us": 11},
                {"offset": 8, "bytes": 2, "elapsed_us": 17},
                {"offset": 0, "bytes": 2, "elapsed_us": 3},
            ],
            "stats": {
                "hits": 1,
                "misses": 2,
                "fetches": 2,
                "fetched_bytes": 8,
                "resident_bytes": 8,
                "evictions": 0,
            },
        })
    );
}

#[test]
fn spec_read_004_mount_request() {
    let mut fixture = Fixture::default();

    assert_eq!(
        fixture.run(&[
            "mount",
            URI,
            "/example/mount",
            "--block-size",
            "4",
            "--cache-bytes",
            "4",
        ]),
        ExitCode::SUCCESS
    );
    fixture.assert_opened_once();
    assert!(fixture.stdout.is_empty());
    assert!(fixture.stderr.is_empty());
    assert!(fixture.opener.source.ranges.lock().unwrap().is_empty());

    let requests = fixture.mount.0.borrow();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.filename, "clip.mov");
    assert_eq!(request.mountpoint, Path::new("/example/mount"));
    assert_eq!(request.reader.size(), DATA.len() as u64);
    assert_eq!(request.reader.read_at(1, 2).unwrap(), DATA[1..3]);
    assert_eq!(request.reader.read_at(2, 1).unwrap(), DATA[2..3]);
    assert_eq!(*fixture.opener.source.ranges.lock().unwrap(), [(0, 4)]);
    assert_eq!(request.reader.stats().hits, 1);
}

#[test]
fn spec_read_004_open_failure() {
    let mut fixture = Fixture::default();
    fixture.opener.unavailable = true;

    assert_eq!(
        fixture.run(&["mount", URI, "/example/mount"]),
        ExitCode::FAILURE
    );
    fixture.assert_opened_once();
    assert!(fixture.stdout.is_empty());
    assert_eq!(fixture.stderr, b"nessa-storage: object unavailable\n");
    assert!(fixture.mount.0.borrow().is_empty());
    assert!(fixture.opener.source.ranges.lock().unwrap().is_empty());
}

#[test]
fn probe_offsets_keep_order_and_duplicates() {
    assert_eq!(
        parse_offsets("0,1048576,0,18446744073709551615").unwrap().0,
        [0, 1_048_576, 0, u64::MAX]
    );
    for value in ["", "0,", ",0", "0,,1", "-1", "1, 2", "18446744073709551616"] {
        assert!(parse_offsets(value).is_err(), "{value:?}");
    }
    assert!(parse_offsets(&"0,".repeat(MAX_PROBE_OFFSETS)).is_err());
}

#[test]
fn read_requires_both_range_arguments_and_caps_length() {
    let args = ["nessa-storage", "read", "s3://bucket/key", "--offset", "0"];
    assert!(Cli::try_parse_from(args).is_err());
    let excessive = (MAX_READ_LENGTH + 1).to_string();
    assert!(Cli::try_parse_from(args.into_iter().chain(["--length", &excessive])).is_err());
    assert!(Cli::try_parse_from(args.into_iter().chain(["--length", "0"])).is_ok());
}

#[test]
fn probe_caps_total_bytes_before_opening_the_object() {
    let mut fixture = Fixture::default();
    let length = MAX_READ_LENGTH.to_string();

    assert_eq!(
        fixture.run(&["probe", URI, "--offsets", "0,0,0,0,0", "--length", &length]),
        ExitCode::FAILURE
    );
    assert!(fixture.opener.opened.borrow().is_empty());
    assert!(fixture.stdout.is_empty());
    assert_eq!(
        fixture.stderr,
        b"nessa-storage: probe may read at most 268435456 bytes across all offsets\n"
    );
}
