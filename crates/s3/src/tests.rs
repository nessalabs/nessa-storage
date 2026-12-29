use std::{
    collections::VecDeque,
    io::{self, ErrorKind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region},
};
use aws_smithy_runtime_api::client::{
    http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
    orchestrator::{HttpRequest, HttpResponse},
};
use aws_smithy_types::{body::SdkBody, retry::RetryConfig};
use bytes::Bytes;
use http_body::{Body, Frame};
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, MAX_WHOLE_BYTES, Publish, Snapshot, Span, Store, Tree, chunks_blob,
    local_blob, read_range,
};
use nessa_storage_reader::RangeSource;
use nessa_storage_records::{PageRoot, encode, encode_revision, index_size};

use crate::{
    ProjectCacheBudget, S3Object, S3Project, aws::AwsTransport, validate_project_location,
};

const ETAG: &str = "\"fixture\"";
const CONTENT_RANGE: &str = "bytes 2-4/8";
const TEST_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct FixtureConnector {
    head_sent: AtomicBool,
    get_response: Mutex<Option<HttpResponse>>,
}

impl HttpConnector for FixtureConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        assert!(
            request
                .headers()
                .get("authorization")
                .is_some_and(|value| value.starts_with("AWS4-HMAC-SHA256 "))
        );
        let response = match request.method() {
            "HEAD" => {
                assert!(!self.head_sent.swap(true, Ordering::Relaxed));
                response(
                    200,
                    [("etag", ETAG), ("content-length", "8")],
                    SdkBody::empty(),
                )
            }
            "GET" => {
                assert!(self.head_sent.load(Ordering::Relaxed));
                assert_eq!(request.headers().get("if-match"), Some(ETAG));
                assert_eq!(request.headers().get("range"), Some("bytes=2-4"));
                self.get_response.lock().unwrap().take().unwrap()
            }
            method => panic!("unexpected object operation {method}"),
        };
        HttpConnectorFuture::ready(Ok(response))
    }
}

fn response(
    status: u16,
    headers: impl IntoIterator<Item = (&'static str, &'static str)>,
    body: SdkBody,
) -> HttpResponse {
    let mut response = HttpResponse::new(status.try_into().unwrap(), body);
    for (name, value) in headers {
        response.headers_mut().insert(name, value);
    }
    response
}

fn range_response(
    status: u16,
    etag: &'static str,
    range: &'static str,
    length: &'static str,
    body: SdkBody,
) -> HttpResponse {
    response(
        status,
        [
            ("etag", etag),
            ("content-range", range),
            ("content-length", length),
        ],
        body,
    )
}

fn object(get_response: HttpResponse, timeout: Duration) -> S3Object {
    let connector = SharedHttpConnector::new(FixtureConnector {
        head_sent: AtomicBool::new(false),
        get_response: Mutex::new(Some(get_response)),
    });
    let location = "s3://test-bucket/test-key".parse().unwrap();
    S3Object::open_with_transport(&location, transport(connector, timeout)).unwrap()
}

fn transport(connector: SharedHttpConnector, timeout: Duration) -> AwsTransport {
    let sdk = Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "fixture", "fixture", None, None, "fixture",
            ))
            .http_client(http_client_fn(move |_, _| connector.clone()))
            .retry_config(RetryConfig::disabled())
            .build(),
    );
    AwsTransport::new(sdk, timeout).unwrap()
}

#[test]
fn spec_read_003_changed_version() {
    let stale = response(412, [], SdkBody::empty());
    let changed = range_response(206, "\"changed\"", CONTENT_RANGE, "3", SdkBody::from("xyz"));
    let missing = response(
        206,
        [("content-range", CONTENT_RANGE), ("content-length", "3")],
        SdkBody::from("xyz"),
    );
    for response in [stale, changed, missing] {
        let error = object(response, TEST_TIMEOUT).read_range(2, 5).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn spec_read_003_malformed_range() {
    let body = || SdkBody::from("cde");
    let invalid_status = range_response(200, ETAG, CONTENT_RANGE, "3", body());
    let invalid_range = range_response(206, ETAG, "bytes 1-3/8", "3", body());
    let invalid_size = range_response(206, ETAG, "bytes 2-4/9", "3", body());
    assert!(
        object(invalid_status, TEST_TIMEOUT)
            .read_range(2, 5)
            .is_err()
    );
    for response in [invalid_range, invalid_size] {
        let error = object(response, TEST_TIMEOUT).read_range(2, 5).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

#[test]
fn spec_read_003_short_body() {
    let invalid_length = range_response(206, ETAG, CONTENT_RANGE, "2", SdkBody::from("cd"));
    let short_body = range_response(206, ETAG, CONTENT_RANGE, "3", SdkBody::from("cd"));
    let oversized_body = range_response(206, ETAG, CONTENT_RANGE, "3", SdkBody::from("cdef"));
    for response in [invalid_length, short_body, oversized_body] {
        let error = object(response, TEST_TIMEOUT).read_range(2, 5).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
    }
}

struct StalledBody(Arc<AtomicBool>);

impl Body for StalledBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0.store(true, Ordering::Relaxed);
        Poll::Pending
    }
}

#[test]
fn spec_read_003_timed_out() {
    let read_attempted = Arc::new(AtomicBool::new(false));
    let body = SdkBody::from_body_1_x(StalledBody(read_attempted.clone()));
    let response = range_response(206, ETAG, CONTENT_RANGE, "3", body);
    let error = object(response, Duration::from_millis(100))
        .read_range(2, 5)
        .unwrap_err();
    assert!(read_attempted.load(Ordering::Relaxed));
    assert_eq!(error.kind(), ErrorKind::TimedOut);
}

#[derive(Debug)]
struct ProjectGet {
    revision: Option<u64>,
    range: String,
    if_match: Option<&'static str>,
    reply: HttpResponse,
}

#[derive(Debug)]
enum ProjectRequest {
    Claim,
    Get(Box<ProjectGet>),
    Put(usize),
    PutRevision {
        revision: u64,
        body: Vec<u8>,
        status: u16,
    },
}

#[derive(Debug)]
struct ProjectConnector {
    requests: Mutex<VecDeque<ProjectRequest>>,
    calls: Arc<AtomicUsize>,
}

impl HttpConnector for ProjectConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let expected = self.requests.lock().unwrap().pop_front().unwrap();
        let reply = match expected {
            ProjectRequest::Claim => {
                assert_eq!(request.method(), "PUT");
                assert!(request.uri().contains("/test-key/.nessa/write-claim"));
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                assert_eq!(request.body().bytes(), Some([0; 33].as_slice()));
                response(200, [("etag", ETAG)], SdkBody::empty())
            }
            ProjectRequest::Get(expected) => {
                assert_eq!(request.method(), "GET");
                if let Some(revision) = expected.revision {
                    assert_project_revision_key(&request, revision);
                }
                assert_eq!(
                    request.headers().get("range"),
                    Some(expected.range.as_str())
                );
                assert_eq!(request.headers().get("if-match"), expected.if_match);
                expected.reply
            }
            ProjectRequest::Put(length) => {
                assert_eq!(request.method(), "PUT");
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                assert_eq!(request.body().bytes().unwrap().len(), length);
                response(200, [("etag", ETAG)], SdkBody::empty())
            }
            ProjectRequest::PutRevision {
                revision,
                body,
                status,
            } => {
                assert_eq!(request.method(), "PUT");
                assert_project_revision_key(&request, revision);
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                assert_eq!(request.body().bytes(), Some(body.as_slice()));
                response(status, [("etag", ETAG)], SdkBody::empty())
            }
        };
        HttpConnectorFuture::ready(Ok(reply))
    }
}

fn project(reply: HttpResponse) -> S3Project {
    project_requests([ProjectGet {
        revision: None,
        range: "bytes=-65536".into(),
        if_match: None,
        reply,
    }])
    .0
}

fn project_requests(
    requests: impl IntoIterator<Item = ProjectGet>,
) -> (S3Project, Arc<AtomicUsize>) {
    project_requests_with_cache_budget(requests, ProjectCacheBudget::default())
}

fn project_requests_with_cache_budget(
    requests: impl IntoIterator<Item = ProjectGet>,
    budget: ProjectCacheBudget,
) -> (S3Project, Arc<AtomicUsize>) {
    project_connector_with_cache_budget(
        requests
            .into_iter()
            .map(|get| ProjectRequest::Get(Box::new(get))),
        budget,
    )
}

fn project_connector(
    requests: impl IntoIterator<Item = ProjectRequest>,
) -> (S3Project, Arc<AtomicUsize>) {
    project_connector_with_cache_budget(requests, ProjectCacheBudget::default())
}

fn project_connector_with_cache_budget(
    requests: impl IntoIterator<Item = ProjectRequest>,
    budget: ProjectCacheBudget,
) -> (S3Project, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let connector = SharedHttpConnector::new(ProjectConnector {
        requests: Mutex::new(requests.into_iter().collect()),
        calls: calls.clone(),
    });
    let location = "s3://test-bucket/test-key".parse().unwrap();
    (
        S3Project::with_transport(&location, transport(connector, TEST_TIMEOUT), budget),
        calls,
    )
}

fn project_range(size: usize, start: usize, bytes: Vec<u8>) -> HttpResponse {
    let len = bytes.len();
    let mut reply = response(206, [("etag", ETAG)], SdkBody::from(bytes));
    reply
        .headers_mut()
        .insert("content-length", len.to_string());
    reply.headers_mut().insert(
        "content-range",
        format!("bytes {start}-{}/{size}", start + len - 1),
    );
    reply
}

fn suffix_get(record: &[u8]) -> ProjectGet {
    let start = record.len().saturating_sub(65_536);
    ProjectGet {
        revision: None,
        range: "bytes=-65536".into(),
        if_match: None,
        reply: project_range(record.len(), start, record[start..].to_vec()),
    }
}

fn record_get(record_size: usize, start: usize, bytes: &[u8]) -> ProjectGet {
    ProjectGet {
        revision: None,
        range: format!("bytes={start}-{}", start + bytes.len() - 1),
        if_match: Some(ETAG),
        reply: project_range(record_size, start, bytes.to_vec()),
    }
}

fn stored_span(snapshot: &Snapshot, path: &str) -> Span {
    let Entry::File {
        blob: Blob::Stored(span),
        ..
    } = &snapshot.tree[path]
    else {
        panic!("expected stored file");
    };
    *span
}

fn local_file(bytes: Vec<u8>) -> Entry {
    Entry::File {
        blob: local_blob(bytes),
        executable: false,
    }
}

#[test]
fn project_caches_small_spans_from_one_suffix_request() {
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: Tree::from([("file.txt".into(), local_file(b"warm data".to_vec()))]),
    };
    let (record, stored) = encode(&snapshot).unwrap();
    let (project, calls) = project_requests([suffix_get(&record)]);
    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    assert_eq!(
        &*project.read(stored_span(&stored, "file.txt")).unwrap(),
        b"warm data"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn project_suffix_rejects_wrong_range_etag_and_length() {
    let body = || SdkBody::from("trailer!");
    let invalid_range = range_response(206, ETAG, "bytes 1-8/9", "8", body());
    let invalid_length = range_response(206, ETAG, "bytes 0-7/8", "9", body());
    let invalid_etag = range_response(206, "W/\"fixture\"", "bytes 0-7/8", "8", body());
    let oversized = range_response(206, ETAG, "bytes 0-7/999999999", "8", body());
    for reply in [invalid_range, invalid_length, invalid_etag, oversized] {
        assert_eq!(
            project(reply).revision(1).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let invalid_status = range_response(200, ETAG, "bytes 0-7/8", "8", body());
    assert!(project(invalid_status).revision(1).is_err());
}

fn wide_revision() -> (Vec<u8>, Snapshot, usize) {
    let file = local_file(b"cached origin".to_vec());
    let tree = (0..512)
        .map(|index| (format!("whole-file-{index:04}.bin"), file.clone()))
        .collect();
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree,
    };
    let (record, stored) = encode(&snapshot).unwrap();
    let metadata_size = index_size(&record).unwrap();
    assert!(metadata_size > 65_536);
    let payload_size = record.len() - metadata_size;
    assert_eq!(&record[..payload_size], b"cached origin");
    (record, stored, payload_size)
}

#[test]
fn spec_chunk_007_suffix_reuse() {
    let (record, stored, payload_size) = wide_revision();
    let tail_start = record.len() - 65_536;
    let (project, calls) = project_requests([
        suffix_get(&record),
        record_get(
            record.len(),
            payload_size,
            &record[payload_size..tail_start],
        ),
    ]);

    assert_eq!(project.revision(1).unwrap(), Some(stored));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn spec_chunk_007_changed_validator() {
    let (record, stored, payload_size) = wide_revision();
    let tail_start = record.len() - 65_536;
    let prefix = &record[payload_size..tail_start];
    let mut changed = record_get(record.len(), payload_size, prefix);
    changed.reply.headers_mut().insert("etag", r#""changed""#);
    let (project, calls) = project_requests([
        suffix_get(&record),
        changed,
        suffix_get(&record),
        record_get(record.len(), payload_size, prefix),
        record_get(record.len(), 0, &record[..payload_size]),
    ]);

    assert_eq!(
        project.revision(1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let span = stored_span(&stored, "whole-file-0000.bin");
    assert_eq!(&*project.read_verified(span).unwrap(), b"cached origin");
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn project_prefix_reserves_nessa_components() {
    for key in [
        ".nessa/projects",
        "team/.nessa",
        "team/.nessa/revisions/00000000000000000000",
    ] {
        let location = format!("s3://test-bucket/{key}").parse().unwrap();
        assert_eq!(
            validate_project_location(&location).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let ordinary = "s3://test-bucket/team/.nessa-demo".parse().unwrap();
    validate_project_location(&ordinary).unwrap();
}

#[test]
fn project_scans_256_small_files_in_four_pinned_batches() {
    let tree = (0..=255)
        .map(|index| (format!("{index:03}.bin"), local_file(vec![index; 4096])))
        .collect();
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree,
    };
    let (record, stored) = encode(&snapshot).unwrap();
    let mut requests = vec![suffix_get(&record)];
    let batch = 256 * 1024;
    for start in (0..1024 * 1024).step_by(batch) {
        requests.push(record_get(
            record.len(),
            start,
            &record[start..start + batch],
        ));
    }

    let (project, calls) = project_requests(requests);
    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    for index in 0..=255 {
        let span = stored_span(&stored, &format!("{index:03}.bin"));
        assert_eq!(&*project.read(span).unwrap(), &[index; 4096]);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 5);
    let first = stored_span(&stored, "000.bin");
    assert_eq!(&*project.read(first).unwrap(), &[0; 4096]);
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn project_rejects_corrupt_adjacent_bytes_and_reads_large_files_exactly() {
    let large = vec![99; 96 * 1024];
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: Tree::from([
            ("a.bin".into(), local_file(vec![5; 4096])),
            ("b.bin".into(), local_file(vec![6; 4096])),
            ("c.bin".into(), local_file(large.clone())),
        ]),
    };
    let (record, stored) = encode(&snapshot).unwrap();
    let first = stored_span(&stored, "a.bin");
    let corrupt = stored_span(&stored, "b.bin");
    let third = stored_span(&stored, "c.bin");
    let payload_size = (third.offset + third.size) as usize;
    let mut batch = record[..payload_size].to_vec();
    batch[corrupt.offset as usize] ^= 1;
    let (project, calls) = project_requests([
        suffix_get(&record),
        record_get(
            record.len(),
            first.offset as usize,
            &batch[first.offset as usize..],
        ),
        record_get(record.len(), third.offset as usize, &large),
    ]);

    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    assert_eq!(&*project.read(first).unwrap(), &[5; 4096]);
    let error = project.read_verified(corrupt).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(&*project.read(third).unwrap(), &large);
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    let (cold_project, cold_calls) = project_requests([
        suffix_get(&record),
        record_get(record.len(), third.offset as usize, &large),
    ]);
    assert_eq!(&*cold_project.read(third).unwrap(), &large);
    assert_eq!(cold_calls.load(Ordering::Relaxed), 2);
}

fn chunked_record(count: usize, final_size: usize) -> (Vec<u8>, Snapshot) {
    let parts = (0..count)
        .map(|index| {
            let size = if index + 1 == count {
                final_size
            } else {
                CHUNK_BYTES
            };
            local_blob(vec![u8::try_from(index).unwrap(); size])
        })
        .collect();
    encode(&Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: Tree::from([(
            "data.bin".into(),
            Entry::File {
                blob: chunks_blob(parts).unwrap(),
                executable: false,
            },
        )]),
    })
    .unwrap()
}

fn chunked_file(snapshot: &Snapshot) -> &Blob {
    let Entry::File { blob, .. } = &snapshot.tree["data.bin"] else {
        panic!("expected chunked file");
    };
    assert!(matches!(blob, Blob::Chunks { .. }));
    blob
}

#[test]
fn project_reads_isolated_chunk_ranges_exactly_and_caches_suffix_parts() {
    let (record, stored) = chunked_record(128, 4096);
    let blob = chunked_file(&stored);
    let isolated = 105 * CHUNK_BYTES;
    let (project, calls) = project_requests([
        suffix_get(&record),
        record_get(
            record.len(),
            isolated,
            &record[isolated..isolated + CHUNK_BYTES],
        ),
        record_get(
            record.len(),
            CHUNK_BYTES,
            &record[CHUNK_BYTES..3 * CHUNK_BYTES],
        ),
    ]);
    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    assert_eq!(
        read_range(&project, blob, (105 * CHUNK_BYTES + 1024) as u64, 4096).unwrap(),
        vec![105; 4096]
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        read_range(&project, blob, (2 * CHUNK_BYTES - 2048) as u64, 4096).unwrap(),
        [vec![1; 2048], vec![2; 2048]].concat()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(
        read_range(&project, blob, (105 * CHUNK_BYTES + 2048) as u64, 4096).unwrap(),
        vec![105; 4096]
    );
    assert_eq!(
        read_range(&project, blob, (127 * CHUNK_BYTES) as u64, 4096).unwrap(),
        vec![127; 4096]
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn project_caches_published_local_chunks_without_a_get() {
    let (record, stored) = chunked_record(4, CHUNK_BYTES);
    let blob = chunked_file(&stored);
    let mut parts = blob.parts().to_vec();
    parts[2] = local_blob(vec![201; CHUNK_BYTES]);
    let candidate = Snapshot {
        revision: 2,
        author: "alice".into(),
        tree: Tree::from([(
            "data.bin".into(),
            Entry::File {
                blob: chunks_blob(parts).unwrap(),
                executable: false,
            },
        )]),
    };
    let (next_record, _) = encode(&candidate).unwrap();
    let (project, calls) = project_connector([
        ProjectRequest::Get(Box::new(suffix_get(&record))),
        ProjectRequest::Claim,
        ProjectRequest::Put(next_record.len()),
    ]);
    assert_eq!(project.revision(1).unwrap(), Some(stored));
    project.claim(None).unwrap();
    let Publish::Created(published) = project.publish(&candidate).unwrap() else {
        panic!("expected successful publication");
    };
    assert_eq!(
        read_range(
            &project,
            chunked_file(&published),
            (2 * CHUNK_BYTES) as u64,
            4096
        )
        .unwrap(),
        vec![201; 4096]
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn project_refuses_full_publication_without_a_claim() {
    let candidate = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: Tree::new(),
    };
    let (project, calls) = project_requests([]);
    let Err(error) = project.publish(&candidate) else {
        panic!("unclaimed project published a revision");
    };
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);

    let Err(error) = Arc::new(project).publish_root(&candidate) else {
        panic!("unclaimed project published a root");
    };
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn project_refuses_corrupt_local_chunks_before_caching_or_sending() {
    let first = local_blob(vec![19; CHUNK_BYTES]);
    let corrupt = Blob::Local {
        data: vec![20; CHUNK_BYTES].into(),
        digest: first.digest(),
    };
    let blob = chunks_blob(vec![first, corrupt]).unwrap();
    let candidate = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: Tree::from([(
            "data.bin".into(),
            Entry::File {
                blob,
                executable: false,
            },
        )]),
    };
    let (project, calls) = project_requests([]);
    let Err(error) = project.publish(&candidate) else {
        panic!("expected an invalid local chunk to fail publishing");
    };
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn project_rejects_corrupt_chunk_in_suffix() {
    let (mut record, _) = chunked_record(2, 4096);
    record[CHUNK_BYTES] ^= 1;
    let (project, calls) = project_requests([suffix_get(&record)]);
    let error = project.revision(1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn project_scans_contiguous_chunk_ranges_in_bounded_batches() {
    let chunks = 128;
    let size = chunks * CHUNK_BYTES;
    let (record, stored) = chunked_record(chunks, CHUNK_BYTES);
    let mut requests = vec![
        suffix_get(&record),
        record_get(record.len(), 0, &record[..CHUNK_BYTES]),
        record_get(
            record.len(),
            CHUNK_BYTES,
            &record[CHUNK_BYTES..2 * CHUNK_BYTES],
        ),
    ];
    let batch = 1024 * 1024;
    let first_window_end = 2 * CHUNK_BYTES + batch / 4;
    requests.push(record_get(
        record.len(),
        2 * CHUNK_BYTES,
        &record[2 * CHUNK_BYTES..first_window_end],
    ));
    for start in (first_window_end..size).step_by(batch) {
        requests.push(record_get(
            record.len(),
            start,
            &record[start..(start + batch).min(size)],
        ));
    }
    let (project, calls) = project_requests(requests);
    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    let blob = chunked_file(&stored);
    for index in 0..chunks {
        let start = (index * CHUNK_BYTES) as u64;
        assert_eq!(
            read_range(&project, blob, start, CHUNK_BYTES).unwrap(),
            record[index * CHUNK_BYTES..(index + 1) * CHUNK_BYTES]
        );
        assert_eq!(
            read_range(&project, blob, start, 1).unwrap(),
            vec![index as u8]
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 12);
}

#[test]
fn project_refuses_a_span_larger_than_the_whole_file_limit_without_io() {
    let (project, calls) = project_requests([]);
    let span = Span {
        revision: 1,
        offset: 0,
        size: (MAX_WHOLE_BYTES + 1) as u64,
        digest: [0; 32],
    };
    assert_eq!(
        project.read(span).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

fn assert_project_revision_key(request: &HttpRequest, revision: u64) {
    let key = format!("/test-key/.nessa/revisions/{:020}", u64::MAX - revision);
    assert!(request.uri().contains(&key));
}

fn paged_path(index: u32) -> String {
    format!("{index:04}-{}", "a".repeat(220))
}

fn paged_candidate() -> Snapshot {
    let file = local_file(b"historical bytes".to_vec());
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree: (0..600)
            .map(|index| (paged_path(index), file.clone()))
            .collect(),
    };
    edit_paged_revision(snapshot, 598, 1)
}

fn paged_revision() -> (Vec<u8>, Snapshot, PageRoot) {
    let snapshot = paged_candidate();
    let (record, snapshot, root) = encode_revision(&snapshot, None).unwrap();
    let root = root.expect("paged initial revision");
    assert!(root.pages().len() > 1);
    assert!(record.len() > 65_536);
    (record, snapshot, root)
}

fn edit_paged_revision(mut source: Snapshot, index: u32, revision: u64) -> Snapshot {
    let Entry::File { executable, .. } = source.tree.get_mut(&paged_path(index)).unwrap() else {
        panic!("expected file");
    };
    *executable = !*executable;
    source.revision = revision;
    source
}

fn paged_get(revision: u64, mut get: ProjectGet) -> ProjectGet {
    let etag = match revision {
        1 => "\"first\"",
        2 => "\"second\"",
        _ => "\"third\"",
    };
    get.revision = Some(revision);
    get.if_match = get.if_match.map(|_| etag);
    get.reply.headers_mut().insert("etag", etag);
    get
}

fn page_range(record: &[u8], source_revision: u64, root: &PageRoot) -> Option<ProjectGet> {
    let mut pages = root
        .pages()
        .iter()
        .filter(|page| page.revision() == source_revision);
    let start = pages.next()?.offset() as usize;
    let (_, end) = root
        .pages()
        .iter()
        .filter(|page| page.revision() == source_revision)
        .fold((start, start), |(_, end), page| {
            assert_eq!(page.offset() as usize, end);
            (end, end + page.size() as usize)
        });
    let end = end.min(record.len().saturating_sub(65_536));
    (start < end).then(|| {
        paged_get(
            source_revision,
            record_get(record.len(), start, &record[start..end]),
        )
    })
}

#[test]
fn spec_page_003_cold() {
    let (first, base, base_root) = paged_revision();
    let candidate = edit_paged_revision(base, 0, 2);
    let (second, stored, root) = encode_revision(&candidate, Some(&base_root)).unwrap();
    let root = root.expect("paged edit");
    let mut requests = vec![
        paged_get(2, suffix_get(&second)),
        paged_get(1, suffix_get(&first)),
    ];
    requests.push(page_range(&first, 1, &root).expect("historical page range"));
    requests.extend(page_range(&second, 2, &root));
    let span = stored_span(&stored, &paged_path(599));
    let payload = &first[span.offset as usize..(span.offset + span.size) as usize];
    requests.push(paged_get(
        1,
        record_get(first.len(), span.offset as usize, payload),
    ));
    let total = requests.len();
    let (project, calls) = project_requests(requests);
    assert_eq!(project.revision(2).unwrap(), Some(stored));
    assert_eq!(&*project.read(span).unwrap(), b"historical bytes");
    assert_eq!(calls.load(Ordering::Relaxed), total);

    let (payload_reader, calls) = project_requests([
        paged_get(1, suffix_get(&first)),
        paged_get(1, record_get(first.len(), span.offset as usize, payload)),
    ]);
    assert_eq!(&*payload_reader.read(span).unwrap(), b"historical bytes");
    let past_payload = Span {
        offset: span.size,
        ..span
    };
    assert_eq!(
        payload_reader.read(past_payload).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn spec_page_003_changed_page() {
    let (first, base, base_root) = paged_revision();
    let candidate = edit_paged_revision(base.clone(), 0, 2);
    let (second, stored, root) = encode_revision(&candidate, Some(&base_root)).unwrap();
    let root = root.expect("paged edit");
    assert_eq!(
        root.pages()
            .iter()
            .filter(|page| page.revision() == 2)
            .count(),
        1
    );

    let mut reads = vec![paged_get(1, suffix_get(&first))];
    reads.extend(page_range(&first, 1, &base_root));
    let mut requests: Vec<_> = reads
        .into_iter()
        .map(|get| ProjectRequest::Get(Box::new(get)))
        .collect();
    requests.push(ProjectRequest::Claim);
    requests.push(ProjectRequest::PutRevision {
        revision: 2,
        body: second.clone(),
        status: 200,
    });
    let mut reads = vec![paged_get(2, suffix_get(&second))];
    reads.extend(page_range(&second, 2, &root));
    requests.extend(
        reads
            .into_iter()
            .map(|get| ProjectRequest::Get(Box::new(get))),
    );
    let total = requests.len();
    let (project, calls) = project_connector(requests);
    assert_eq!(project.revision(1).unwrap(), Some(base));
    project.claim(None).unwrap();
    let Publish::Created(created) = project.publish(&candidate).unwrap() else {
        panic!("expected a new revision");
    };
    assert_eq!(created, stored);
    assert_eq!(project.revision(2).unwrap(), Some(stored));
    assert_eq!(calls.load(Ordering::Relaxed), total);
}

#[test]
fn spec_page_003_failed_fetch() {
    let (record, stored, root) = paged_revision();
    let mut changed = page_range(&record, 1, &root).expect("cold page range");
    changed.reply.headers_mut().insert("etag", "\"changed\"");
    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        changed,
        paged_get(1, suffix_get(&record)),
        page_range(&record, 1, &root).unwrap(),
    ]);
    assert_eq!(
        project.revision(1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(project.revision(1).unwrap(), Some(stored));
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_page_003_occupied() {
    let (first, base, base_root) = paged_revision();
    let candidate = edit_paged_revision(base.clone(), 0, 2);
    let (second, rejected, rejected_root) = encode_revision(&candidate, Some(&base_root)).unwrap();
    let third = edit_paged_revision(rejected, 599, 3);
    let (third_body, stored, root) = encode_revision(&third, Some(&base_root)).unwrap();
    let (bad_body, _, _) = encode_revision(&third, rejected_root.as_ref()).unwrap();
    assert_ne!(third_body, bad_body);

    let (project, calls) = project_connector([
        ProjectRequest::Get(Box::new(paged_get(1, suffix_get(&first)))),
        ProjectRequest::Get(Box::new(page_range(&first, 1, &base_root).unwrap())),
        ProjectRequest::Claim,
        ProjectRequest::PutRevision {
            revision: 2,
            body: second,
            status: 412,
        },
        ProjectRequest::PutRevision {
            revision: 3,
            body: third_body,
            status: 200,
        },
    ]);
    assert_eq!(project.revision(1).unwrap(), Some(base));
    project.claim(None).unwrap();
    assert!(matches!(
        project.publish(&candidate).unwrap(),
        Publish::Occupied
    ));
    let Publish::Created(created) = project.publish(&third).unwrap() else {
        panic!("expected a new revision");
    };
    assert!(
        root.unwrap()
            .pages()
            .iter()
            .all(|page| page.revision() != 2)
    );
    assert_eq!(created, stored);
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn project_rejects_changed_validator_for_warm_pages() {
    let (record, stored, root) = paged_revision();
    let mut changed = paged_get(1, suffix_get(&record));
    changed.reply.headers_mut().insert("etag", "\"replaced\"");
    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        page_range(&record, 1, &root).unwrap(),
        changed,
        paged_get(1, suffix_get(&record)),
    ]);
    assert_eq!(project.revision(1).unwrap(), Some(stored.clone()));
    assert_eq!(
        project.revision(1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(project.revision(1).unwrap(), Some(stored));
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn project_checks_cached_siblings_when_a_historical_page_misses() {
    let (first, base, base_root) = paged_revision();
    let edit = edit_paged_revision(base.clone(), 0, 2);
    let (second, stored, root) = encode_revision(&edit, Some(&base_root)).unwrap();
    let root = root.unwrap();
    let mut reissued = base;
    reissued.revision = 3;
    let (third, _, third_root) = encode_revision(&reissued, Some(&base_root)).unwrap();
    assert_eq!(third_root.unwrap().pages(), base_root.pages());

    let alternative = edit_paged_revision(paged_candidate(), 598, 1);
    let alternative = edit_paged_revision(alternative, 599, 1);
    let (replaced, _, replacement_root) = encode_revision(&alternative, None).unwrap();
    let replacement_root = replacement_root.unwrap();
    assert_eq!(first.len(), replaced.len());
    assert_eq!(base_root.pages()[0], replacement_root.pages()[0]);
    assert_ne!(base_root.pages(), replacement_root.pages());

    let mut requests = vec![
        paged_get(2, suffix_get(&second)),
        paged_get(1, suffix_get(&first)),
        page_range(&first, 1, &root).unwrap(),
    ];
    requests.extend(page_range(&second, 2, &root));
    let warm_calls = requests.len();
    let mut changed = paged_get(1, suffix_get(&first));
    changed.reply.headers_mut().insert("etag", "\"replaced\"");
    requests.extend([
        paged_get(3, suffix_get(&third)),
        changed,
        paged_get(3, suffix_get(&third)),
        paged_get(1, suffix_get(&replaced)),
    ]);
    let (project, calls) = project_requests(requests);
    assert_eq!(project.revision(2).unwrap(), Some(stored));
    assert_eq!(
        project.revision(3).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), warm_calls + 2);
    assert_eq!(
        project.revision(3).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), warm_calls + 4);
}

mod addressing;
mod claim;
mod fetch;
mod lazy;
#[path = "../tests/support/mod.rs"]
mod support;
mod windows;
