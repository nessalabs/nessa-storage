use std::sync::{Arc, Mutex};

use aws_smithy_runtime_api::client::{
    http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
    orchestrator::HttpRequest,
};
use aws_smithy_types::body::SdkBody;
use tokio::sync::Barrier;

use super::{Check, Failure, Fixture, HttpResponse, RANGE, destination, runtime};

const NONCE: &str = "123456789abcdef0000fedcba9876543";
const KEY: &str = "nessa-storage-conformance/123456789abcdef0000fedcba9876543/revision";
const PREFIX_QUERY: &str = "prefix=nessa-storage-conformance%2F123456789abcdef0000fedcba9876543%2F";
const VERSION: &str = "fixture-version";
const TAG: &str = "\"fixture-validator\"";
const SUCCESS: &[&str] = &[
    "LIST", "PUT", "PUT", "LIST", "RANGE", "GET", "PUT", "LIST", "RANGE", "GET", "STALE", "GET",
    "DELETE", "LIST",
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Good,
    Versioned,
    NullVersion,
    MissingPutVersion,
    DeleteMarker,
    Conflict,
    BothRejected,
    BothCreated,
    ChangedBytes,
    IgnoredRange,
    PartialFull,
    AcceptedWrite,
    WrongRange,
    WrongList,
    RetryAccepted,
    StaleAccepted,
    Preexisting,
    DeleteDenied,
}

impl Mode {
    fn observed_version(self) -> Option<&'static str> {
        match self {
            Self::Versioned | Self::MissingPutVersion => Some(VERSION),
            Self::NullVersion => Some("null"),
            _ => None,
        }
    }

    fn receipt_version(self) -> Option<&'static str> {
        if self == Self::MissingPutVersion {
            None
        } else {
            self.observed_version()
        }
    }
}

#[derive(Debug, Default)]
struct State {
    calls: Vec<&'static str>,
    object: Option<String>,
    writes: usize,
}

#[derive(Debug)]
struct Connector {
    state: Arc<Mutex<State>>,
    race: Arc<Barrier>,
    mode: Mode,
}

impl HttpConnector for Connector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let mut state = self.state.lock().unwrap();
        assert!(request.headers().get("authorization").is_some());
        let target = request
            .uri()
            .strip_prefix("https://fixture.t3.storageapi.dev")
            .unwrap();
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let mut wait = false;
        let output = if path == "/" {
            assert_eq!(request.method(), "GET");
            for parameter in ["list-type=2", "max-keys=2", PREFIX_QUERY] {
                assert!(query.split('&').any(|value| value == parameter));
            }
            state.calls.push("LIST");
            if let Some(ref body) = state.object {
                let size = body.len() + usize::from(self.mode == Mode::WrongList);
                response(
                    200,
                    &[],
                    format!(
                        "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>{KEY}</Key><Size>{size}</Size><ETag>{TAG}</ETag></Contents></ListBucketResult>"
                    ),
                )
            } else {
                response(
                    200,
                    &[],
                    "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                )
            }
        } else {
            assert_eq!(path, format!("/{KEY}"));
            let operation = match request.method() {
                "PUT" => "x-id=PutObject",
                "GET" => "x-id=GetObject",
                "DELETE" => "x-id=DeleteObject",
                _ => panic!("unexpected operation"),
            };
            let expected_version = if request.method() == "DELETE"
                || (request.method() == "GET" && state.calls.last() == Some(&"STALE"))
            {
                self.mode.receipt_version()
            } else {
                None
            };
            let version = query
                .split('&')
                .find_map(|value| value.strip_prefix("versionId="));
            assert_eq!(version, expected_version);
            assert!(
                query.is_empty()
                    || query
                        .split('&')
                        .all(|value| value == operation || value.starts_with("versionId="))
            );
            match request.method() {
                "PUT" => {
                    assert_eq!(request.headers().get("if-none-match"), Some("*"));
                    let body = std::str::from_utf8(request.body().bytes().unwrap()).unwrap();
                    state.calls.push("PUT");
                    state.writes += 1;
                    wait = state.writes <= 2;
                    self.put(&mut state, body)
                }
                "GET" => self.get(&mut state, &request),
                "DELETE" => {
                    assert_eq!(request.headers().get("if-match"), Some(TAG));
                    state.calls.push("DELETE");
                    if self.mode == Mode::DeleteDenied {
                        response(
                            403,
                            &[],
                            "<Error><Code>AccessDenied</Code><Message>private response</Message></Error>",
                        )
                    } else {
                        state.object = None;
                        if self.mode == Mode::DeleteMarker {
                            response(204, &[("x-amz-delete-marker", "true")], "")
                        } else {
                            response(204, &[], "")
                        }
                    }
                }
                _ => panic!("unexpected operation"),
            }
        };
        let race = Arc::clone(&self.race);
        HttpConnectorFuture::new(async move {
            if wait {
                race.wait().await;
            }
            Ok(output)
        })
    }
}

impl Connector {
    fn put(&self, state: &mut State, body: &str) -> HttpResponse {
        match (state.writes, self.mode) {
            (1, Mode::BothRejected) => rejected(412),
            (1, Mode::AcceptedWrite) => response(202, &[("etag", TAG)], ""),
            (1, _) | (2, Mode::BothCreated) => {
                state.object = Some(body.into());
                if let Some(version) = self.mode.receipt_version() {
                    response(200, &[("etag", TAG), ("x-amz-version-id", version)], "")
                } else {
                    response(200, &[("etag", TAG)], "")
                }
            }
            (2, Mode::Conflict) => rejected(409),
            (2, Mode::ChangedBytes) => {
                state.object = Some(body.into());
                rejected(412)
            }
            (2, _) => {
                if let Some(winning) = &state.object {
                    assert_ne!(body, winning);
                }
                rejected(412)
            }
            (3, mode) => {
                assert_eq!(Some(body), state.object.as_deref());
                if mode == Mode::RetryAccepted {
                    response(200, &[("etag", TAG)], "")
                } else {
                    rejected(412)
                }
            }
            _ => panic!("unexpected PUT"),
        }
    }

    fn get(&self, state: &mut State, request: &HttpRequest) -> HttpResponse {
        let validator = request.headers().get("if-match").unwrap();
        let range = request.headers().get("range");
        if validator == "\"scratch-stale\"" {
            assert_eq!(range, Some(RANGE));
            state.calls.push("STALE");
            return if self.mode == Mode::StaleAccepted {
                range_response(state.object.as_deref().unwrap(), Mode::Good)
            } else {
                rejected(412)
            };
        }
        assert_eq!(validator, TAG);
        state
            .calls
            .push(if range.is_some() { "RANGE" } else { "GET" });
        let Some(body) = state.object.as_deref() else {
            return response(404, &[], "");
        };
        if let Some(range) = range {
            assert_eq!(range, RANGE);
            range_response(body, self.mode)
        } else {
            let status = if self.mode == Mode::PartialFull {
                206
            } else {
                200
            };
            let length = body.len().to_string();
            let mut headers = vec![("etag", TAG), ("content-length", length.as_str())];
            if let Some(version) = self.mode.observed_version() {
                headers.push(("x-amz-version-id", version));
            }
            response(status, &headers, body)
        }
    }
}

fn response(status: u16, headers: &[(&str, &str)], body: impl Into<String>) -> HttpResponse {
    let mut output = HttpResponse::new(status.try_into().unwrap(), SdkBody::from(body.into()));
    for &(name, value) in headers {
        output
            .headers_mut()
            .insert(name.to_owned(), value.to_owned());
    }
    output
}

fn rejected(status: u16) -> HttpResponse {
    response(
        status,
        &[],
        "<Error><Code>PreconditionFailed</Code><Message>private response</Message></Error>",
    )
}

fn range_response(body: &str, mode: Mode) -> HttpResponse {
    let status = if mode == Mode::IgnoredRange { 200 } else { 206 };
    let end = if mode == Mode::WrongRange { 6 } else { 4 };
    let range = format!("bytes 1-{end}/{}", body.len());
    response(
        status,
        &[
            ("etag", TAG),
            ("content-length", "4"),
            ("content-range", &range),
        ],
        &body[1..5],
    )
}

fn run(mode: Mode) -> (Check, State) {
    let config = destination::live(settings).unwrap().config;
    let state = Arc::new(Mutex::new(State::default()));
    if mode == Mode::Preexisting {
        state.lock().unwrap().object = Some("unrelated".into());
    }
    let connector = SharedHttpConnector::new(Connector {
        state: Arc::clone(&state),
        race: Arc::new(Barrier::new(2)),
        mode,
    });
    let fixture = Fixture::new(
        super::Client::from_conf(
            config
                .to_builder()
                .http_client(http_client_fn(move |_, _| connector.clone()))
                .build(),
        ),
        "fixture".into(),
        NONCE,
    );
    let result = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(fixture.run());
    drop(fixture);
    (
        result,
        Arc::try_unwrap(state).unwrap().into_inner().unwrap(),
    )
}

fn settings(name: &str) -> Option<String> {
    Some(
        match name {
            "NESSA_S3_ALLOW_SCRATCH_WRITES" => "1",
            "NESSA_S3_PROVIDER" => "railway",
            "NESSA_S3_SCRATCH_BUCKET" => "fixture",
            "AWS_ENDPOINT_URL" => "https://t3.storageapi.dev",
            "AWS_REGION" => "auto",
            "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" => "fixture",
            _ => return None,
        }
        .into(),
    )
}

#[test]
fn spec_store_001_winner() {
    for mode in [Mode::Good, Mode::Versioned, Mode::NullVersion] {
        let (result, state) = run(mode);
        assert_eq!(result, Ok(()));
        assert_eq!(state.calls, SUCCESS);
        assert!(state.object.is_none());
    }
}

#[test]
fn spec_store_001_collision() {
    let (result, state) = run(Mode::BothRejected);
    assert_eq!(
        result,
        Err(Failure::new("race did not have exactly one successful PUT"))
    );
    assert_eq!(state.calls, ["LIST", "PUT", "PUT"]);

    let (result, state) = run(Mode::Conflict);
    assert_eq!(result.unwrap_err().status, Some(409));
    assert_eq!(state.calls, ["LIST", "PUT", "PUT", "GET", "DELETE", "LIST"]);

    let (result, state) = run(Mode::BothCreated);
    assert_eq!(
        result,
        Err(Failure::new("race did not have exactly one successful PUT"))
    );
    assert!(state.object.is_none());
}

#[test]
fn spec_store_001_retry() {
    let (result, state) = run(Mode::RetryAccepted);
    assert_eq!(
        result,
        Err(Failure::new(
            "retry after discarding success overwrote the fixture"
        ))
    );
    assert_eq!(state.writes, 3);
    assert!(state.object.is_none());
}

#[test]
fn spec_store_001_mismatch() {
    for mode in [
        Mode::ChangedBytes,
        Mode::IgnoredRange,
        Mode::PartialFull,
        Mode::WrongRange,
        Mode::WrongList,
        Mode::StaleAccepted,
    ] {
        let (result, _) = run(mode);
        assert!(result.is_err(), "{mode:?}");
    }
}

#[test]
fn spec_store_002_scope() {
    let (result, state) = run(Mode::Preexisting);
    assert_eq!(result, Err(Failure::new("fresh prefix LIST")));
    assert_eq!(state.calls, ["LIST"]);
    assert_eq!(state.object.as_deref(), Some("unrelated"));

    let (_, state) = run(Mode::ChangedBytes);
    assert!(!state.calls.contains(&"DELETE"));

    let (result, state) = run(Mode::MissingPutVersion);
    assert_eq!(
        result,
        Err(Failure::new("cleanup GET version differs from PUT receipt"))
    );
    assert!(!state.calls.contains(&"DELETE"));
    assert!(state.object.is_some());
}

#[test]
fn spec_store_002_refusal() {
    for (name, value) in [
        ("NESSA_S3_ALLOW_SCRATCH_WRITES", "yes"),
        ("NESSA_S3_SCRATCH_BUCKET", "*"),
        ("NESSA_S3_SCRATCH_BUCKET", "bucket.with.dots"),
        ("NESSA_S3_PROVIDER", "unknown"),
        ("AWS_ENDPOINT_URL", "http://127.0.0.1:1234"),
        ("AWS_ENDPOINT_URL", "http://t3.storageapi.dev"),
        ("AWS_ENDPOINT_URL", "https://t3.storageapi.dev.example.com"),
        ("AWS_ENDPOINT_URL", "https://secret@t3.storageapi.dev"),
        ("AWS_ENDPOINT_URL", "https://t3.storageapi.dev?secret"),
        ("AWS_ENDPOINT_URL", "https://t3.storageapi.dev/some-bucket"),
    ] {
        let result = destination::live(|key| {
            if key == name {
                Some(value.into())
            } else {
                settings(key)
            }
        });
        assert!(result.is_err(), "{name}");
    }
    for (provider, endpoint, region) in [
        (
            "r2",
            "https://123456789abcdef0000fedcba9876543.r2.cloudflarestorage.com",
            "auto",
        ),
        (
            "b2",
            "https://s3.us-west-004.backblazeb2.com",
            "us-west-004",
        ),
    ] {
        let result = destination::live(|key| match key {
            "NESSA_S3_PROVIDER" => Some(provider.into()),
            "AWS_ENDPOINT_URL" => Some(endpoint.into()),
            "AWS_REGION" => Some(region.into()),
            _ => settings(key),
        });
        assert!(result.is_ok(), "{provider}");
    }
    assert!(
        destination::live(|key| (key != "AWS_SECRET_ACCESS_KEY")
            .then(|| settings(key))
            .flatten())
        .is_err()
    );
    assert!(destination::floci("http://127.0.0.1:4566").is_err());
    assert!(destination::floci("https://t3.storageapi.dev").is_err());
}

#[test]
fn spec_store_002_failure() {
    let (result, state) = run(Mode::DeleteDenied);
    assert_eq!(
        result.unwrap_err().to_string(),
        "conditional DELETE (HTTP 403)"
    );
    assert_eq!(state.calls, SUCCESS);
    assert!(state.object.is_some());
    let (result, state) = run(Mode::DeleteMarker);
    assert_eq!(
        result,
        Err(Failure::new(
            "cleanup DELETE returned unexpected version metadata"
        ))
    );
    assert_eq!(state.calls, SUCCESS);
    let (result, state) = run(Mode::AcceptedWrite);
    assert!(result.is_err());
    assert_eq!(state.calls, ["LIST", "PUT", "PUT"]);
}
