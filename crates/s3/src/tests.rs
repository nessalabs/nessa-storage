use std::{
    io::{self, ErrorKind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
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
use nessa_storage_reader::RangeSource;

use crate::{S3Object, aws::AwsTransport};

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
    let transport = AwsTransport::new(sdk, timeout).unwrap();
    let location = "s3://test-bucket/test-key".parse().unwrap();
    S3Object::open_with_transport(&location, transport).unwrap()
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
