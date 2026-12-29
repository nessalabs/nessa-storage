use std::io::ErrorKind;

use super::{
    AwsTransport, Client, HttpConnector, HttpConnectorFuture, HttpRequest, RangeSource,
    RetryConfig, S3Object, S3Project, SdkBody, SharedHttpConnector, Store, TEST_TIMEOUT,
    http_client_fn, response,
};
use crate::{ProjectCacheBudget, S3Settings};

const RAILWAY: &str = "https://t3.storageapi.dev";
const R2: &str = "https://123456789abcdef0000fedcba9876543.r2.cloudflarestorage.com";

#[derive(Debug)]
struct SignedRequests {
    bucket_url: &'static str,
    signing_region: &'static str,
}

impl HttpConnector for SignedRequests {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        assert!(
            request.headers().get("authorization").is_some_and(|value| {
                value.starts_with("AWS4-HMAC-SHA256 ")
                    && value.contains(&format!("/{}/s3/aws4_request,", self.signing_region))
            }),
            "unexpected signing scope"
        );
        let (url, query) = request.uri().split_once('?').unwrap_or((request.uri(), ""));
        let response = match request.method() {
            "HEAD" => {
                assert_eq!(url, format!("{}payload", self.bucket_url));
                response(
                    200,
                    [("etag", "\"v1\""), ("content-length", "4")],
                    SdkBody::empty(),
                )
            }
            "GET" if query.split('&').any(|part| part == "list-type=2") => {
                assert_eq!(url, self.bucket_url);
                assert!(
                    query
                        .split('&')
                        .any(|part| part.starts_with("prefix=project"))
                );
                response(
                    200,
                    [],
                    SdkBody::from(
                        "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                    ),
                )
            }
            "GET" => {
                assert_eq!(url, format!("{}payload", self.bucket_url));
                assert_eq!(request.headers().get("range"), Some("bytes=1-2"));
                assert_eq!(request.headers().get("if-match"), Some("\"v1\""));
                response(
                    206,
                    [
                        ("etag", "\"v1\""),
                        ("content-length", "2"),
                        ("content-range", "bytes 1-2/4"),
                    ],
                    SdkBody::from("xy"),
                )
            }
            "PUT" => {
                assert_eq!(
                    url,
                    format!("{}project/.nessa/write-claim", self.bucket_url)
                );
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                response(200, [("etag", "\"claim\"")], SdkBody::empty())
            }
            _ => panic!("unexpected S3 operation"),
        };
        HttpConnectorFuture::ready(Ok(response))
    }
}

fn settings(endpoint: Option<&str>, region: Option<&str>) -> S3Settings {
    S3Settings::new(
        "fixture".into(),
        "fixture".into(),
        None,
        region.map(str::to_owned),
        endpoint,
    )
    .unwrap()
}

fn check_requests(
    endpoint: Option<&str>,
    region: Option<&str>,
    bucket: &str,
    bucket_url: &'static str,
    signing_region: &'static str,
) {
    let settings = settings(endpoint, region);
    let connector = SharedHttpConnector::new(SignedRequests {
        bucket_url,
        signing_region,
    });
    let config = settings
        .client_config(bucket)
        .unwrap()
        .http_client(http_client_fn(move |_, _| connector.clone()))
        .retry_config(RetryConfig::disabled())
        .build();
    let transport = || AwsTransport::new(Client::from_conf(config.clone()), TEST_TIMEOUT).unwrap();

    let object = format!("s3://{bucket}/payload").parse().unwrap();
    let object = S3Object::open_with_transport(&object, transport()).unwrap();
    assert_eq!(object.read_range(1, 3).unwrap(), b"xy");

    let project = format!("s3://{bucket}/project").parse().unwrap();
    let project = S3Project::with_transport(&project, transport(), ProjectCacheBudget::default());
    assert_eq!(project.latest().unwrap().revision, 0);
    project.claim(None).unwrap();
}

#[test]
fn spec_addr_001_railway() {
    for endpoint in [RAILWAY, "https://T3.STORAGEAPI.DEV:443/"] {
        check_requests(
            Some(endpoint),
            None,
            "fixture",
            "https://fixture.t3.storageapi.dev/",
            "auto",
        );
    }
}

#[test]
fn spec_addr_002_invalid_bucket() {
    let settings = settings(Some(RAILWAY), None);
    for bucket in [
        "bucket.with.dots",
        "UPPER",
        "ab",
        "-edge",
        "edge-",
        &"a".repeat(64),
    ] {
        let error = AwsTransport::from_settings(&settings, bucket)
            .err()
            .expect("Railway bucket should be refused");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            "invalid bucket name for Railway virtual-hosted S3 addressing"
        );
    }
}

#[test]
fn spec_addr_003_r2() {
    for (endpoint, bucket_url) in [
        (
            R2,
            "https://123456789abcdef0000fedcba9876543.r2.cloudflarestorage.com/bucket.with.dots/",
        ),
        (
            "https://123456789abcdef0000fedcba9876543.eu.r2.cloudflarestorage.com",
            "https://123456789abcdef0000fedcba9876543.eu.r2.cloudflarestorage.com/bucket.with.dots/",
        ),
        (
            "https://123456789abcdef0000fedcba9876543.fedramp.r2.cloudflarestorage.com",
            "https://123456789abcdef0000fedcba9876543.fedramp.r2.cloudflarestorage.com/bucket.with.dots/",
        ),
    ] {
        check_requests(Some(endpoint), None, "bucket.with.dots", bucket_url, "auto");
    }
}

#[test]
fn spec_addr_004_custom() {
    for (endpoint, bucket_url) in [
        ("http://127.0.0.1:4566", "http://127.0.0.1:4566/fixture/"),
        (
            "https://t3.storageapi.dev.example.com",
            "https://t3.storageapi.dev.example.com/fixture/",
        ),
        (
            "https://t3.storageapi.dev/prefix/",
            "https://t3.storageapi.dev/prefix/fixture/",
        ),
        (
            "https://t3.storageapi.dev:8443",
            "https://t3.storageapi.dev:8443/fixture/",
        ),
        (
            "https://wrong.r2.cloudflarestorage.com",
            "https://wrong.r2.cloudflarestorage.com/fixture/",
        ),
    ] {
        check_requests(Some(endpoint), None, "fixture", bucket_url, "us-east-1");
    }
}

#[test]
fn spec_addr_005_aws() {
    check_requests(
        None,
        None,
        "fixture",
        "https://fixture.s3.us-east-1.amazonaws.com/",
        "us-east-1",
    );
}

#[test]
fn spec_addr_005_explicit_region() {
    check_requests(
        None,
        Some("us-west-2"),
        "fixture",
        "https://fixture.s3.us-west-2.amazonaws.com/",
        "us-west-2",
    );
    check_requests(
        Some(RAILWAY),
        Some("us-east-1"),
        "fixture",
        "https://fixture.t3.storageapi.dev/",
        "us-east-1",
    );
    check_requests(
        Some(R2),
        Some("us-east-1"),
        "fixture",
        "https://123456789abcdef0000fedcba9876543.r2.cloudflarestorage.com/fixture/",
        "us-east-1",
    );
}

#[test]
fn spec_addr_006_s3_express() {
    for bucket in ["fixture--usw2-az1--x-s3", "fixture--usw2-az1--xa-s3"] {
        assert!(
            settings(None, Some("us-west-2"))
                .client_config(bucket)
                .is_ok()
        );
        for endpoint in [RAILWAY, R2, "http://127.0.0.1:4566"] {
            let error = settings(Some(endpoint), None)
                .client_config(bucket)
                .expect_err("custom endpoints must refuse S3 Express bucket names");
            assert_eq!(error.kind(), ErrorKind::InvalidInput);
            assert_eq!(
                error.to_string(),
                "S3 Express bucket names require the native AWS endpoint"
            );
        }
    }
}
