//! Read-only, version-checked byte range access to an S3 object.
//!
//! Each HEAD or range GET has a 30-second deadline, including retries and
//! response streaming.

use std::env;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::sync::{OnceLock, mpsc};
use std::time::Duration;

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region, StalledStreamProtectionConfig},
    error::SdkError,
};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeDeserializationInterceptorContextRef},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use nessa_storage_core::RangeSource;
use tokio::{
    runtime::{Builder, Runtime},
    time::{Instant, timeout_at},
};
use url::{Host, Url};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// One S3 object, pinned to the length and strong ETag returned by HEAD.
pub struct S3Object {
    client: Client,
    bucket: String,
    key: String,
    size: u64,
    etag: String,
}

impl S3Object {
    /// Opens an S3 object using AWS environment credentials and fetches its metadata.
    ///
    /// Reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`,
    /// and `AWS_REGION` (defaults to `us-east-1`). `AWS_ENDPOINT_URL` overrides the
    /// regional AWS endpoint and uses path-style addressing. HTTP overrides must use
    /// a loopback host.
    pub fn open(bucket: &str, key: &str) -> io::Result<Self> {
        if bucket.is_empty() || key.is_empty() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "S3 bucket and key must be nonempty",
            ));
        }

        let bucket = bucket.to_owned();
        let key = key.to_owned();
        let client = s3_client()?;
        run(REQUEST_TIMEOUT, async move {
            let response = client
                .head_object()
                .bucket(&bucket)
                .key(&key)
                .send()
                .await
                .map_err(|error| request_error("HEAD", error))?;
            let size = response
                .content_length()
                .and_then(|size| u64::try_from(size).ok())
                .ok_or_else(|| invalid_data("S3 HEAD is missing a valid Content-Length"))?;
            let etag = response
                .e_tag()
                .filter(|etag| is_strong_etag(etag))
                .ok_or_else(|| invalid_data("S3 HEAD is missing a strong ETag"))?
                .to_owned();
            Ok(Self {
                client,
                bucket,
                key,
                size,
                etag,
            })
        })
    }

    /// Object length in bytes as observed at open.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Strong ETag as observed at open, including its quotes.
    pub fn etag(&self) -> &str {
        &self.etag
    }
}

impl RangeSource for S3Object {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        if start > end || end > self.size {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "byte range is outside the S3 object",
            ));
        }
        if start == end {
            return Ok(Vec::new());
        }

        let length = usize::try_from(end - start)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "S3 range is too large"))?;
        let last = end - 1;
        let expected_range = format!("bytes {start}-{last}/{}", self.size);
        let request = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .range(format!("bytes={start}-{last}"))
            .if_match(&self.etag);
        let etag = self.etag.clone();

        run(REQUEST_TIMEOUT, async move {
            let mut response = request
                .customize()
                .interceptor(RequirePartialContent)
                .send()
                .await
                .map_err(|error| request_error("range GET", error))?;

            // Some S3-compatible services do not enforce If-Match.
            if response.e_tag() != Some(etag.as_str()) {
                return Err(invalid_data("S3 object ETag changed or is missing"));
            }
            if response.content_range() != Some(expected_range.as_str()) {
                return Err(invalid_data("S3 returned an unexpected Content-Range"));
            }
            if response.content_length() != i64::try_from(length).ok() {
                return Err(invalid_data("S3 returned an unexpected Content-Length"));
            }

            let mut bytes = Vec::new();
            while let Some(chunk) = response.body.next().await {
                let chunk =
                    chunk.map_err(|_| invalid_data("S3 response body ended with an error"))?;
                if chunk.len() > length - bytes.len() {
                    return Err(invalid_data("S3 response body exceeds the requested range"));
                }
                bytes.try_reserve(chunk.len()).map_err(io::Error::other)?;
                bytes.extend_from_slice(&chunk);
            }
            if bytes.len() != length {
                return Err(invalid_data(
                    "S3 response body is shorter than the requested range",
                ));
            }
            Ok(bytes)
        })
    }
}

#[derive(Debug)]
struct RequirePartialContent;

impl Intercept for RequirePartialContent {
    fn name(&self) -> &'static str {
        "RequirePartialContent"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let status = context.response().status().as_u16();
        if (200..300).contains(&status) && status != 206 {
            return Err(invalid_data("S3 did not return Partial Content").into());
        }
        Ok(())
    }
}

fn s3_client() -> io::Result<Client> {
    let get_credentials = |name| {
        read_env(name)?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, format!("set {name}")))
    };
    let credentials = Credentials::new(
        get_credentials("AWS_ACCESS_KEY_ID")?,
        get_credentials("AWS_SECRET_ACCESS_KEY")?,
        read_env("AWS_SESSION_TOKEN")?,
        None,
        "environment",
    );
    let region = read_env("AWS_REGION")?.unwrap_or_else(|| "us-east-1".to_owned());
    let mut config = Config::builder()
        .behavior_version_latest()
        .region(Region::new(region))
        .credentials_provider(credentials)
        // Let the deadline in run report a stalled transfer as TimedOut.
        .stalled_stream_protection(
            StalledStreamProtectionConfig::enabled()
                .grace_period(REQUEST_TIMEOUT)
                .build(),
        );
    if let Some(endpoint) = read_env("AWS_ENDPOINT_URL")? {
        let endpoint = validate_endpoint(&endpoint)?;
        config = config
            .endpoint_url(endpoint.as_str())
            .force_path_style(true);
    }
    Ok(Client::from_conf(config.build()))
}

fn read_env(name: &str) -> io::Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("{name} must be valid UTF-8"),
        )),
    }
}

fn validate_endpoint(value: &str) -> io::Result<Url> {
    let invalid = || io::Error::new(ErrorKind::InvalidInput, "invalid AWS_ENDPOINT_URL");
    let endpoint = Url::parse(value).map_err(|_| invalid())?;
    let loopback = match endpoint.host() {
        Some(Host::Ipv4(addr)) => addr.is_loopback(),
        Some(Host::Ipv6(addr)) => addr.is_loopback(),
        Some(Host::Domain(host)) => host == "localhost",
        None => return Err(invalid()),
    };
    if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && loopback))
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(invalid());
    }
    Ok(endpoint)
}

fn is_strong_etag(value: &str) -> bool {
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .is_some_and(|value| {
            !value.is_empty()
                && value
                    .bytes()
                    .all(|b| b == b'!' || (b'#'..=b'~').contains(&b) || b >= 0x80)
        })
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

fn request_error<E>(
    operation: &'static str,
    error: SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
) -> io::Error {
    let status = error
        .raw_response()
        .map(|response| response.status().as_u16());
    let kind = match status {
        Some(403) => ErrorKind::PermissionDenied,
        Some(404) => ErrorKind::NotFound,
        Some(412 | 416) => ErrorKind::InvalidData,
        _ if matches!(error, SdkError::TimeoutError(_)) => ErrorKind::TimedOut,
        _ => ErrorKind::Other,
    };
    let message = match status {
        Some(412) => "S3 object ETag no longer matches".to_owned(),
        Some(status) => format!("S3 {operation} failed (HTTP {status})"),
        None => format!("S3 {operation} failed"),
    };
    io::Error::new(kind, message)
}

fn run<T: Send + 'static>(
    timeout: Duration,
    request: impl Future<Output = io::Result<T>> + Send + 'static,
) -> io::Result<T> {
    // Use a private runtime so the synchronous API can also be called from a
    // thread that is already running Tokio.
    static RUNTIME: OnceLock<io::Result<Runtime>> = OnceLock::new();
    let runtime = RUNTIME
        .get_or_init(|| {
            Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
        })
        .as_ref()
        .map_err(|error| io::Error::new(error.kind(), error.to_string()))?;

    let deadline = Instant::now() + timeout;
    let (sender, receiver) = mpsc::sync_channel(1);
    runtime.spawn(async move {
        let result = timeout_at(deadline, request)
            .await
            .unwrap_or_else(|_| Err(io::Error::new(ErrorKind::TimedOut, "S3 request timed out")));
        let _ = sender.send(result);
    });
    receiver
        .recv()
        .map_err(|_| io::Error::other("S3 request task stopped"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_timeout_for_an_incomplete_request() {
        let result = run::<()>(Duration::ZERO, std::future::pending());
        assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
    }
}
