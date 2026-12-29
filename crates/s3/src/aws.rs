use std::{
    io::{self, ErrorKind},
    ops::Range,
    time::Duration,
};

use aws_sdk_s3::{
    Client, Config,
    config::{Builder, Credentials, Region, StalledStreamProtectionConfig},
    error::SdkError,
    primitives::ByteStream,
};
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeDeserializationInterceptorContextRef},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use nessa_storage_core::ObjectLocation;
use url::{Host, Url};

use crate::runtime::RequestRuntime;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

pub(super) struct Metadata {
    pub size: u64,
    pub etag: String,
}

pub(super) struct AwsTransport {
    pub(super) client: Client,
    pub(super) runtime: RequestRuntime,
}

impl AwsTransport {
    pub fn from_settings(settings: &S3Settings, bucket: &str) -> io::Result<Self> {
        let client = Client::from_conf(settings.client_config(bucket)?.build());
        Self::new(client, REQUEST_TIMEOUT)
    }

    pub fn new(client: Client, timeout: Duration) -> io::Result<Self> {
        Ok(Self {
            client,
            runtime: RequestRuntime::new(timeout)?,
        })
    }

    pub fn head(&self, location: &ObjectLocation) -> io::Result<Metadata> {
        let request = self
            .client
            .head_object()
            .bucket(location.bucket())
            .key(location.key());
        self.runtime.run(async move {
            let response = request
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
            Ok(Metadata { size, etag })
        })
    }

    pub fn read_range(
        &self,
        bucket: &str,
        key: &str,
        etag: &str,
        range: Range<u64>,
        size: u64,
    ) -> io::Result<Vec<u8>> {
        let Range { start, end } = range;
        let length = usize::try_from(end - start)
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "S3 range is too large"))?;
        let last = end - 1;
        let expected_range = format!("bytes {start}-{last}/{size}");
        let request = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .range(format!("bytes={start}-{last}"))
            .if_match(etag);
        let etag = etag.to_owned();

        self.runtime.run(async move {
            let response = request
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
            range_body(response.content_length(), response.body, length).await
        })
    }
}

pub(super) async fn range_body(
    content_length: Option<i64>,
    mut body: ByteStream,
    length: usize,
) -> io::Result<Vec<u8>> {
    if content_length != i64::try_from(length).ok() {
        return Err(invalid_data("S3 returned an unexpected Content-Length"));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|_| invalid_data("S3 response body ended with an error"))?;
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
}

#[derive(Debug)]
pub(super) struct RequirePartialContent;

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

/// An endpoint origin with provider-specific S3 defaults.
#[derive(Clone, Copy, Eq, PartialEq)]
pub enum S3ProviderOrigin {
    Railway,
    R2,
}

impl S3ProviderOrigin {
    /// Identifies the provider of a bare, normalized HTTPS origin.
    pub fn identify(endpoint: &Url) -> Option<Self> {
        if endpoint.scheme() != "https"
            || endpoint.port().is_some()
            || endpoint.path() != "/"
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return None;
        }
        let host = endpoint.host_str()?;
        if host == "t3.storageapi.dev" {
            return Some(Self::Railway);
        }
        let prefix = host.strip_suffix(".r2.cloudflarestorage.com")?;
        let account = prefix
            .strip_suffix(".eu")
            .or_else(|| prefix.strip_suffix(".fedramp"))
            .unwrap_or(prefix);
        (account.len() == 32 && account.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .then_some(Self::R2)
    }
}

pub struct S3Settings {
    credentials: Credentials,
    region: Region,
    endpoint: Option<Url>,
    railway: bool,
}

impl S3Settings {
    pub fn new(
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
        region: Option<String>,
        endpoint: Option<&str>,
    ) -> io::Result<Self> {
        if access_key_id.is_empty() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "set AWS_ACCESS_KEY_ID",
            ));
        }
        if secret_access_key.is_empty() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "set AWS_SECRET_ACCESS_KEY",
            ));
        }
        let endpoint = endpoint.map(validate_endpoint).transpose()?;
        let provider = endpoint.as_ref().and_then(S3ProviderOrigin::identify);
        let default_region = if provider.is_some() {
            "auto"
        } else {
            "us-east-1"
        };
        Ok(Self {
            credentials: Credentials::new(
                access_key_id,
                secret_access_key,
                session_token,
                None,
                "explicit",
            ),
            region: Region::new(region.unwrap_or_else(|| default_region.to_owned())),
            endpoint,
            railway: provider == Some(S3ProviderOrigin::Railway),
        })
    }

    pub fn endpoint(&self) -> Option<&str> {
        self.endpoint.as_ref().map(Url::as_str)
    }

    pub fn region(&self) -> &str {
        self.region.as_ref()
    }

    /// Builds the SDK configuration for requests to the supplied bucket.
    pub fn client_config(&self, bucket: &str) -> io::Result<Builder> {
        if self.endpoint.is_some() && (bucket.ends_with("--x-s3") || bucket.ends_with("--xa-s3")) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "S3 Express bucket names require the native AWS endpoint",
            ));
        }
        if self.railway && !valid_railway_bucket(bucket) {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "invalid bucket name for Railway virtual-hosted S3 addressing",
            ));
        }
        let mut config = Config::builder()
            .behavior_version_latest()
            .region(self.region.clone())
            .credentials_provider(self.credentials.clone())
            // Let the deadline in run report a stalled transfer as TimedOut.
            .stalled_stream_protection(
                StalledStreamProtectionConfig::enabled()
                    .grace_period(REQUEST_TIMEOUT)
                    .build(),
            );
        if let Some(endpoint) = &self.endpoint {
            config = config
                .endpoint_url(endpoint.as_str())
                .force_path_style(!self.railway);
        }
        Ok(config)
    }
}

fn valid_railway_bucket(bucket: &str) -> bool {
    let bytes = bucket.as_bytes();
    let edge = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    (3..=63).contains(&bytes.len())
        && edge(bytes[0])
        && edge(bytes[bytes.len() - 1])
        && bytes.iter().copied().all(|byte| edge(byte) || byte == b'-')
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

pub(super) fn is_strong_etag(value: &str) -> bool {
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

pub(super) fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

pub(super) fn request_error<E>(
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
