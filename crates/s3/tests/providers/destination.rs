use std::{fs::File, io::Read};

use aws_sdk_s3::Config;
use aws_smithy_types::retry::RetryConfig;
use nessa_storage_s3::{S3ProviderOrigin, S3Settings};
use url::Url;

use super::{Check, Failure};

pub(super) struct Destination {
    pub(super) provider: &'static str,
    pub(super) bucket: String,
    pub(super) config: Config,
}

pub(super) fn live(read: impl Fn(&str) -> Option<String>) -> Check<Destination> {
    let required = |name: &'static str| {
        read(name)
            .filter(|value| !value.is_empty())
            .ok_or(Failure::new(name))
    };
    if required("NESSA_S3_ALLOW_SCRATCH_WRITES")? != "1" {
        return Err(Failure::new(
            "set NESSA_S3_ALLOW_SCRATCH_WRITES=1 for a disposable bucket",
        ));
    }
    let provider = match required("NESSA_S3_PROVIDER")?.as_str() {
        "railway" => "railway",
        "r2" => "r2",
        "b2" => "b2",
        _ => return Err(Failure::new("NESSA_S3_PROVIDER must be railway, r2 or b2")),
    };
    let bucket = required("NESSA_S3_SCRATCH_BUCKET")?;
    if !valid_bucket(&bucket) {
        return Err(Failure::new("invalid NESSA_S3_SCRATCH_BUCKET"));
    }
    let region = required("AWS_REGION")?;
    if !region
        .bytes()
        .all(|value| value.is_ascii_alphanumeric() || value == b'-')
    {
        return Err(Failure::new("invalid AWS_REGION"));
    }
    let raw_endpoint = required("AWS_ENDPOINT_URL")?;
    let invalid_endpoint =
        Failure::new("AWS_ENDPOINT_URL must be the named provider's bare HTTPS origin");
    let endpoint = Url::parse(&raw_endpoint).map_err(|_| invalid_endpoint)?;
    let host = endpoint.host_str().ok_or(invalid_endpoint)?;
    if endpoint.scheme() != "https"
        || !valid_provider_origin(provider, &endpoint, host, &region)
        || !(raw_endpoint == format!("https://{host}")
            || raw_endpoint == format!("https://{host}/"))
    {
        return Err(invalid_endpoint);
    }
    let settings = S3Settings::new(
        required("AWS_ACCESS_KEY_ID")?,
        required("AWS_SECRET_ACCESS_KEY")?,
        read("AWS_SESSION_TOKEN").filter(|value| !value.is_empty()),
        Some(region),
        Some(endpoint.as_str()),
    )
    .map_err(|_| invalid_endpoint)?;
    let config = settings
        .client_config(&bucket)
        .map_err(|_| Failure::new("invalid NESSA_S3_SCRATCH_BUCKET"))?
        .retry_config(RetryConfig::disabled())
        .build();
    Ok(Destination {
        provider,
        bucket,
        config,
    })
}

pub(super) fn floci(endpoint: &str) -> Check<Destination> {
    super::floci_endpoint::validate(endpoint).map_err(Failure::new)?;
    let bucket = format!("nessa-storage-{}", nonce()?);
    let settings = S3Settings::new("test".into(), "test".into(), None, None, Some(endpoint))
        .map_err(|_| Failure::new("configure Floci endpoint"))?;
    let config = settings
        .client_config(&bucket)
        .map_err(|_| Failure::new("configure Floci bucket"))?
        .retry_config(RetryConfig::disabled())
        .build();
    Ok(Destination {
        provider: "floci",
        bucket,
        config,
    })
}

pub(super) fn nonce() -> Check<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut bytes))
        .map_err(|_| Failure::new("read scratch nonce"))?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

fn valid_provider_origin(provider: &str, endpoint: &Url, host: &str, region: &str) -> bool {
    match provider {
        "railway" => S3ProviderOrigin::identify(endpoint) == Some(S3ProviderOrigin::Railway),
        "r2" => S3ProviderOrigin::identify(endpoint) == Some(S3ProviderOrigin::R2),
        "b2" => host == format!("s3.{region}.backblazeb2.com"),
        _ => false,
    }
}

fn valid_bucket(bucket: &str) -> bool {
    let edge = |value: u8| value.is_ascii_lowercase() || value.is_ascii_digit();
    let bytes = bucket.as_bytes();
    (3..=63).contains(&bytes.len())
        && edge(bytes[0])
        && edge(bytes[bytes.len() - 1])
        && bytes
            .iter()
            .copied()
            .all(|value| edge(value) || matches!(value, b'-' | b'.'))
        && !bucket.contains("..")
        && bucket.parse::<std::net::Ipv4Addr>().is_err()
}
