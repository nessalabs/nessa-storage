use std::{fs::File, io::Read};

use aws_sdk_s3::Config;
use aws_sdk_s3::config::{Credentials, Region};
use aws_smithy_types::retry::RetryConfig;
use url::Url;

use super::{Check, Failure};

pub(super) struct Destination {
    pub(super) provider: &'static str,
    pub(super) bucket: String,
    pub(super) config: Config,
}

fn config(endpoint: &str, region: String, credentials: Credentials, path_style: bool) -> Config {
    Config::builder()
        .behavior_version_latest()
        .endpoint_url(endpoint)
        .force_path_style(path_style)
        .region(Region::new(region))
        .credentials_provider(credentials)
        .retry_config(RetryConfig::disabled())
        .build()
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
    if !valid_bucket(&bucket) || (provider == "railway" && bucket.contains('.')) {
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
        || !valid_host(provider, host, &region)
        || !(raw_endpoint == format!("https://{host}")
            || raw_endpoint == format!("https://{host}/"))
    {
        return Err(invalid_endpoint);
    }
    let credentials = Credentials::new(
        required("AWS_ACCESS_KEY_ID")?,
        required("AWS_SECRET_ACCESS_KEY")?,
        read("AWS_SESSION_TOKEN").filter(|value| !value.is_empty()),
        None,
        "scratch",
    );
    Ok(Destination {
        provider,
        bucket,
        config: config(
            endpoint.as_str(),
            region,
            credentials,
            provider != "railway",
        ),
    })
}

pub(super) fn floci(endpoint: &str) -> Check<Destination> {
    super::floci_endpoint::validate(endpoint).map_err(Failure::new)?;
    Ok(Destination {
        provider: "floci",
        bucket: format!("nessa-storage-{}", nonce()?),
        config: config(
            endpoint,
            "us-east-1".into(),
            Credentials::new("test", "test", None, None, "floci"),
            true,
        ),
    })
}

pub(super) fn nonce() -> Check<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut bytes))
        .map_err(|_| Failure::new("read scratch nonce"))?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

fn valid_host(provider: &str, host: &str, region: &str) -> bool {
    match provider {
        "railway" => host == "t3.storageapi.dev",
        "r2" => host
            .strip_suffix(".r2.cloudflarestorage.com")
            .is_some_and(|prefix| {
                let account = prefix
                    .strip_suffix(".eu")
                    .or_else(|| prefix.strip_suffix(".fedramp"))
                    .unwrap_or(prefix);
                account.len() == 32 && account.bytes().all(|value| value.is_ascii_hexdigit())
            }),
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
