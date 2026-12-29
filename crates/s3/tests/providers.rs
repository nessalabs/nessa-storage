use std::{env, fmt, future::Future, time::Duration};

use aws_sdk_s3::{
    Client,
    config::http::HttpResponse,
    error::SdkError,
    operation::{
        get_object::GetObjectOutput,
        put_object::{PutObjectOutput, builders::PutObjectFluentBuilder},
    },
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
use tokio::{runtime, time::timeout};

#[path = "providers/destination.rs"]
mod destination;
#[path = "support/floci_endpoint.rs"]
mod floci_endpoint;
#[path = "providers/spec.rs"]
mod spec;

const DEADLINE: Duration = Duration::from_secs(10);
const RANGE: &str = "bytes=1-4";

type Check<T = ()> = Result<T, Failure>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Failure {
    step: &'static str,
    status: Option<u16>,
}

impl Failure {
    const fn new(step: &'static str) -> Self {
        Self { step, status: None }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(self.step)?;
        if let Some(status) = self.status {
            write!(out, " (HTTP {status})")?;
        }
        Ok(())
    }
}

struct Fixture {
    client: Client,
    bucket: String,
    prefix: String,
    key: String,
    bodies: [Vec<u8>; 2],
}

impl Fixture {
    fn new(client: Client, bucket: String, nonce: &str) -> Self {
        let prefix = format!("nessa-storage-conformance/{nonce}/");
        let key = format!("{prefix}revision");
        Self {
            client,
            bucket,
            prefix,
            key,
            bodies: [
                format!("first:{nonce}").into_bytes(),
                format!("other:{nonce}").into_bytes(),
            ],
        }
    }

    async fn run(&self) -> Check {
        self.list(None, "fresh prefix LIST").await?;
        let mut created = Vec::new();
        let result = self.exercise(&mut created).await;
        let cleanup = self.cleanup(&created).await;
        if let (Err(_), Err(cleanup)) = (&result, &cleanup) {
            eprintln!("Provider fixture cleanup failed at {cleanup}");
        }
        result.and(cleanup)
    }

    async fn exercise(&self, created: &mut Vec<(usize, PutObjectOutput)>) -> Check {
        let first = tokio::spawn(put("first conditional PUT", self.write(0)));
        let second = put("second conditional PUT", self.write(1)).await;
        let first = first
            .await
            .map_err(|_| Failure::new("concurrent PUT worker"))
            .and_then(|result| result);
        let mut rejected = Vec::new();
        for (index, result) in [first, second].into_iter().enumerate() {
            match result {
                Ok(output) => created.push((index, output)),
                Err(error) => {
                    report_uncertain_put(error);
                    rejected.push(error);
                }
            }
        }
        let ([(winner, response)], [loser]) = (created.as_slice(), rejected.as_slice()) else {
            return Err(rejected
                .iter()
                .find(|error| error.status != Some(412))
                .copied()
                .unwrap_or(Failure::new("race did not have exactly one successful PUT")));
        };
        if loser.status != Some(412) {
            return Err(*loser);
        }
        let winner = *winner;
        let validator = response
            .e_tag()
            .filter(|etag| strong_validator(etag))
            .ok_or(Failure::new("PUT missing a strong ETag"))?;
        self.visible(winner, validator).await?;

        let validator = validator.to_owned();
        match put("retry after discarding success", self.write(winner)).await {
            Err(error) if error.status == Some(412) => {}
            Err(error) => {
                report_uncertain_put(error);
                return Err(error);
            }
            Ok(response) => {
                created.push((winner, response));
                return Err(Failure::new(
                    "retry after discarding success overwrote the fixture",
                ));
            }
        }
        self.visible(winner, &validator).await?;

        let stale = if validator == "\"scratch-stale\"" {
            "\"scratch-stale-alternate\""
        } else {
            "\"scratch-stale\""
        };
        let check = sdk(
            "stale If-Match range GET",
            self.client
                .get_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .range(RANGE)
                .if_match(stale)
                .send(),
        )
        .await;
        match check {
            Err(error) if error.status == Some(412) => Ok(()),
            Err(error) => Err(error),
            Ok(_) => Err(Failure::new("stale If-Match range GET succeeded")),
        }
    }

    fn write(&self, index: usize) -> PutObjectFluentBuilder {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .if_none_match("*")
            .body(ByteStream::from(self.bodies[index].clone()))
    }

    async fn visible(&self, index: usize, validator: &str) -> Check {
        let body = self.bodies[index].as_slice();
        self.list(Some((validator, body.len() as i64)), "winner LIST")
            .await?;
        within("matching If-Match range GET", async {
            let response = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .range(RANGE)
                .if_match(validator)
                .customize()
                .interceptor(ExpectedStatus(206))
                .send()
                .await
                .map_err(|error| request_failure("matching If-Match range GET", error))?;
            let content_range = format!("bytes 1-4/{}", body.len());
            if response.content_range() != Some(content_range.as_str()) {
                return Err(Failure::new("range GET returned incorrect Content-Range"));
            }
            read_body(response, validator, &body[1..5]).await
        })
        .await?;
        self.full_get(index, validator, None).await.map(|_| ())
    }

    async fn full_get(
        &self,
        index: usize,
        validator: &str,
        version: Option<&str>,
    ) -> Check<Option<String>> {
        within("full GET", async {
            let response = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .if_match(validator)
                .set_version_id(version.map(str::to_owned))
                .customize()
                .interceptor(ExpectedStatus(200))
                .send()
                .await
                .map_err(|error| request_failure("full GET", error))?;
            if response.content_range().is_some() {
                return Err(Failure::new(
                    "full GET returned incorrect response metadata",
                ));
            }
            let observed_version = response.version_id().map(str::to_owned);
            read_body(response, validator, &self.bodies[index]).await?;
            Ok(observed_version)
        })
        .await
    }

    async fn list(&self, expected: Option<(&str, i64)>, step: &'static str) -> Check {
        let output = sdk(
            step,
            self.client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(&self.prefix)
                .max_keys(2)
                .customize()
                .interceptor(ExpectedStatus(200))
                .send(),
        )
        .await?;
        let matches = match (expected, output.contents()) {
            (None, []) => true,
            (Some((validator, length)), [object]) => {
                object.key() == Some(self.key.as_str())
                    && object.e_tag() == Some(validator)
                    && object.size() == Some(length)
            }
            _ => false,
        };
        if matches && output.is_truncated() == Some(false) {
            Ok(())
        } else {
            Err(Failure::new(step))
        }
    }

    async fn cleanup(&self, created: &[(usize, PutObjectOutput)]) -> Check {
        if created.is_empty() {
            return Ok(());
        }
        let mut removed_versions = Vec::new();
        let mut failed = None;
        for (index, receipt) in created.iter().rev() {
            let version = receipt.version_id();
            if removed_versions.contains(&version) {
                continue;
            }
            match self.delete(*index, receipt).await {
                Ok(()) => removed_versions.push(version),
                Err(error) => failed = Some(error),
            }
        }
        let listing = self.list(None, "cleanup LIST").await;
        if let Some(error) = failed
            && created
                .iter()
                .any(|(_, receipt)| !removed_versions.contains(&receipt.version_id()))
        {
            return Err(error);
        }
        listing
    }

    async fn delete(&self, index: usize, receipt: &PutObjectOutput) -> Check {
        let validator = receipt
            .e_tag()
            .filter(|etag| strong_validator(etag))
            .ok_or(Failure::new("cleanup needs a strong PUT ETag"))?;
        let version = receipt.version_id();
        let observed_version = self.full_get(index, validator, version).await?;
        if observed_version.as_deref() != version {
            return Err(Failure::new("cleanup GET version differs from PUT receipt"));
        }
        let response = sdk(
            "conditional DELETE",
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(&self.key)
                .if_match(validator)
                .set_version_id(version.map(str::to_owned))
                .customize()
                .interceptor(ExpectedStatus(204))
                .send(),
        )
        .await?;
        if response.delete_marker() == Some(true)
            || response
                .version_id()
                .is_some_and(|deleted| Some(deleted) != version)
        {
            return Err(Failure::new(
                "cleanup DELETE returned unexpected version metadata",
            ));
        }
        Ok(())
    }
}

async fn read_body(mut output: GetObjectOutput, validator: &str, expected: &[u8]) -> Check {
    let mismatch = Failure::new("GET disagrees with the acknowledged fixture");
    if output.e_tag() != Some(validator) || output.content_length() != Some(expected.len() as i64) {
        return Err(mismatch);
    }
    let mut unread = expected;
    while let Some(chunk) = output.body.next().await {
        let chunk = chunk.map_err(|_| Failure::new("read GET response body"))?;
        unread = unread.strip_prefix(chunk.as_ref()).ok_or(mismatch)?;
    }
    if unread.is_empty() {
        Ok(())
    } else {
        Err(mismatch)
    }
}

fn strong_validator(etag: &str) -> bool {
    etag.strip_prefix('"')
        .and_then(|inner| inner.strip_suffix('"'))
        .is_some_and(|inner| {
            !inner.is_empty()
                && inner
                    .bytes()
                    .all(|byte| byte == b'!' || (b'#'..=b'~').contains(&byte) || byte >= 0x80)
        })
}

async fn put(step: &'static str, request: PutObjectFluentBuilder) -> Check<PutObjectOutput> {
    sdk(
        step,
        request.customize().interceptor(ExpectedStatus(200)).send(),
    )
    .await
}

async fn within<T>(step: &'static str, operation: impl Future<Output = Check<T>>) -> Check<T> {
    timeout(DEADLINE, operation)
        .await
        .map_err(|_| Failure::new(step))?
}

async fn sdk<T, E>(
    step: &'static str,
    operation: impl Future<Output = Result<T, SdkError<E, HttpResponse>>>,
) -> Check<T> {
    within(step, async {
        operation
            .await
            .map_err(|error| request_failure(step, error))
    })
    .await
}

fn request_failure<E>(step: &'static str, error: SdkError<E, HttpResponse>) -> Failure {
    Failure {
        step,
        status: error
            .raw_response()
            .map(|response| response.status().as_u16()),
    }
}

fn report_uncertain_put(failure: Failure) {
    if failure
        .status
        .is_none_or(|status| matches!(status, 200..=299 | 409 | 500..=599))
    {
        eprintln!("No creation receipt for {failure}. Unacknowledged scratch objects may remain.");
    }
}

#[derive(Debug)]
struct ExpectedStatus(u16);

impl Intercept for ExpectedStatus {
    fn name(&self) -> &'static str {
        "ExpectedConformanceStatus"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let status = context.response().status().as_u16();
        if (200..300).contains(&status) && status != self.0 {
            return Err("operation returned an unexpected success status".into());
        }
        Ok(())
    }
}

fn run(floci: bool) -> Check {
    let destination = if floci {
        let endpoint = env::var("NESSA_FLOCI_TEST_ENDPOINT")
            .map_err(|_| Failure::new("run with scripts/floci.sh test"))?;
        destination::floci(&endpoint)?
    } else {
        destination::live(|key| env::var(key).ok())?
    };
    let fixture = Fixture::new(
        Client::from_conf(destination.config),
        destination.bucket,
        &destination::nonce()?,
    );
    let runtime = runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Failure::new("create provider probe runtime"))?;
    runtime.block_on(async {
        if floci {
            sdk(
                "create local Floci fixture bucket",
                fixture
                    .client
                    .create_bucket()
                    .bucket(&fixture.bucket)
                    .send(),
            )
            .await?;
        }
        let result = fixture.run().await;
        let cleanup = if floci {
            sdk(
                "delete local Floci fixture bucket",
                fixture
                    .client
                    .delete_bucket()
                    .bucket(&fixture.bucket)
                    .send(),
            )
            .await
            .map(|_| ())
        } else {
            Ok(())
        };
        if let (Err(_), Err(cleanup)) = (&result, &cleanup) {
            eprintln!("Provider fixture cleanup failed at {cleanup}");
        }
        result.and(cleanup)
    })?;
    println!("{} provider conformance passed", destination.provider);
    Ok(())
}

#[test]
#[ignore = "run with just test providers and explicit scratch settings"]
fn live_scratch_bucket() {
    if let Err(error) = run(false) {
        panic!("Live provider conformance failed at {error}");
    }
}

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn floci_scratch_bucket() {
    if let Err(error) = run(true) {
        panic!("Floci provider conformance failed at {error}");
    }
}
