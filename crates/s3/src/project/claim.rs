use std::io::{self, ErrorKind};

use aws_sdk_s3::primitives::ByteStream;
use aws_smithy_runtime_api::{
    box_error::BoxError,
    client::{
        interceptors::{Intercept, context::BeforeDeserializationInterceptorContextRef},
        runtime_components::RuntimeComponents,
    },
};
use aws_smithy_types::config_bag::ConfigBag;
use nessa_storage_project::digest;

use super::S3Project;
use crate::aws::{invalid_data, is_strong_etag, range_body, request_error};

pub(super) const CLAIM_SUFFIX: &str = "/.nessa/write-claim";
pub(super) const CLAIM_BYTES: usize = 1 + 32;
const CLASSIC: [u8; CLAIM_BYTES] = [0; CLAIM_BYTES];
const COORDINATED: u8 = 1;

impl S3Project {
    pub(super) fn claim_writes(&self, owner_id: Option<[u8; 32]>) -> io::Result<()> {
        let mut expected = CLASSIC;
        if let Some(owner_id) = owner_id {
            expected[0] = COORDINATED;
            expected[1..].copy_from_slice(&digest(&owner_id));
        }

        if let Some(admitted) = self.admitted.get() {
            return same_claim(admitted, &expected);
        }

        self.claim_remote(expected)?;
        same_claim(self.admitted.get_or_init(|| expected), &expected)
    }

    fn claim_remote(&self, expected: [u8; CLAIM_BYTES]) -> io::Result<()> {
        let request = self
            .transport
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(&self.claim_key)
            .if_none_match("*")
            .body(ByteStream::from(expected.to_vec()));
        let created = self.transport.runtime.run(async move {
            match request.customize().interceptor(RequireOk).send().await {
                Ok(response) => Ok(response.e_tag().is_some_and(is_strong_etag)),
                Err(error) => match error.raw_response().map(|reply| reply.status().as_u16()) {
                    Some(200..=299 | 408 | 409 | 412 | 429 | 500..=599) | None => Ok(false),
                    _ => Err(request_error("project claim PUT", error)),
                },
            }
        });
        match created {
            Ok(true) => Ok(()),
            Ok(false) => self.verify_claim(expected),
            Err(error) if error.kind() == ErrorKind::TimedOut => self.verify_claim(expected),
            Err(error) => Err(error),
        }
    }

    fn verify_claim(&self, expected: [u8; CLAIM_BYTES]) -> io::Result<()> {
        let request = self
            .transport
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&self.claim_key);
        self.transport.runtime.run(async move {
            let response = request
                .customize()
                .interceptor(RequireOk)
                .send()
                .await
                .map_err(|error| request_error("project claim GET", error))?;
            if response.content_range().is_some() {
                return Err(invalid_data("S3 returned a partial project claim"));
            }
            let actual = range_body(response.content_length(), response.body, CLAIM_BYTES).await?;
            if actual != CLASSIC && actual[0] != COORDINATED {
                return Err(invalid_data("S3 returned a malformed project claim"));
            }
            same_claim(&actual, &expected)
        })
    }
}

fn same_claim(actual: &[u8], expected: &[u8; CLAIM_BYTES]) -> io::Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(io::Error::new(
            ErrorKind::AlreadyExists,
            "project already has a different writable mount mode or coordinator owner",
        ))
    }
}

#[derive(Debug)]
struct RequireOk;

impl Intercept for RequireOk {
    fn name(&self) -> &'static str {
        "RequireProjectClaimOk"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let status = context.response().status().as_u16();
        if (201..300).contains(&status) {
            return Err(invalid_data("S3 returned an unexpected project claim status").into());
        }
        Ok(())
    }
}
