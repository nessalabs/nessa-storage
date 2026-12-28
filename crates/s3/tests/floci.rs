//! Run against a local Floci instance with:
//! AWS_ENDPOINT_URL=http://127.0.0.1:4566 AWS_REGION=us-east-1 \
//! AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test \
//! cargo test -p nessa-storage-s3 --test floci -- --ignored

use std::{
    env,
    io::ErrorKind,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    process,
    time::{SystemTime, UNIX_EPOCH},
};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region},
    primitives::ByteStream,
};
use nessa_storage_core::RangeSource;
use nessa_storage_s3::S3Object;

#[test]
#[ignore = "requires Floci at http://127.0.0.1:4566"]
fn reads_only_the_requested_range_and_rejects_changed_objects() {
    let endpoint = "http://127.0.0.1:4566";
    assert_eq!(env::var("AWS_ENDPOINT_URL").as_deref(), Ok(endpoint));
    let sdk = Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(Region::new(
                env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
            ))
            .credentials_provider(Credentials::new(
                env::var("AWS_ACCESS_KEY_ID").unwrap(),
                env::var("AWS_SECRET_ACCESS_KEY").unwrap(),
                env::var("AWS_SESSION_TOKEN").ok(),
                None,
                "environment",
            ))
            .build(),
    );

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let bucket = format!("nessa-storage-test-{}-{now}", process::id());
    let key = "nested/a +%#? café.bin";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(sdk.create_bucket().bucket(&bucket).send())
        .unwrap();
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        // The synchronous RangeSource API also works inside a Tokio context.
        runtime.block_on(async {
            let original = b"abcdefgh";
            let uploaded = sdk
                .put_object()
                .bucket(&bucket)
                .key(key)
                .body(ByteStream::from_static(original))
                .send()
                .await
                .unwrap();
            let object = S3Object::open(&bucket, key).unwrap();
            assert_eq!(object.size(), original.len() as u64);
            assert_eq!(Some(object.etag()), uploaded.e_tag());
            assert_eq!(object.read_range(2, 5).unwrap(), b"cde");
            assert_eq!(object.read_range(7, 8).unwrap(), b"h");
            assert!(object.read_range(8, 8).unwrap().is_empty());
            assert_eq!(
                object.read_range(7, 9).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );

            sdk.put_object()
                .bucket(&bucket)
                .key(key)
                .body(ByteStream::from_static(b"ABCDEFGH"))
                .send()
                .await
                .unwrap();
            assert_eq!(
                object.read_range(2, 5).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            let reopened = S3Object::open(&bucket, key).unwrap();
            assert_ne!(object.etag(), reopened.etag());
            assert_eq!(reopened.read_range(2, 5).unwrap(), b"CDE");
        });
    }));

    let delete_object = runtime.block_on(sdk.delete_object().bucket(&bucket).key(key).send());
    let delete_bucket = runtime.block_on(sdk.delete_bucket().bucket(&bucket).send());
    if let Err(payload) = outcome {
        resume_unwind(payload);
    }
    delete_object.unwrap();
    delete_bucket.unwrap();
}
