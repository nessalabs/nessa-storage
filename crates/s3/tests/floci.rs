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
use nessa_storage_reader::RangeSource;
use nessa_storage_s3::{S3Object, S3Settings};

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn reads_only_the_requested_range_and_rejects_changed_objects() {
    let endpoint = env::var("NESSA_FLOCI_TEST_ENDPOINT").expect("run with scripts/floci.sh test");
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port != 0 && *port != 4566)
        .expect("expected an ephemeral loopback Floci endpoint");
    assert_eq!(endpoint, format!("http://127.0.0.1:{port}"));
    assert_eq!(
        env::var("AWS_ENDPOINT_URL").as_deref(),
        Ok(endpoint.as_str())
    );
    assert_eq!(env::var("AWS_ACCESS_KEY_ID").as_deref(), Ok("test"));
    assert_eq!(env::var("AWS_SECRET_ACCESS_KEY").as_deref(), Ok("test"));
    assert_eq!(env::var("AWS_REGION").as_deref(), Ok("us-east-1"));
    assert!(env::var_os("AWS_SESSION_TOKEN").is_none());

    let settings = S3Settings::new(
        "test".into(),
        "test".into(),
        None,
        Some("us-east-1".into()),
        Some(&endpoint),
    )
    .unwrap();
    let sdk = Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "floci"))
            .build(),
    );

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let bucket = format!("nessa-storage-test-{}-{now}", process::id());
    let key = "nested/a +%#? café.bin";
    let location = format!("s3://{bucket}/{key}").parse().unwrap();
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
            let object = S3Object::open(&location, &settings).unwrap();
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
            let reopened = S3Object::open(&location, &settings).unwrap();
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
