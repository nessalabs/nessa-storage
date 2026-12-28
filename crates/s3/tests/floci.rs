use std::{
    env,
    io::ErrorKind,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    process,
    sync::Barrier,
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region},
    primitives::ByteStream,
    types::{Delete, ObjectIdentifier},
};
use nessa_storage_project::{Blob, Entry, Publish, Snapshot, Span, Store, Tree, local_blob};
use nessa_storage_reader::RangeSource;
use nessa_storage_records::encode;
use nessa_storage_s3::{S3Object, S3Project, S3Settings};
use tokio::runtime::Runtime;

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn reads_only_the_requested_range_and_rejects_changed_objects() {
    let endpoint = isolated_endpoint();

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

fn isolated_endpoint() -> String {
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

    endpoint
}

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn project_publishes_one_winner_and_reads_historical_spans() {
    project_fixture(|runtime, sdk, bucket, settings| {
        let location = format!("s3://{bucket}/nested/project").parse().unwrap();
        let alice = S3Project::open(&location, settings).unwrap();
        let bob = S3Project::open(&location, settings).unwrap();
        assert_eq!(alice.latest().unwrap(), Snapshot::empty());
        assert!(alice.revision(1).unwrap().is_none());
        assert!(alice.revision(0).unwrap().is_none());

        let mut large = vec![27; 128 * 1024];
        large[29] = 103;
        let contents = large.clone();
        let wide_tree = (0..4096)
            .map(|index| (format!("directory-{index:04}"), Entry::Directory))
            .chain([
                ("data.bin".to_owned(), file(contents)),
                ("empty".to_owned(), file(Vec::new())),
            ])
            .collect();
        let candidates = [
            Snapshot {
                revision: 1,
                author: "alice".into(),
                tree: wide_tree,
            },
            Snapshot {
                revision: 1,
                author: "bob".into(),
                tree: Tree::from([("data.bin".into(), file(b"bob".to_vec()))]),
            },
        ];
        let expected = candidates
            .iter()
            .map(|candidate| encode(candidate).unwrap().1)
            .collect::<Vec<_>>();
        let barrier = Barrier::new(2);
        let publications = thread::scope(|scope| {
            let first = scope.spawn(|| {
                barrier.wait();
                alice.publish(&candidates[0]).unwrap()
            });
            let second = scope.spawn(|| {
                barrier.wait();
                bob.publish(&candidates[1]).unwrap()
            });
            (first.join().unwrap(), second.join().unwrap())
        });
        let first = match publications {
            (Publish::Created(snapshot), Publish::Occupied) => {
                assert_eq!(snapshot, expected[0]);
                snapshot
            }
            (Publish::Occupied, Publish::Created(snapshot)) => {
                assert_eq!(snapshot, expected[1]);
                snapshot
            }
            _ => panic!("expected exactly one project publication"),
        };
        let reader = S3Project::open(&location, settings).unwrap();
        assert_eq!(reader.latest().unwrap(), first);
        assert!(matches!(
            reader.publish(&candidates[0]).unwrap(),
            Publish::Occupied
        ));
        let historical = stored_span(&first, "data.bin");
        let expected_bytes: &[u8] = if first.author == "alice" {
            &large
        } else {
            b"bob"
        };
        assert_eq!(&*reader.read(historical).unwrap(), expected_bytes);

        let index_candidate = Snapshot {
            revision: 2,
            ..candidates[0].clone()
        };
        let (wide_record, _) = encode(&index_candidate).unwrap();
        assert!(nessa_storage_records::index_size(&wide_record).unwrap() > 65_536);
        let Publish::Created(wide) = alice.publish(&index_candidate).unwrap() else {
            panic!("expected second revision");
        };
        assert_eq!(reader.revision(2).unwrap(), Some(wide.clone()));
        assert_eq!(
            &*reader.read(stored_span(&wide, "data.bin")).unwrap(),
            large
        );
        assert!(reader.read(stored_span(&wide, "empty")).unwrap().is_empty());

        let mut next = first.clone();
        next.revision = 3;
        next.author = "bob".into();
        next.tree.insert("note.txt".into(), file(b"small".to_vec()));
        let Publish::Created(third) = bob.publish(&next).unwrap() else {
            panic!("expected third revision");
        };
        assert_eq!(reader.latest().unwrap(), third);
        assert_eq!(reader.revision(1).unwrap(), Some(first));
        assert_eq!(stored_span(&third, "data.bin"), historical);
        assert_eq!(&*reader.read(historical).unwrap(), expected_bytes);
        assert_eq!(
            &*reader.read(stored_span(&third, "note.txt")).unwrap(),
            b"small"
        );

        let mut corrupt = historical;
        corrupt.digest.fill(0);
        assert_eq!(
            reader.read(corrupt).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
        corrupt = historical;
        corrupt.offset = u64::from(512 * 1024_u32);
        assert_eq!(
            reader.read(corrupt).unwrap_err().kind(),
            ErrorKind::InvalidData
        );

        let unknown_bucket = format!("s3://{bucket}-absent/projects").parse().unwrap();
        let absent = S3Project::open(&unknown_bucket, settings).unwrap();
        assert!(absent.revision(1).is_err());

        let malformed_revision = Snapshot {
            revision: 5,
            author: "alice".into(),
            tree: Tree::new(),
        };
        let (record, _) = encode(&malformed_revision).unwrap();
        runtime
            .block_on(
                sdk.put_object()
                    .bucket(bucket)
                    .key(project_key(4))
                    .body(ByteStream::from(record))
                    .send(),
            )
            .unwrap();
        assert_eq!(
            reader.revision(4).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    });
}

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn project_discovers_latest_beyond_one_listing_page() {
    project_fixture(|runtime, sdk, bucket, settings| {
        let location = format!("s3://{bucket}/nested/project").parse().unwrap();
        runtime.block_on(async {
            let mut writers = tokio::task::JoinSet::new();
            for first in 1..=16 {
                let sdk = sdk.clone();
                let bucket = bucket.to_owned();
                writers.spawn(async move {
                    for revision in (first..=1001).step_by(16) {
                        let snapshot = Snapshot {
                            revision,
                            author: "fixture".into(),
                            tree: Tree::new(),
                        };
                        let (record, _) = encode(&snapshot).unwrap();
                        sdk.put_object()
                            .bucket(&bucket)
                            .key(project_key(revision))
                            .body(ByteStream::from(record))
                            .send()
                            .await
                            .unwrap();
                    }
                });
            }
            while let Some(result) = writers.join_next().await {
                result.unwrap();
            }
        });
        let project = S3Project::open(&location, settings).unwrap();
        assert_eq!(project.latest().unwrap().revision, 1001);
        assert_eq!(project.revision(1).unwrap().unwrap().revision, 1);
        assert!(project.revision(1002).unwrap().is_none());
    });
}

fn file(bytes: Vec<u8>) -> Entry {
    Entry::File {
        blob: local_blob(bytes),
        executable: false,
    }
}

fn stored_span(snapshot: &Snapshot, path: &str) -> Span {
    let Entry::File {
        blob: Blob::Stored(span),
        ..
    } = &snapshot.tree[path]
    else {
        panic!("expected stored file");
    };
    *span
}

fn project_key(revision: u64) -> String {
    format!(
        "nested/project/.nessa/revisions/{:020}",
        u64::MAX - revision
    )
}

fn project_fixture(run: impl FnOnce(&Runtime, &Client, &str, &S3Settings)) {
    let endpoint = isolated_endpoint();
    let settings =
        S3Settings::new("test".into(), "test".into(), None, None, Some(&endpoint)).unwrap();
    let sdk = Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "floci"))
            .build(),
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let bucket = format!("nessa-project-test-{}-{now}", process::id());
    runtime
        .block_on(sdk.create_bucket().bucket(&bucket).send())
        .unwrap();

    let outcome = catch_unwind(AssertUnwindSafe(|| run(&runtime, &sdk, &bucket, &settings)));
    let cleanup = runtime.block_on(delete_fixture(&sdk, &bucket));
    if let Err(payload) = outcome {
        resume_unwind(payload);
    }
    cleanup.unwrap();
}

async fn delete_fixture(sdk: &Client, bucket: &str) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let listing = sdk.list_objects_v2().bucket(bucket).send().await?;
        if listing.contents().is_empty() {
            break;
        }
        let objects = listing
            .contents()
            .iter()
            .map(|entry| {
                ObjectIdentifier::builder()
                    .key(entry.key().unwrap())
                    .build()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let deleted = sdk
            .delete_objects()
            .bucket(bucket)
            .delete(Delete::builder().set_objects(Some(objects)).build()?)
            .send()
            .await?;
        assert!(deleted.errors().is_empty());
    }
    sdk.delete_bucket().bucket(bucket).send().await?;
    Ok(())
}
