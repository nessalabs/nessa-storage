use std::{
    env,
    io::ErrorKind,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    process,
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region},
    primitives::ByteStream,
    types::{Delete, ObjectIdentifier},
};
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, Journal, ProjectRoot, Publish, Snapshot, Span, Store, Tree,
    Workspace, chunks_blob, local_blob, read_range,
};
use nessa_storage_reader::RangeSource;
use nessa_storage_records::{decode, encode, index_size};
use nessa_storage_s3::{S3Object, S3Project, S3Settings};
use tokio::runtime::Runtime;

mod support;
use support::EncodedJournal;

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

    let bucket = fixture_bucket();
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

fn fixture_bucket() -> String {
    static NEXT_BUCKET: AtomicUsize = AtomicUsize::new(0);
    let sequence = NEXT_BUCKET.fetch_add(1, Ordering::Relaxed);
    format!("nessa-storage-test-{}-{sequence}", process::id())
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
fn project_claims_one_writer_mode_without_hiding_revisions() {
    project_fixture(|runtime, sdk, bucket, settings| {
        for (prefix, first, second) in [
            ("coordinator", Some([7; 32]), Some([14; 32])),
            ("mixed", None, Some([7; 32])),
        ] {
            let location = format!("s3://{bucket}/{prefix}").parse().unwrap();
            let project = || S3Project::open(&location, settings).unwrap();
            let snapshot = Snapshot {
                revision: 1,
                author: "fixture".into(),
                tree: Tree::new(),
            };
            let (record, stored) = encode(&snapshot).unwrap();
            runtime
                .block_on(
                    sdk.put_object()
                        .bucket(bucket)
                        .key(format!("{prefix}/.nessa/revisions/{:020}", u64::MAX - 1))
                        .body(ByteStream::from(record))
                        .send(),
                )
                .unwrap();
            let a = project();
            let b = project();
            let ready = Barrier::new(2);
            let outcomes = thread::scope(|scope| {
                let a = scope.spawn(|| {
                    ready.wait();
                    a.claim(first)
                });
                let b = scope.spawn(|| {
                    ready.wait();
                    b.claim(second)
                });
                (a.join().unwrap(), b.join().unwrap())
            });
            let winner = match outcomes {
                (Ok(()), Err(error)) if error.kind() == ErrorKind::AlreadyExists => first,
                (Err(error), Ok(())) if error.kind() == ErrorKind::AlreadyExists => second,
                unexpected => panic!("expected one claim winner, got {unexpected:?}"),
            };
            let reopened = project();
            let Err(error) = reopened.publish(&snapshot) else {
                panic!("fresh project published without a claim");
            };
            assert_eq!(error.kind(), ErrorKind::PermissionDenied);
            assert_eq!(reopened.latest().unwrap(), stored);
            assert_eq!(reopened.revision(1).unwrap(), Some(stored));
            reopened.claim(winner).unwrap();
            let next = Snapshot {
                revision: 2,
                ..snapshot
            };
            assert!(matches!(
                reopened.publish(&next).unwrap(),
                Publish::Created(_)
            ));
        }
    });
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
        alice.claim(None).unwrap();
        bob.claim(None).unwrap();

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
        reader.claim(None).unwrap();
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
fn project_reuses_directory_pages_and_reconstructs_history() {
    project_fixture(|runtime, sdk, bucket, settings| {
        let location = format!("s3://{bucket}/nested/project").parse().unwrap();
        let writer = S3Project::open(&location, settings).unwrap();
        writer.claim(None).unwrap();
        let mut tree = Tree::new();
        for directory in 0..50_u8 {
            let name = format!("directory-{directory:02}");
            tree.insert(name.clone(), Entry::Directory);
            for file_number in 0..50_u8 {
                tree.insert(
                    format!("{name}/file-{file_number:02}.txt"),
                    file(vec![directory, file_number]),
                );
            }
        }
        let initial = Snapshot {
            revision: 1,
            author: "alice".into(),
            tree,
        };
        let Publish::Created(first) = writer.publish(&initial).unwrap() else {
            panic!("expected first revision");
        };

        let edits: [(&str, &[u8], bool); 2] = [
            ("directory-25/file-03.txt", b"edited", false),
            ("directory-25/file-04.txt", b"run", true),
        ];
        let mut candidate = Snapshot {
            revision: 2,
            ..first.clone()
        };
        for (path, contents, executable) in edits {
            candidate.tree.insert(
                path.into(),
                Entry::File {
                    blob: local_blob(contents.to_vec()),
                    executable,
                },
            );
        }
        let flat_record = encode(&candidate).unwrap().0;
        let flat_index_bytes = index_size(&flat_record).unwrap() as u64;
        let Publish::Created(second) = writer.publish(&candidate).unwrap() else {
            panic!("expected second revision");
        };

        let object_size = |revision| {
            runtime
                .block_on(
                    sdk.head_object()
                        .bucket(bucket)
                        .key(project_key(revision))
                        .send(),
                )
                .unwrap()
                .content_length()
                .unwrap() as u64
        };
        let (first_bytes, second_bytes) = (object_size(1), object_size(2));
        assert!(
            second_bytes < first_bytes / 2 && second_bytes < flat_index_bytes / 2,
            "expected page reuse, got {first_bytes} initial bytes, {second_bytes} changed bytes, and {flat_index_bytes} flat index bytes"
        );

        let peer = S3Project::open(&location, settings).unwrap();
        assert_eq!(peer.latest().unwrap(), second);
        for (path, contents, executable) in edits {
            let span = stored_span(&second, path);
            assert_eq!(span.revision, 2);
            assert_eq!(&*peer.read(span).unwrap(), contents);
            candidate.tree.insert(
                path.into(),
                Entry::File {
                    blob: Blob::Stored(span),
                    executable,
                },
            );
        }
        assert_eq!(second, candidate);

        let historical = peer.revision(1).unwrap().unwrap();
        assert_eq!(historical, first);
        for (path, entry) in &initial.tree {
            if let Entry::File {
                blob: Blob::Local { data, .. },
                ..
            } = entry
            {
                assert_eq!(
                    &*peer.read(stored_span(&historical, path)).unwrap(),
                    &**data,
                    "{path}"
                );
            }
        }

        let removed = "directory-04/file-12.txt";
        let added = "directory-46/file-12-extra.txt";
        let mut candidate = Snapshot {
            revision: 3,
            ..second.clone()
        };
        assert!(candidate.tree.remove(removed).is_some());
        assert!(
            candidate
                .tree
                .insert(added.into(), file(b"added".to_vec()))
                .is_none()
        );
        let Publish::Created(third) = writer.publish(&candidate).unwrap() else {
            panic!("expected third revision");
        };
        let current = peer.latest().unwrap();
        assert_eq!(current, third);
        let inserted = stored_span(&current, added);
        assert_eq!(inserted.revision, 3);
        assert_eq!(&*peer.read(inserted).unwrap(), b"added");
        candidate
            .tree
            .insert(added.into(), file_blob(Blob::Stored(inserted)));
        assert_eq!(current, candidate);
        assert_eq!(peer.revision(2).unwrap(), Some(second));
        assert_eq!(
            &*peer.read(stored_span(&historical, removed)).unwrap(),
            &[4, 12]
        );
    });
}

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn recovers_sparse_edit_and_publishes_paged_revision() {
    project_fixture(|runtime, sdk, bucket, settings| {
        let location = format!("s3://{bucket}/nested/project").parse().unwrap();
        let project = || Arc::new(S3Project::open(&location, settings).unwrap());
        let initial = Snapshot {
            revision: 1,
            author: "alice".into(),
            tree: (0..2048_u64)
                .map(|id| (format!("file-{id:04}.bin"), file(id.to_le_bytes().to_vec())))
                .collect(),
        };
        let writer = project();
        writer.claim(None).unwrap();
        assert!(matches!(
            writer.publish(&initial).unwrap(),
            Publish::Created(_)
        ));
        let ProjectRoot::Paged(index) = writer.clone().open_index(Some(1)).unwrap().unwrap() else {
            panic!("expected a paged project");
        };
        let first = index.scan("file-0000.bin", 2).unwrap();
        assert_eq!(
            first.keys().map(String::as_str).collect::<Vec<_>>(),
            ["file-0000.bin", "file-0001.bin"]
        );
        let path = "file-2047.bin";
        let untouched = "file-0000.bin";
        let before = Tree::from([(path.into(), index.get(path).unwrap().unwrap())]);
        let patch = Tree::from([(path.into(), file(b"edited file".to_vec()))]);

        let journal = Arc::new(EncodedJournal::default());
        let workspace = Workspace::open(writer, journal.clone(), "bob".into()).unwrap();
        assert!(workspace.stage(&before, &patch).unwrap().is_empty());
        let pending = journal.load().unwrap().unwrap();
        assert_eq!(pending.base.tree, before);
        assert_eq!(pending.local, patch);
        assert_eq!(pending.sparse_base, Some(index.fingerprint()));
        drop(workspace);
        drop(index);

        let journal = Arc::new(journal.reopen());
        let writer = project();
        let workspace = Workspace::open(writer.clone(), journal.clone(), "bob".into()).unwrap();
        writer.claim(None).unwrap();
        assert_eq!(
            workspace.view().get(path).unwrap().as_ref(),
            patch.get(path)
        );
        assert_eq!(workspace.sync().unwrap(), 2);
        assert!(journal.load().unwrap().is_none());
        drop(workspace);

        let size = |revision| {
            runtime
                .block_on(
                    sdk.head_object()
                        .bucket(bucket)
                        .key(project_key(revision))
                        .send(),
                )
                .unwrap()
                .content_length()
                .unwrap()
        };
        assert!(size(2) < size(1) / 2);

        let cold = project();
        let latest = cold.clone().open_index(None).unwrap().unwrap();
        assert_eq!(latest.revision(), 2);
        let historical = cold.clone().open_index(Some(1)).unwrap().unwrap();
        for (root, path, expected) in [
            (&latest, path, b"edited file".as_slice()),
            (&latest, untouched, &0_u64.to_le_bytes()),
            (&historical, path, &2047_u64.to_le_bytes()),
        ] {
            let Some(Entry::File { blob, .. }) = root.get(path).unwrap() else {
                panic!("expected {path}");
            };
            assert_eq!(
                read_range(&*cold, &blob, 0, expected.len()).unwrap(),
                expected
            );
            assert_eq!(blob.size(), expected.len() as u64);
        }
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

#[test]
#[ignore = "run with scripts/floci.sh test"]
fn project_uploads_one_changed_chunk_and_keeps_historical_contents() {
    project_fixture(|runtime, sdk, bucket, settings| {
        let location = format!("s3://{bucket}/nested/project").parse().unwrap();
        let writer = S3Project::open(&location, settings).unwrap();
        writer.claim(None).unwrap();
        let reader = S3Project::open(&location, settings).unwrap();
        let pieces = 32;
        let original = (0..pieces)
            .flat_map(|piece| std::iter::repeat_n(piece as u8, CHUNK_BYTES))
            .collect::<Vec<_>>();
        let blob = chunks_blob(
            original
                .as_chunks::<CHUNK_BYTES>()
                .0
                .iter()
                .map(|piece| local_blob(piece.to_vec()))
                .collect(),
        )
        .unwrap();
        let initial = Snapshot {
            revision: 1,
            author: "alice".into(),
            tree: Tree::from([("data.bin".into(), file_blob(blob))]),
        };
        let Publish::Created(_) = writer.publish(&initial).unwrap() else {
            panic!("expected first publication");
        };

        let previous = writer.revision(1).unwrap().unwrap();
        let old_file = revision_file(&previous);
        let mut parts = old_file.parts().to_vec();
        let changed = 9;
        let start = changed * CHUNK_BYTES;
        let mut piece = read_range(&writer, old_file, start as u64, CHUNK_BYTES).unwrap();
        piece[4096..8192].fill(249);
        parts[changed] = local_blob(piece.clone());
        let candidate = Snapshot {
            revision: 2,
            author: "bob".into(),
            tree: Tree::from([("data.bin".into(), file_blob(chunks_blob(parts).unwrap()))]),
        };
        let Publish::Created(_) = writer.publish(&candidate).unwrap() else {
            panic!("expected second publication");
        };

        let key = project_key(2);
        let (length, record) = runtime.block_on(async {
            let head = sdk
                .head_object()
                .bucket(bucket)
                .key(&key)
                .send()
                .await
                .unwrap();
            let get = sdk
                .get_object()
                .bucket(bucket)
                .key(&key)
                .send()
                .await
                .unwrap();
            let body = get.body.collect().await.unwrap().into_bytes();
            (head.content_length().unwrap() as usize, body)
        });
        assert_eq!(length, record.len());
        assert_eq!(length - index_size(&record).unwrap(), CHUNK_BYTES);
        assert_eq!(&record[..CHUNK_BYTES], piece);
        let current = reader.latest().unwrap();
        assert_eq!(current, decode(&record, length as u64, 2).unwrap());
        let new_file = revision_file(&current);
        assert_eq!(new_file.parts().len(), pieces);
        for (index, (before, after)) in old_file.parts().iter().zip(new_file.parts()).enumerate() {
            let (Blob::Stored(before), Blob::Stored(after)) = (before, after) else {
                panic!("expected immutable spans");
            };
            if index == changed {
                assert_eq!(after.revision, 2);
                assert_eq!(after.offset, 0);
                assert_eq!(after.size, CHUNK_BYTES as u64);
            } else {
                assert_eq!(after, before);
            }
        }

        let historical = reader.revision(1).unwrap().unwrap();
        assert_eq!(
            read_range(&reader, revision_file(&historical), 0, original.len()).unwrap(),
            original
        );
        let mut expected = original;
        expected[start..start + CHUNK_BYTES].copy_from_slice(&piece);
        assert_eq!(
            read_range(&reader, new_file, 0, expected.len()).unwrap(),
            expected
        );
    });
}

fn revision_file(snapshot: &Snapshot) -> &Blob {
    let Entry::File { blob, .. } = &snapshot.tree["data.bin"] else {
        panic!("expected file");
    };
    blob
}

fn file(bytes: Vec<u8>) -> Entry {
    file_blob(local_blob(bytes))
}

fn file_blob(blob: Blob) -> Entry {
    Entry::File {
        blob,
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
    let bucket = fixture_bucket();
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
