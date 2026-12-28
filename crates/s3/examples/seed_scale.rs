use std::{
    env, io,
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};

use aws_sdk_s3::{
    Client, Config,
    config::{Credentials, Region},
};
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Entry, IndexPublish, ProjectIndex, ProjectRoot, Publish, Snapshot, Store, Tree, local_blob,
};
use nessa_storage_s3::{S3Project, S3Settings, validate_project_location};

const MIN_FILES: u64 = 1_000;
const MAX_FILES: u64 = 1_000_000;
const BATCH_FILES: u64 = 20_000;
const AUTHOR: &str = "scale-seed";

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Scale seed failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> io::Result<()> {
    let (location, files) = arguments()?;
    validate_project_location(&location)?;
    let endpoint = endpoint()?;
    prepare_bucket(&endpoint, &location)?;

    let settings = S3Settings::new("test".into(), "test".into(), None, None, Some(&endpoint))?;
    let project = Arc::new(S3Project::open(&location, &settings)?);
    project.claim(None)?;

    let started = Instant::now();
    let initial_count = files.min(BATCH_FILES);
    let initial = candidate(0, initial_count);
    match project.publish(&initial)? {
        Publish::Created(stored)
            if stored.revision == initial.revision && stored.tree.len() == initial.tree.len() => {}
        Publish::Created(_) => return Err(io::Error::other("first published snapshot differs")),
        Publish::Occupied => return Err(io::Error::other("first revision is already occupied")),
    }
    drop(initial);
    let mut index = require_paged(project.open_index(None)?, 1, initial_count)?;
    eprintln!(
        "revision={} files={} elapsed_ms={}",
        index.revision(),
        index.len(),
        started.elapsed().as_millis()
    );

    let empty = Tree::new();
    for start in (BATCH_FILES..files).step_by(BATCH_FILES as usize) {
        let batch_started = Instant::now();
        let end = (start + BATCH_FILES).min(files);
        let next = candidate(start, end);
        let published = index.publish(&empty, &next).map_err(|error| {
            io::Error::other(format!("publish revision {}: {error}", next.revision))
        })?;
        let root = match published {
            IndexPublish::Created(root) => root,
            IndexPublish::Occupied => {
                return Err(io::Error::other(format!(
                    "revision {} is already occupied",
                    next.revision
                )));
            }
        };
        index = require_paged(Some(root), next.revision, end)?;
        eprintln!(
            "revision={} files={} batch_ms={} elapsed_ms={}",
            index.revision(),
            index.len(),
            batch_started.elapsed().as_millis(),
            started.elapsed().as_millis()
        );
    }

    let expected = index.fingerprint();
    drop(index);
    let verification = Arc::new(S3Project::open(&location, &settings)?);
    let latest = require_paged(
        verification.open_index(None)?,
        files.div_ceil(BATCH_FILES),
        files,
    )?;
    if latest.fingerprint() != expected {
        return Err(io::Error::other(
            "latest root differs from the published root",
        ));
    }
    println!(
        "revision={} files={} bytes={} elapsed_ms={}",
        latest.revision(),
        latest.len(),
        files * 8,
        started.elapsed().as_millis()
    );
    Ok(())
}

fn arguments() -> io::Result<(ObjectLocation, u64)> {
    let usage = || io::Error::other("expected an S3 project URI and a file count");
    let mut args = env::args_os().skip(1);
    let uri = args.next().ok_or_else(usage)?;
    let count = args.next().ok_or_else(usage)?;
    if args.next().is_some() {
        return Err(usage());
    }
    let location = uri
        .to_str()
        .ok_or_else(|| io::Error::other("invalid project URI"))?
        .parse()
        .map_err(|_| io::Error::other("invalid project URI"))?;
    let count = count
        .to_str()
        .and_then(|count| count.parse().ok())
        .filter(|count| (MIN_FILES..=MAX_FILES).contains(count))
        .ok_or_else(|| io::Error::other("file count must be from 1,000 to 1,000,000"))?;
    Ok((location, count))
}

fn endpoint() -> io::Result<String> {
    let invalid = || io::Error::other("expected an ephemeral loopback Floci endpoint");
    let endpoint = env::var("AWS_ENDPOINT_URL").map_err(|_| invalid())?;
    let port = endpoint
        .strip_prefix("http://127.0.0.1:")
        .and_then(|value| value.parse::<u16>().ok())
        .filter(|port| *port >= 1024 && *port != 4566)
        .ok_or_else(invalid)?;
    if endpoint != format!("http://127.0.0.1:{port}") {
        return Err(invalid());
    }
    Ok(endpoint)
}

fn prepare_bucket(endpoint: &str, location: &ObjectLocation) -> io::Result<()> {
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
        .build()?;
    runtime.block_on(async {
        let request = sdk.create_bucket().bucket(location.bucket());
        tokio::time::timeout(Duration::from_secs(30), request.send())
            .await
            .map_err(|_| io::Error::other("bucket creation timed out"))?
            .map_err(|_| io::Error::other("could not create benchmark bucket"))?;

        let list = |prefix: String| async {
            let request = sdk
                .list_objects_v2()
                .bucket(location.bucket())
                .prefix(prefix)
                .max_keys(1);
            tokio::time::timeout(Duration::from_secs(30), request.send())
                .await
                .map_err(|_| io::Error::other("project prefix lookup timed out"))?
                .map_err(|_| io::Error::other("could not list project prefix"))
        };
        let at_key = list(location.key().to_owned()).await?;
        let under_key = list(format!("{}/", location.key())).await?;
        if at_key
            .contents()
            .iter()
            .any(|object| object.key() == Some(location.key()))
            || !under_key.contents().is_empty()
            || under_key.is_truncated() == Some(true)
        {
            return Err(io::Error::other("project prefix is occupied"));
        }
        Ok(())
    })
}

fn candidate(start: u64, end: u64) -> Snapshot {
    let tree = (start..end)
        .map(|number| {
            (
                format!("f{number:06}"),
                Entry::File {
                    blob: local_blob(number.to_le_bytes().to_vec()),
                    executable: false,
                },
            )
        })
        .collect();
    Snapshot {
        revision: start / BATCH_FILES + 1,
        author: AUTHOR.into(),
        tree,
    }
}

fn require_paged(
    root: Option<ProjectRoot>,
    revision: u64,
    files: u64,
) -> io::Result<Arc<dyn ProjectIndex>> {
    let Some(ProjectRoot::Paged(index)) = root else {
        return Err(io::Error::other(format!(
            "expected paged revision {revision}"
        )));
    };
    if index.revision() != revision || index.len() != files as usize || index.author() != AUTHOR {
        return Err(io::Error::other(format!(
            "expected revision {revision}, {files} files and author {AUTHOR}; got revision {}, {} files and author {}",
            index.revision(),
            index.len(),
            index.author()
        )));
    }
    Ok(index)
}
