use std::{
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use clap::Subcommand;
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Blob, Entry, Journal, Snapshot, Store, Workspace, read_range, validate_author, validate_blob,
    validate_path,
};
use nessa_storage_s3::validate_project_location;
use serde_json::{Value, json};

use super::commands::{invalid_location, write_json};

pub(super) mod native;

#[cfg(test)]
mod tests;

#[derive(Subcommand)]
pub(super) enum ProjectCommand {
    /// Mount a writable S3 project in the foreground.
    Mount {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[arg(value_name = "EMPTY_DIR")]
        mountpoint: PathBuf,
        /// Agent name recorded on published revisions.
        #[arg(long)]
        agent: String,
        /// Recovery file in a private directory outside the mount.
        #[arg(long)]
        journal: PathBuf,
        /// Poll interval in milliseconds.
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u64).range(10..))]
        poll_ms: u64,
    },
    /// Write the latest revisions and their authors as a JSON array.
    Log {
        #[arg(value_name = "S3_URI")]
        project: String,
        /// Maximum number of revisions to show.
        #[arg(long, default_value_t = 20)]
        limit: u64,
    },
    /// Write one project file to stdout as raw bytes.
    Cat {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[arg(value_name = "RELATIVE_PATH")]
        path: String,
        /// Read a specific revision. Defaults to the latest.
        #[arg(long)]
        revision: Option<u64>,
    },
}

pub(super) trait Effects {
    fn open_store(&self, location: &ObjectLocation) -> io::Result<Arc<dyn Store>>;

    fn open_journal(
        &self,
        location: &ObjectLocation,
        agent: &str,
        mountpoint: &Path,
        journal: &Path,
    ) -> io::Result<(Arc<dyn Journal>, PathBuf)>;

    fn mount(&self, workspace: Arc<Workspace>, mountpoint: &Path, poll: Duration)
    -> io::Result<()>;
}

pub(super) fn execute(
    command: ProjectCommand,
    effects: &dyn Effects,
    stdout: &mut dyn Write,
) -> io::Result<()> {
    match command {
        ProjectCommand::Mount {
            project,
            mountpoint,
            agent,
            journal,
            poll_ms,
        } => {
            let location = project_location(&project)?;
            validate_author(&agent)
                .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            let (journal, mountpoint) =
                effects.open_journal(&location, &agent, &mountpoint, &journal)?;
            let workspace = Workspace::open(effects.open_store(&location)?, journal, agent)?;
            effects.mount(
                Arc::new(workspace),
                &mountpoint,
                Duration::from_millis(poll_ms),
            )
        }
        ProjectCommand::Log { project, limit } => {
            let location = project_location(&project)?;
            let history = if limit == 0 {
                Vec::new()
            } else {
                let store = effects.open_store(&location)?;
                history(store.as_ref(), limit)?
            };
            write_json(stdout, &Value::Array(history))
        }
        ProjectCommand::Cat {
            project,
            path,
            revision,
        } => {
            let location = project_location(&project)?;
            validate_path(&path).map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            let store = effects.open_store(&location)?;
            let snapshot = match revision {
                Some(revision) => read_revision(store.as_ref(), revision)?,
                None => store.latest()?,
            };
            let blob = match snapshot.tree.get(&path) {
                Some(Entry::File { blob, .. }) => blob,
                Some(Entry::Directory) => {
                    return Err(io::Error::new(
                        ErrorKind::IsADirectory,
                        format!(
                            "path {path:?} is a directory in project revision {}",
                            snapshot.revision
                        ),
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        ErrorKind::NotFound,
                        format!(
                            "path {path:?} is missing from project revision {}",
                            snapshot.revision
                        ),
                    ));
                }
            };
            validate_blob(blob).map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
            for part in blob.parts() {
                if let Blob::Stored(span) = part
                    && span.size == 0
                {
                    store.read_verified(*span)?;
                    continue;
                }
                let bytes = read_range(store.as_ref(), part, 0, part.size() as usize)?;
                stdout.write_all(&bytes)?;
            }
            stdout.flush()
        }
    }
}

fn project_location(value: &str) -> io::Result<ObjectLocation> {
    let location = value.parse().map_err(invalid_location)?;
    validate_project_location(&location)?;
    Ok(location)
}

fn history(store: &dyn Store, limit: u64) -> io::Result<Vec<Value>> {
    let mut current = store.latest()?;
    let mut entries = Vec::new();
    for index in 0..limit {
        if current.revision == 0 {
            break;
        }
        entries.push(json!({"revision": current.revision, "author": current.author}));
        if current.revision == 1 || index == limit - 1 {
            break;
        }
        current = read_revision(store, current.revision - 1)?;
    }
    Ok(entries)
}

fn read_revision(store: &dyn Store, revision: u64) -> io::Result<Snapshot> {
    store.revision(revision)?.ok_or_else(|| {
        io::Error::new(
            ErrorKind::NotFound,
            format!("project revision {revision} does not exist"),
        )
    })
}
