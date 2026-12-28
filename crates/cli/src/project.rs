use std::{
    io::{self, ErrorKind, Write},
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use clap::Subcommand;
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::coordinated::{Coordinator, LeaseClock};
use nessa_storage_project::{
    Blob, Entry, Journal, ProjectRoot, PublishedView, Store, Workspace, read_range,
    validate_author, validate_blob, validate_path,
};
use nessa_storage_s3::validate_project_location;
use serde_json::{Value, json};

use super::commands::{invalid_location, write_json};

mod clock;
pub(super) mod link;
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
    /// Mount a published S3 project revision read-only in the foreground.
    Snapshot {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[arg(value_name = "EMPTY_DIR")]
        mountpoint: PathBuf,
        /// Positive revision number to mount.
        #[arg(long, value_name = "N")]
        revision: NonZeroU64,
    },
    /// Serve one writable S3 project over a private Unix socket.
    Serve {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[arg(value_name = "SOCKET")]
        socket: PathBuf,
        /// Agent name recorded on published revisions.
        #[arg(long)]
        agent: String,
        /// Recovery file in a private directory.
        #[arg(long)]
        journal: PathBuf,
    },
    /// Mount a project served over a private Unix socket.
    Attach {
        #[arg(value_name = "SOCKET")]
        socket: PathBuf,
        #[arg(value_name = "EMPTY_DIR")]
        mountpoint: PathBuf,
        /// Reuse repeated reads locally when the client clock advances at least half as fast
        /// as the server clock, including across pauses, migration and suspend.
        #[cfg(target_os = "linux")]
        #[arg(long)]
        read_delegations: bool,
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

    fn open_coordinator_journal(
        &self,
        location: &ObjectLocation,
        journal: &Path,
        socket: &Path,
    ) -> io::Result<(Arc<dyn Journal>, [u8; 32])>;

    fn mount(&self, workspace: Arc<Workspace>, mountpoint: &Path, poll: Duration)
    -> io::Result<()>;

    fn mount_snapshot(&self, published: PublishedView, mountpoint: &Path) -> io::Result<()>;

    fn bind(&self, socket: &Path) -> io::Result<Box<dyn Listener>>;

    fn server_clock(&self) -> Arc<dyn LeaseClock>;
    #[cfg(target_os = "linux")]
    fn client_clock(&self) -> Arc<dyn LeaseClock>;
    fn attach(
        &self,
        socket: &Path,
        mountpoint: &Path,
        clock: Option<Arc<dyn LeaseClock>>,
    ) -> io::Result<()>;
}

pub(super) trait Listener {
    fn serve(self: Box<Self>, coordinator: Arc<Coordinator>) -> io::Result<()>;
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
            let store = effects.open_store(&location)?;
            let workspace = Workspace::open(Arc::clone(&store), journal, agent)?;
            store.claim(None)?;
            effects.mount(
                Arc::new(workspace),
                &mountpoint,
                Duration::from_millis(poll_ms),
            )
        }
        ProjectCommand::Snapshot {
            project,
            mountpoint,
            revision,
        } => {
            let location = project_location(&project)?;
            let store = effects.open_store(&location)?;
            let published = PublishedView::open(store, revision)?;
            effects.mount_snapshot(published, &mountpoint)
        }
        ProjectCommand::Serve {
            project,
            socket,
            agent,
            journal,
        } => {
            let location = project_location(&project)?;
            validate_author(&agent)
                .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            let (journal, owner_id) =
                effects.open_coordinator_journal(&location, &journal, &socket)?;
            let store = effects.open_store(&location)?;
            let workspace = Workspace::open(Arc::clone(&store), journal, agent)?;
            let coordinator =
                Coordinator::new(workspace, effects.server_clock()).map_err(|fault| {
                    io::Error::other(format!("coordinator startup failed: {fault:?}"))
                })?;
            let listener = effects.bind(&socket)?;
            store.claim(Some(owner_id))?;
            listener.serve(Arc::new(coordinator))
        }
        ProjectCommand::Attach {
            socket,
            mountpoint,
            #[cfg(target_os = "linux")]
            read_delegations,
        } => {
            #[cfg(target_os = "linux")]
            let clock = read_delegations.then(|| effects.client_clock());
            #[cfg(not(target_os = "linux"))]
            let clock = None;
            effects.attach(&socket, &mountpoint, clock)
        }
        ProjectCommand::Log { project, limit } => {
            let location = project_location(&project)?;
            let history = if limit == 0 {
                Vec::new()
            } else {
                let store = effects.open_store(&location)?;
                history(&store, limit)?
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
            let root = open_index(&store, revision)?;
            let revision = root.revision();
            let blob = match root.get(&path)? {
                Some(Entry::File { blob, .. }) => blob,
                Some(Entry::Directory) => {
                    return Err(io::Error::new(
                        ErrorKind::IsADirectory,
                        format!("path {path:?} is a directory in project revision {revision}"),
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        ErrorKind::NotFound,
                        format!("path {path:?} is missing from project revision {revision}"),
                    ));
                }
            };
            validate_blob(&blob).map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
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

fn history(store: &Arc<dyn Store>, limit: u64) -> io::Result<Vec<Value>> {
    let mut current = open_index(store, None)?;
    let mut entries = Vec::new();
    for index in 0..limit {
        let revision = current.revision();
        if revision == 0 {
            break;
        }
        entries.push(json!({"revision": revision, "author": current.author()}));
        if revision == 1 || index == limit - 1 {
            break;
        }
        current = open_index(store, Some(revision - 1))?;
    }
    Ok(entries)
}

fn open_index(store: &Arc<dyn Store>, revision: Option<u64>) -> io::Result<ProjectRoot> {
    store
        .clone()
        .open_index(revision)?
        .ok_or_else(|| match revision {
            Some(revision) => io::Error::new(
                ErrorKind::NotFound,
                format!("project revision {revision} does not exist"),
            ),
            None => io::Error::new(ErrorKind::InvalidData, "latest project root is unavailable"),
        })
}
