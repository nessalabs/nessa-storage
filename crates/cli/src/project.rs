use std::{
    error::Error,
    fmt,
    io::{self, ErrorKind, Write},
    num::NonZeroU64,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use clap::{Args, Subcommand};
use nessa_storage_core::ObjectLocation;
use nessa_storage_mount::{
    CoordinatedWorkers, ProjectFinalSyncFailure, ProjectMountBackend, ProjectMountSetupFailure,
};
use nessa_storage_project::coordinated::{Coordinator, LeaseClock};
use nessa_storage_project::{
    Blob, Entry, Journal, ProjectRoot, PublishedView, Store, Workspace, read_range,
    validate_author, validate_blob, validate_path,
};
use nessa_storage_s3::{Fork, ProjectCacheBudget, validate_project_location};
use serde_json::{Value, json};

use super::commands::{self, invalid_location, write_json};

mod clock;
pub(super) mod link;
pub(super) mod native;
mod scope;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sync_events;

#[cfg(test)]
mod tests;

#[derive(Args)]
pub(super) struct ForkArgs {
    /// Fork name. Requires --from.
    #[arg(long, value_name = "NAME", requires = "from")]
    fork: Option<String>,
    /// Positive parent revision inherited by the fork. Requires --fork.
    #[arg(long, value_name = "N", requires = "fork")]
    from: Option<NonZeroU64>,
}

pub(super) enum ProjectLocation {
    Main(ObjectLocation),
    Fork(Fork),
}

impl ProjectLocation {
    fn journal_location(&self) -> &ObjectLocation {
        match self {
            Self::Main(location) => location,
            Self::Fork(fork) => fork.location(),
        }
    }
}

#[derive(Subcommand)]
pub(super) enum ProjectCommand {
    /// Mount a writable S3 project in the foreground.
    #[command(
        after_help = "nessa-storage project mount s3://bucket/project /mnt/work --agent builder --journal /private/build.pending --fork build --from 42"
    )]
    Mount {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[command(flatten)]
        fork: ForkArgs,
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
        /// Retained S3 project read cache in MiB. Use 0 to disable.
        #[arg(long, value_name = "N", default_value_t)]
        cache_mib: ProjectCacheBudget,
        /// Report attachment and sync events as JSON lines on stdout.
        #[arg(long)]
        sync_events: bool,
        /// Use the macFUSE FSKit backend on macOS 15.4 or later.
        #[cfg(target_os = "macos")]
        #[arg(long)]
        fskit: bool,
    },
    /// Mount a published S3 project revision read-only in the foreground.
    #[command(
        after_help = "nessa-storage project snapshot s3://bucket/project /mnt/snapshot --revision 43 --fork build --from 42"
    )]
    Snapshot {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[command(flatten)]
        fork: ForkArgs,
        #[arg(value_name = "EMPTY_DIR")]
        mountpoint: PathBuf,
        /// Positive revision number to mount.
        #[arg(long, value_name = "N")]
        revision: NonZeroU64,
    },
    /// Serve one writable S3 project over a private Unix socket.
    #[command(
        after_help = "nessa-storage project serve s3://bucket/project /private/build.sock --agent builder --journal /private/build.pending --fork build --from 42"
    )]
    Serve {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[command(flatten)]
        fork: ForkArgs,
        #[arg(value_name = "SOCKET")]
        socket: PathBuf,
        /// Agent name recorded on published revisions.
        #[arg(long)]
        agent: String,
        /// Recovery file in a private directory.
        #[arg(long)]
        journal: PathBuf,
    },
    /// Serve a provisioned tenant project over a private Unix socket.
    #[command(
        after_help = "nessa-storage project serve-tenant --root s3://bucket/base --tenant tenant-1 --project project-1 --state-dir /private/project-1 --agent builder --fork build --from 42"
    )]
    ServeTenant {
        /// Trusted S3 root under which tenant projects are provisioned.
        #[arg(long, value_name = "S3_URI")]
        root: String,
        /// Opaque tenant identifier.
        #[arg(long, value_name = "ID")]
        tenant: String,
        /// Opaque project identifier.
        #[arg(long, value_name = "ID")]
        project: String,
        /// Provisioned, owner-only absolute directory for this coordinator.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
        /// Agent name recorded on published revisions.
        #[arg(long, value_name = "ID")]
        agent: String,
        /// Include successful routine mount requests in the audit log.
        #[arg(long)]
        trace_mount_reads: bool,
        #[command(flatten)]
        fork: ForkArgs,
    },
    /// Mount a project served over a private Unix socket.
    #[cfg_attr(
        target_os = "linux",
        command(
            after_help = "nessa-storage project attach /private/build.sock /mnt/work --cache-mib 64"
        )
    )]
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
        /// Private validated read cache size in MiB. Use 0 to disable.
        #[cfg(target_os = "linux")]
        #[arg(long, value_name = "N", default_value_t = 0, value_parser = clap::value_parser!(u32).range(0..=i64::from(link::MAX_PAGE_CACHE_MIB)))]
        cache_mib: u32,
        /// FUSE workers for this mount. The coordinator connection remains ordered.
        #[cfg(target_os = "linux")]
        #[arg(long, value_name = "1|2|4", default_value = "1", value_parser = parse_workers)]
        workers: CoordinatedWorkers,
    },
    /// Write the latest revisions and their authors as a JSON array.
    #[command(after_help = "nessa-storage project log s3://bucket/project --fork build --from 42")]
    Log {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[command(flatten)]
        fork: ForkArgs,
        /// Maximum number of revisions to show.
        #[arg(long, default_value_t = 20)]
        limit: u64,
    },
    /// Write one project file to stdout as raw bytes.
    #[command(
        after_help = "nessa-storage project cat s3://bucket/project src/main.rs --fork build --from 42"
    )]
    Cat {
        #[arg(value_name = "S3_URI")]
        project: String,
        #[command(flatten)]
        fork: ForkArgs,
        #[arg(value_name = "RELATIVE_PATH")]
        path: String,
        /// Read a specific revision. Defaults to the latest.
        #[arg(long)]
        revision: Option<u64>,
    },
}

#[cfg(target_os = "linux")]
fn parse_workers(value: &str) -> Result<CoordinatedWorkers, &'static str> {
    match value {
        "1" => Ok(CoordinatedWorkers::One),
        "2" => Ok(CoordinatedWorkers::Two),
        "4" => Ok(CoordinatedWorkers::Four),
        _ => Err("workers must be 1, 2 or 4"),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct MountOptions {
    poll: Duration,
    sync_events: bool,
    backend: ProjectMountBackend,
}

pub(super) trait Effects {
    fn open_store(
        &self,
        location: &ProjectLocation,
        budget: ProjectCacheBudget,
    ) -> io::Result<Arc<dyn Store>>;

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

    fn mount(
        &self,
        workspace: Arc<Workspace>,
        mountpoint: &Path,
        options: MountOptions,
    ) -> io::Result<()>;

    fn mount_snapshot(&self, published: PublishedView, mountpoint: &Path) -> io::Result<()>;

    fn validate_scope_socket(&self, socket: &Path) -> io::Result<()>;

    fn bind(&self, socket: &Path) -> io::Result<Box<dyn Listener>>;

    fn server_clock(&self) -> Arc<dyn LeaseClock>;
    #[cfg(target_os = "linux")]
    fn client_clock(&self) -> Arc<dyn LeaseClock>;
    fn attach(
        &self,
        socket: &Path,
        mountpoint: &Path,
        clock: Option<Arc<dyn LeaseClock>>,
        cache_mib: u32,
        workers: CoordinatedWorkers,
    ) -> io::Result<()>;
}

#[derive(Debug)]
struct ProjectStartupRefusal(io::Error);

impl fmt::Display for ProjectStartupRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Error for ProjectStartupRefusal {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

fn startup_error(error: io::Error, sync_events: bool) -> io::Error {
    let kind = error.kind();
    if sync_events
        && matches!(
            kind,
            ErrorKind::InvalidInput
                | ErrorKind::Unsupported
                | ErrorKind::PermissionDenied
                | ErrorKind::AlreadyExists
                | ErrorKind::InvalidData
                | ErrorKind::NotFound
                | ErrorKind::DirectoryNotEmpty
                | ErrorKind::NotADirectory
        )
    {
        return io::Error::new(kind, ProjectStartupRefusal(error));
    }
    error
}

#[derive(Debug)]
struct ScopedServerFailure(io::Error);

impl fmt::Display for ScopedServerFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Error for ScopedServerFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

pub(super) fn exit(result: io::Result<()>, stderr: &mut dyn Write) -> ExitCode {
    if let Err(error) = &result
        && let Some(cause) = error.get_ref()
    {
        if cause.is::<ScopedServerFailure>() {
            return ExitCode::FAILURE;
        }
        let code = if cause.is::<ProjectFinalSyncFailure>() {
            Some(3)
        } else if cause.is::<ProjectStartupRefusal>() {
            Some(4)
        } else {
            None
        };
        if let Some(code) = code {
            let _ = writeln!(stderr, "nessa-storage: {error}");
            return ExitCode::from(code);
        }
    }
    commands::exit(result, stderr)
}

pub(super) trait Listener {
    fn serve(
        self: Box<Self>,
        coordinator: Arc<Coordinator>,
        scope: Option<link::ServiceScope>,
    ) -> io::Result<()>;
}

pub(super) fn execute(
    command: ProjectCommand,
    effects: &dyn Effects,
    stdout: &mut dyn Write,
) -> io::Result<()> {
    match command {
        ProjectCommand::Mount {
            project,
            fork,
            mountpoint,
            agent,
            journal,
            poll_ms,
            cache_mib,
            sync_events,
            #[cfg(target_os = "macos")]
            fskit,
        } => {
            #[cfg(target_os = "macos")]
            let backend = if fskit {
                ProjectMountBackend::FsKit
            } else {
                ProjectMountBackend::Default
            };
            #[cfg(not(target_os = "macos"))]
            let backend = ProjectMountBackend::Default;
            let prepare = || {
                let location = project_location(&project, &fork)?;
                validate_author(&agent)
                    .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
                let (journal, mountpoint) = effects.open_journal(
                    location.journal_location(),
                    &agent,
                    &mountpoint,
                    &journal,
                )?;
                let store = effects.open_store(&location, cache_mib)?;
                let workspace = Workspace::open(Arc::clone(&store), journal, agent)?;
                store.claim(None)?;
                Ok((Arc::new(workspace), mountpoint))
            };
            let (workspace, mountpoint) =
                prepare().map_err(|error| startup_error(error, sync_events))?;
            let options = MountOptions {
                poll: Duration::from_millis(poll_ms),
                sync_events,
                backend,
            };
            effects
                .mount(workspace, &mountpoint, options)
                .map_err(|error| match error.downcast::<ProjectMountSetupFailure>() {
                    Ok(error) => startup_error(error.into_inner(), sync_events),
                    Err(error) => error,
                })
        }
        ProjectCommand::Snapshot {
            project,
            fork,
            mountpoint,
            revision,
        } => {
            let location = project_location(&project, &fork)?;
            let store = effects.open_store(&location, ProjectCacheBudget::default())?;
            let published = PublishedView::open(store, revision)?;
            effects.mount_snapshot(published, &mountpoint)
        }
        ProjectCommand::Serve {
            project,
            fork,
            socket,
            agent,
            journal,
        } => {
            let location = project_location(&project, &fork)?;
            serve(effects, location, &socket, &journal, agent, None)
        }
        ProjectCommand::ServeTenant {
            root,
            tenant,
            project,
            state_dir,
            agent,
            fork,
            trace_mount_reads,
        } => {
            let (location, scope) =
                scope::resolve(&root, tenant, project, fork, trace_mount_reads)?;
            let state_dir = scope::state_directory(&state_dir)?;
            serve(
                effects,
                location,
                &state_dir.join("project.sock"),
                &state_dir.join("project.pending"),
                agent,
                Some(scope),
            )
        }
        ProjectCommand::Attach {
            socket,
            mountpoint,
            #[cfg(target_os = "linux")]
            read_delegations,
            #[cfg(target_os = "linux")]
            cache_mib,
            #[cfg(target_os = "linux")]
            workers,
        } => {
            #[cfg(target_os = "linux")]
            let clock = read_delegations.then(|| effects.client_clock());
            #[cfg(not(target_os = "linux"))]
            let (clock, cache_mib, workers) = (None, 0, CoordinatedWorkers::default());
            effects.attach(&socket, &mountpoint, clock, cache_mib, workers)
        }
        ProjectCommand::Log {
            project,
            fork,
            limit,
        } => {
            let location = project_location(&project, &fork)?;
            let history = if limit == 0 {
                Vec::new()
            } else {
                let store = effects.open_store(&location, ProjectCacheBudget::default())?;
                history(&store, limit)?
            };
            write_json(stdout, &Value::Array(history))
        }
        ProjectCommand::Cat {
            project,
            fork,
            path,
            revision,
        } => {
            let location = project_location(&project, &fork)?;
            validate_path(&path).map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
            let store = effects.open_store(&location, ProjectCacheBudget::default())?;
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

fn serve(
    effects: &dyn Effects,
    location: ProjectLocation,
    socket: &Path,
    journal: &Path,
    agent: String,
    scope: Option<link::ServiceScope>,
) -> io::Result<()> {
    validate_author(&agent).map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
    if scope.is_some() {
        effects.validate_scope_socket(socket)?;
    }
    let (journal, owner_id) =
        effects.open_coordinator_journal(location.journal_location(), journal, socket)?;
    let store = effects.open_store(&location, ProjectCacheBudget::default())?;
    let workspace = Workspace::open(Arc::clone(&store), journal, agent)?;
    let coordinator = Coordinator::new(workspace, effects.server_clock())
        .map_err(|fault| io::Error::other(format!("coordinator startup failed: {fault:?}")))?;
    let listener = effects.bind(socket)?;
    store.claim(Some(owner_id))?;
    listener.serve(Arc::new(coordinator), scope)
}

fn project_location(value: &str, args: &ForkArgs) -> io::Result<ProjectLocation> {
    let location = value.parse().map_err(invalid_location)?;
    match (args.fork.as_deref(), args.from) {
        (None, None) => {
            validate_project_location(&location)?;
            Ok(ProjectLocation::Main(location))
        }
        (Some(name), Some(base)) => Fork::new(&location, name, base).map(ProjectLocation::Fork),
        _ => Err(io::Error::new(
            ErrorKind::InvalidInput,
            "--fork and --from must be supplied together",
        )),
    }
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
