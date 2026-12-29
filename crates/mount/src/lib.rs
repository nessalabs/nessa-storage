//! Mounts immutable objects as seekable files and exposes writable storage projects.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use std::{error::Error, fmt, io};

use nessa_storage_project::coordinated::Client;
use nessa_storage_project::{PublishedView, Workspace};
use nessa_storage_reader::Reader;

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod fuse;

/// Mounts a directory containing one read-only file until it is unmounted.
///
/// The mount point must be an existing, empty directory. This mounts for the
/// current user and does not read object data until the filesystem requests it.
/// The foreground session requests an unmount on SIGINT or SIGTERM.
pub fn mount(reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::mount(reader, filename, mountpoint);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (reader, filename, mountpoint);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mounting is available on Linux and macOS",
        ))
    }
}

/// A completed mount sync outcome or a preserved peer conflict.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncEvent {
    /// FUSE registered the project's mount.
    Attached,
    /// FSKit registered the project mount with this native filesystem ID.
    VolumeAttached([u8; 8]),
    /// The latest background or final sync succeeded.
    Connected,
    /// The latest background or final sync failed.
    Retrying,
    /// Workspace sync preserved at least one conflicting edit.
    Conflict,
}

/// Optional event observer. The callback must return without waiting for I/O.
pub type SyncEventSink = Arc<dyn Fn(SyncEvent) + Send + Sync>;

/// An independent mount failed before its FUSE attachment callback.
#[derive(Debug)]
pub struct ProjectMountSetupFailure(io::Error);

impl ProjectMountSetupFailure {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn wrap(error: io::Error) -> io::Error {
        io::Error::new(error.kind(), Self(error))
    }

    /// Returns the original setup error.
    pub fn into_inner(self) -> io::Error {
        self.0
    }
}

impl fmt::Display for ProjectMountSetupFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Error for ProjectMountSetupFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.0)
    }
}

/// An attached project's final sync failed, possibly alongside a session error.
#[derive(Debug)]
pub struct ProjectFinalSyncFailure {
    sync: io::Error,
    session: Option<io::Error>,
}

impl ProjectFinalSyncFailure {
    /// Preserves the final sync failure and any preceding session failure.
    pub fn new(sync: io::Error, session: Option<io::Error>) -> Self {
        Self { sync, session }
    }

    /// Returns the final sync error and any preceding session error.
    pub fn into_parts(self) -> (io::Error, Option<io::Error>) {
        (self.sync, self.session)
    }
}

impl fmt::Display for ProjectFinalSyncFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "final project sync failed: {}", self.sync)?;
        if let Some(session) = &self.session {
            write!(formatter, " (mount session also failed: {session})")?;
        }
        Ok(())
    }
}

impl Error for ProjectFinalSyncFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.sync)
    }
}

/// Backend for an independent project mount.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ProjectMountBackend {
    /// Use the FUSE driver's default backend.
    #[default]
    Default,
    /// Use the macFUSE FSKit backend.
    #[cfg(target_os = "macos")]
    FsKit,
}

/// Session options for an independent project mount.
pub struct ProjectMountOptions {
    /// Interval for polling for peer changes.
    pub poll: Duration,
    /// Optional observer for attachment and sync outcomes.
    pub events: Option<SyncEventSink>,
    /// Backend requested from the FUSE driver.
    pub backend: ProjectMountBackend,
}

/// Mounts a project until unmount, polling for peer changes in the background.
pub fn mount_project(
    workspace: Arc<Workspace>,
    mountpoint: &Path,
    options: ProjectMountOptions,
) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::mount_project(workspace, mountpoint, options);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (workspace, mountpoint, options);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mounting is available on Linux and macOS",
        ))
    }
}

/// Mounts an already opened published project root read-only until unmount.
///
/// The mount point must be an existing, empty directory.
pub fn mount_snapshot(published: PublishedView, mountpoint: &Path) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::mount_snapshot(published, mountpoint);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (published, mountpoint);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mounting is available on Linux and macOS",
        ))
    }
}

/// Worker count for a coordinated FUSE session.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CoordinatedWorkers {
    /// Single worker, supported on Linux and macOS.
    #[default]
    One,
    /// Two workers, supported on Linux.
    Two,
    /// Four workers, supported on Linux.
    Four,
}

/// Mounts an attached session with one FUSE worker until unmount or termination.
pub fn mount_coordinated(client: Arc<dyn Client>, mountpoint: &Path) -> io::Result<()> {
    mount_coordinated_with_workers(client, mountpoint, CoordinatedWorkers::default())
}

/// Mounts an attached session until unmount or termination with the requested worker count.
///
/// Counts above one require Linux.
pub fn mount_coordinated_with_workers(
    client: Arc<dyn Client>,
    mountpoint: &Path,
    workers: CoordinatedWorkers,
) -> io::Result<()> {
    #[cfg(not(target_os = "linux"))]
    if workers != CoordinatedWorkers::One {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "multiple coordinated mount workers require Linux",
        ));
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::mount_coordinated(client, mountpoint, workers);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (client, mountpoint);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mounting is available on Linux and macOS",
        ))
    }
}

/// Verifies the mount point is an existing, empty directory and resolves its path.
pub fn prepare_mountpoint(path: &Path) -> io::Result<PathBuf> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::prepare_mountpoint(path);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mounting is available on Linux and macOS",
        ))
    }
}
