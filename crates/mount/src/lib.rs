//! Mounts immutable objects as seekable files and exposes writable storage projects.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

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

/// Mounts a project until unmount, polling for peer changes in the background.
pub fn mount_project(
    workspace: Arc<Workspace>,
    mountpoint: &Path,
    poll: Duration,
) -> io::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    return fuse::mount_project(workspace, mountpoint, poll);

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = (workspace, mountpoint, poll);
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
