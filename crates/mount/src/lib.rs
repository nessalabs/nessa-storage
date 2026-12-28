//! Exposes an immutable ranged reader as a seekable file in a read-only mount.

use std::io;
use std::path::Path;
use std::sync::Arc;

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
