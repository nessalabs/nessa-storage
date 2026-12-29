use std::{
    fs::{self, Metadata, Permissions},
    io::{self, ErrorKind},
    os::{
        fd::{AsFd, AsRawFd},
        unix::{
            fs::{FileTypeExt, MetadataExt, PermissionsExt},
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[cfg(target_os = "macos")]
use nix::fcntl::{FcntlArg, FdFlag, fcntl};
#[cfg(target_os = "linux")]
use nix::sys::socket::{getsockopt, sockopt::PeerCredentials};
use nix::{
    errno::Errno,
    poll::{PollFd, PollFlags, PollTimeout, poll},
    sys::socket::{self, AddressFamily, SockFlag, SockType, UnixAddr},
    unistd::Uid,
};

use super::frame::remaining;

pub(in crate::project) struct BoundSocket {
    pub(super) listener: UnixListener,
    path: PathBuf,
    identity: Metadata,
}

impl BoundSocket {
    pub(in crate::project) fn validate_scoped_path(path: &Path) -> io::Result<()> {
        UnixAddr::new(path)?;
        let directory = path.parent().expect("scoped socket has a state directory");
        let owner = Uid::effective().as_raw();
        let ancestors: Vec<_> = directory.ancestors().skip(1).collect();
        for ancestor in ancestors.into_iter().rev() {
            check_directory_ancestor(&fs::symlink_metadata(ancestor)?, owner)?;
        }
        let state = fs::symlink_metadata(directory)?;
        if !state.is_dir() || state.uid() != owner || state.mode() & 0o7777 != 0o700 {
            return Err(permission_denied(
                "state directory must be an owned directory with mode 0700",
            ));
        }
        Ok(())
    }

    pub fn bind(path: &Path) -> io::Result<Self> {
        let path = vacant_socket_path(path)?;
        let listener = UnixListener::bind(&path)?;
        let identity = fs::symlink_metadata(&path)?;
        let bound = Self {
            listener,
            path,
            identity,
        };
        check_socket_owner(&bound.identity)?;
        fs::set_permissions(&bound.path, Permissions::from_mode(0o600))?;
        bound.listener.set_nonblocking(true)?;
        Ok(bound)
    }
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.dev() == self.identity.dev()
            && metadata.ino() == self.identity.ino()
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub(super) fn connect(path: &Path, deadline: Instant) -> io::Result<UnixStream> {
    let path = private_socket_path(path)?;
    let metadata = fs::symlink_metadata(&path)?;
    check_socket_owner(&metadata)?;
    if metadata.mode() & 0o077 != 0 {
        return Err(permission_denied("coordinator socket must be owner-only"));
    }

    let address = UnixAddr::new(path.as_path())?;
    let fd = socket::socket(AddressFamily::Unix, SockType::Stream, connect_flags(), None)?;
    #[cfg(target_os = "macos")]
    fcntl(&fd, FcntlArg::F_SETFD(FdFlag::FD_CLOEXEC))?;

    let stream = UnixStream::from(fd);
    stream.set_nonblocking(true)?;
    remaining(deadline)?;
    match socket::connect(stream.as_raw_fd(), &address) {
        Ok(()) => {}
        Err(Errno::EINTR | Errno::EINPROGRESS) => await_connect(&stream, deadline)?,
        Err(Errno::EAGAIN) => {
            return Err(io::Error::new(
                ErrorKind::WouldBlock,
                "coordinator listener is busy",
            ));
        }
        Err(error) => return Err(error.into()),
    }
    check_peer(&stream)?;
    stream.set_nonblocking(false)?;
    Ok(stream)
}

#[cfg(target_os = "linux")]
fn connect_flags() -> SockFlag {
    SockFlag::SOCK_CLOEXEC | SockFlag::SOCK_NONBLOCK
}

#[cfg(target_os = "macos")]
fn connect_flags() -> SockFlag {
    SockFlag::empty()
}

fn await_connect(stream: &UnixStream, deadline: Instant) -> io::Result<()> {
    let mut descriptor = [PollFd::new(stream.as_fd(), PollFlags::POLLOUT)];
    loop {
        let time = PollTimeout::try_from(remaining(deadline)?.max(Duration::from_millis(1)))
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "coordinator connect timeout"))?;
        match poll(&mut descriptor, time) {
            Ok(0) | Err(Errno::EINTR) => {}
            Ok(_) => {
                remaining(deadline)?;
                return stream.take_error()?.map_or(Ok(()), Err);
            }
            Err(error) => return Err(error.into()),
        }
    }
}

pub(super) fn check_peer(stream: &UnixStream) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    let uid = Uid::from_raw(getsockopt(stream, PeerCredentials)?.uid());
    #[cfg(target_os = "macos")]
    let (uid, _) = nix::unistd::getpeereid(stream)?;
    if uid != Uid::effective() {
        return Err(permission_denied(
            "coordinator peer must have the same effective owner",
        ));
    }
    Ok(())
}

fn check_socket_owner(metadata: &Metadata) -> io::Result<()> {
    if !metadata.file_type().is_socket() || metadata.uid() != Uid::effective().as_raw() {
        return Err(permission_denied(
            "coordinator path must be a socket owned by the current user",
        ));
    }
    Ok(())
}

fn vacant_socket_path(path: &Path) -> io::Result<PathBuf> {
    let path = private_socket_path(path)?;
    match fs::symlink_metadata(&path) {
        Ok(_) => Err(io::Error::new(
            ErrorKind::AddrInUse,
            "coordinator socket path already exists",
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(path),
        Err(error) => Err(error),
    }
}

fn private_socket_path(path: &Path) -> io::Result<PathBuf> {
    let encoded = path.as_os_str().as_encoded_bytes();
    let name = path
        .file_name()
        .filter(|_| !encoded.ends_with(b"/") && !encoded.ends_with(b"/."))
        .ok_or_else(|| {
            io::Error::new(
                ErrorKind::InvalidInput,
                "coordinator socket needs a file name",
            )
        })?;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?;
    let owner = Uid::effective().as_raw();
    let metadata = fs::symlink_metadata(&directory)?;
    if !metadata.is_dir() || metadata.uid() != owner || metadata.mode() & 0o077 != 0 {
        return Err(permission_denied(
            "coordinator socket parent must be an owner-only directory",
        ));
    }
    for ancestor in directory.ancestors().skip(1) {
        check_directory_ancestor(&fs::symlink_metadata(ancestor)?, owner)?;
    }
    let path = directory.join(name);
    UnixAddr::new(path.as_path())?;
    Ok(path)
}

fn check_directory_ancestor(metadata: &Metadata, owner: u32) -> io::Result<()> {
    let mode = metadata.mode();
    if !metadata.is_dir()
        || (metadata.uid() != owner && metadata.uid() != 0)
        || (mode & 0o022 != 0 && mode & 0o1000 == 0)
    {
        return Err(permission_denied(
            "coordinator socket has an unprotected ancestor",
        ));
    }
    Ok(())
}

fn permission_denied(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::PermissionDenied, message)
}
