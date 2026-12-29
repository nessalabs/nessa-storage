use std::ffi::{CStr, CString, c_char, c_void};
use std::fmt;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::ptr::{self, NonNull};
use std::slice;
use std::sync::atomic::{AtomicU8, Ordering};

use libc::iovec;

#[link(name = "MFMount", kind = "framework")]
unsafe extern "C" {
    fn MFChannelCreate() -> *mut c_void;
    fn MFChannelClose(channel: *mut c_void) -> bool;
    fn MFChannelCopyNextMessage(channel: *mut c_void) -> *mut c_void;
    fn MFChannelSendMessage(channel: *mut c_void, buffers: *const iovec, count: usize) -> isize;
    fn MFMessageGetBodyBuffers(message: *mut c_void, buffers: *mut *const iovec) -> isize;
    fn MFMount(
        channel: *mut c_void,
        mountpoint: *const c_char,
        options: *const c_char,
        quiet: bool,
    ) -> i32;
    fn MFRelease(object: *mut c_void);
}

const OPTIONS: &CStr = c"backend=fskit,fsname=nessa-storage-project,volname=Nessa Storage,rw,default_permissions,nodev,nosuid,noatime";
const MAX_BODY_BUFFERS: usize = 2;
const NEW: u8 = 0;
const MOUNTING: u8 = 1;
const MOUNT_FINISHED: u8 = 2;
const CLOSED: u8 = 3;

#[derive(Clone, Copy, Debug)]
pub(super) enum MountFailure {
    UnsupportedOs,
    HelperInstallation,
    ExtensionNotFound,
    ExtensionRequiresApproval,
    MountpointCreation,
    Unknown(i32),
}

impl fmt::Display for MountFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const SETTINGS: &str = "System Settings → General → Login Items & Extensions → By Category → File System Extensions";
        match self {
            Self::UnsupportedOs => {
                f.write_str("macFUSE FSKit requires a supported version of macOS")
            }
            Self::HelperInstallation => {
                f.write_str("macFUSE could not install its mount helper tools")
            }
            Self::ExtensionNotFound => write!(
                f,
                "Install macFUSE 5.5 or later and enable its extension in {SETTINGS}"
            ),
            Self::ExtensionRequiresApproval => {
                write!(f, "Enable macFUSE (local) in {SETTINGS}")
            }
            Self::MountpointCreation => f.write_str("macFUSE could not create the mount point"),
            Self::Unknown(result) => write!(f, "macFUSE reported mount result {result}"),
        }
    }
}

impl std::error::Error for MountFailure {}

pub(super) struct Channel {
    reference: NonNull<c_void>,
    lifecycle: AtomicU8,
}

// SAFETY: MFMount supports sending and receiving on the same channel from
// multiple threads. The lifecycle prevents closing during transport setup and
// the channel's owned reference lives through every call.
unsafe impl Send for Channel {}
unsafe impl Sync for Channel {}

impl Channel {
    pub(super) fn new() -> io::Result<Self> {
        // SAFETY: A non-null return transfers one owned reference.
        let reference = NonNull::new(unsafe { MFChannelCreate() })
            .ok_or_else(|| io::Error::other("macFUSE could not create the FSKit channel"))?;
        Ok(Self {
            reference,
            lifecycle: AtomicU8::new(NEW),
        })
    }

    pub(super) fn mount(&self, mountpoint: &Path) -> io::Result<()> {
        let mountpoint = CString::new(mountpoint.as_os_str().as_bytes())
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        self.lifecycle
            .compare_exchange(NEW, MOUNTING, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "macFUSE channel can only be mounted once",
                )
            })?;
        // SAFETY: The lifecycle excludes close during this call. Both C
        // strings are NUL-terminated and live until the call returns.
        let result = unsafe {
            MFMount(
                self.reference.as_ptr(),
                mountpoint.as_ptr(),
                OPTIONS.as_ptr(),
                true,
            )
        };
        let result = match result {
            0 => Ok(()),
            -1 => Err(io::Error::last_os_error()),
            1 => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                MountFailure::UnsupportedOs,
            )),
            2 => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                MountFailure::HelperInstallation,
            )),
            3 => Err(io::Error::new(
                io::ErrorKind::NotFound,
                MountFailure::ExtensionNotFound,
            )),
            4 => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                MountFailure::ExtensionRequiresApproval,
            )),
            5 => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                MountFailure::MountpointCreation,
            )),
            other => Err(io::Error::other(MountFailure::Unknown(other))),
        };
        self.lifecycle.store(MOUNT_FINISHED, Ordering::Release);
        result
    }

    pub(super) fn receive(&self, destination: &mut [u8]) -> io::Result<usize> {
        loop {
            // SAFETY: The retained channel can receive before transport
            // association and while other threads send or close it.
            let message = unsafe { MFChannelCopyNextMessage(self.reference.as_ptr()) };
            if let Some(reference) = NonNull::new(message) {
                return Message(reference).copy_body(destination);
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error() {
                Some(libc::ENODEV) => return Ok(0),
                Some(libc::EINTR) => continue,
                _ => return Err(error),
            }
        }
    }

    pub(super) fn send(&self, message: &[u8]) -> io::Result<()> {
        let (header, body) = reply_parts(message)?;
        let buffers = [header, body].map(|bytes| iovec {
            iov_base: bytes.as_ptr().cast_mut().cast(),
            iov_len: bytes.len(),
        });
        let count = if body.is_empty() { 1 } else { 2 };
        // SAFETY: MFMount borrows the header and payload only for the synchronous send.
        let sent =
            unsafe { MFChannelSendMessage(self.reference.as_ptr(), buffers.as_ptr(), count) };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        if sent as usize != message.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "macFUSE sent an incomplete reply",
            ));
        }
        Ok(())
    }

    /// Wakes blocked receives. Call after unmount, a failed mount, or when
    /// startup fails before attempting to mount. A call during mount setup
    /// has no effect and must be retried after that attempt returns.
    pub(super) fn close(&self) {
        let state = self.lifecycle.load(Ordering::Acquire);
        if matches!(state, NEW | MOUNT_FINISHED)
            && self
                .lifecycle
                .compare_exchange(state, CLOSED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            // SAFETY: The state transition ensures transport setup is inactive
            // and only one caller closes this retained reference.
            unsafe { MFChannelClose(self.reference.as_ptr()) };
        }
    }
}

impl Drop for Channel {
    fn drop(&mut self) {
        self.close();
        // SAFETY: This is the last accessor and releases the owned reference.
        unsafe { MFRelease(self.reference.as_ptr()) };
    }
}

struct Message(NonNull<c_void>);

impl Message {
    fn copy_body(&self, destination: &mut [u8]) -> io::Result<usize> {
        let mut buffers = ptr::null();
        // SAFETY: The message owns its buffers through the end of this method.
        let count = unsafe { MFMessageGetBodyBuffers(self.0.as_ptr(), &mut buffers) };
        if count < 0 {
            return Err(io::Error::last_os_error());
        }
        if count == 0 || count as usize > MAX_BODY_BUFFERS || buffers.is_null() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "macFUSE returned an invalid body buffer array",
            ));
        }
        // SAFETY: Successful retrieval guarantees this array is initialized,
        // aligned, and borrowed from the retained message.
        let buffers = unsafe { slice::from_raw_parts(buffers, count as usize) };
        let mut offset: usize = 0;
        for buffer in buffers {
            if buffer.iov_len == 0 {
                continue;
            }
            let end = offset
                .checked_add(buffer.iov_len)
                .filter(|end| *end <= destination.len())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "macFUSE message exceeds receive buffer",
                    )
                })?;
            if buffer.iov_base.is_null() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "macFUSE returned a missing body buffer",
                ));
            }
            // SAFETY: The framework guarantees a readable range for this
            // retained message. Its length is bounded by the destination slice.
            let bytes =
                unsafe { slice::from_raw_parts(buffer.iov_base.cast::<u8>(), buffer.iov_len) };
            destination[offset..end].copy_from_slice(bytes);
            offset = end;
        }
        if offset == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "macFUSE returned an empty message body",
            ));
        }
        Ok(offset)
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        // SAFETY: The receive call transferred this owned reference.
        unsafe { MFRelease(self.0.as_ptr()) };
    }
}

fn reply_parts(message: &[u8]) -> io::Result<(&[u8], &[u8])> {
    const FUSE_OUT_HEADER: usize = 16;
    let (header, payload) = message
        .split_at_checked(FUSE_OUT_HEADER)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short FUSE reply header"))?;
    if u32::from_ne_bytes(header[..4].try_into().unwrap()) as usize != message.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "incorrect FUSE reply length",
        ));
    }
    Ok((header, payload))
}

#[cfg(test)]
mod tests {
    use super::reply_parts;

    #[test]
    fn native_replies_separate_the_header_and_validate_the_declared_size() {
        for size in [16usize, 40, 96, 136, 1024 * 1024 + 16] {
            let mut message = vec![17u8; size];
            message[..4].copy_from_slice(&(size as u32).to_ne_bytes());
            let (header, payload) = reply_parts(&message).unwrap();
            assert_eq!(header, &message[..16]);
            assert_eq!(payload, &message[16..]);
            assert!(reply_parts(&message[..size - 1]).is_err());
        }
    }
}
