use std::ffi::{CStr, CString, c_int};
use std::io;
use std::mem::{MaybeUninit, size_of_val};
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::UnixDatagram;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Mutex, OnceLock};
use std::thread::{self, ScopedJoinHandle};

use fuser::{Config, Filesystem, Session};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use signal_hook::low_level::emulate_default_handler;

mod channel;

use channel::Channel;

const MAX_MESSAGE: usize = 2 * 1024 * 1024 + 4096;
const SOCKET_BUFFER: c_int = 4 * 1024 * 1024;

trait MountChannel: Sync {
    fn mount(&self, mountpoint: &Path) -> io::Result<()>;
    fn receive(&self, message: &mut [u8]) -> io::Result<usize>;
    fn send(&self, message: &[u8]) -> io::Result<()>;
    fn close(&self);
}

impl MountChannel for Channel {
    fn mount(&self, mountpoint: &Path) -> io::Result<()> {
        Channel::mount(self, mountpoint)
    }

    fn receive(&self, message: &mut [u8]) -> io::Result<usize> {
        Channel::receive(self, message)
    }

    fn send(&self, message: &[u8]) -> io::Result<()> {
        Channel::send(self, message)
    }

    fn close(&self) {
        Channel::close(self);
    }
}

pub(in crate::fuse) fn serve(
    filesystem: impl Filesystem,
    mountpoint: &Path,
    config: &Config,
    attached: impl FnOnce([u8; 8]) -> io::Result<()>,
) -> io::Result<()> {
    let path = CString::new(mountpoint.as_os_str().as_bytes())?;
    let channel = Channel::new()?;
    let bridge = Bridge::new()?;
    let signals = Signals::new([SIGINT, SIGTERM])?;
    let close_signals = signals.handle();
    let config = config.clone();
    let target = UnmountTarget {
        path: &path,
        detached: &bridge.detached,
        volume: OnceLock::new(),
        attempted: AtomicBool::new(false),
    };
    thread::scope(|scope| {
        let target = &target;
        let result = bridge.run(
            &channel,
            mountpoint,
            move |socket, ready| {
                let session = Session::from_fd(
                    filesystem,
                    socket.into(),
                    fuser::SessionACL::RootAndOwner,
                    config,
                )?;
                let _ = ready.send(());
                session.run()
            },
            || target.capture(),
            || {
                let volume = target.attachment_volume()?;
                thread::Builder::new()
                    .name("nessa-storage-unmount".into())
                    .spawn_scoped(scope, move || {
                        let mut signals = signals;
                        let mut pending = signals.forever();
                        if pending.next().is_some() {
                            if let Err(error) = target.unmount() {
                                eprintln!("Could not unmount nessa-storage: {error}");
                            }
                            if let Some(signal) = pending.next() {
                                let _ = emulate_default_handler(signal);
                            }
                        }
                    })?;
                attached(volume)
            },
            || target.unmount(),
        );
        close_signals.close();
        result
    })
}

struct UnmountTarget<'a> {
    path: &'a CStr,
    detached: &'a AtomicBool,
    volume: OnceLock<io::Result<Option<[u8; 8]>>>,
    attempted: AtomicBool,
}

impl UnmountTarget<'_> {
    fn capture(&self) {
        let _ = self.volume.set(mounted_volume(self.path));
    }

    fn attachment_volume(&self) -> io::Result<[u8; 8]> {
        let Some(Ok(Some(volume))) = self.volume.get() else {
            return Err(io::Error::other("could not identify attached FSKit volume"));
        };
        if self.detached.load(Ordering::Acquire) || mounted_volume(self.path)? != Some(*volume) {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "FSKit volume changed before attachment",
            ));
        }
        Ok(*volume)
    }

    fn unmount(&self) -> io::Result<()> {
        if self.detached.load(Ordering::Acquire) || self.attempted.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let Some(Ok(Some(volume))) = self.volume.get() else {
            return Err(io::Error::other(
                "could not identify FSKit volume for unmount",
            ));
        };
        if mounted_volume(self.path)?.as_ref() != Some(volume)
            || self.detached.load(Ordering::Acquire)
        {
            return Ok(());
        }
        if unsafe { libc::unmount(self.path.as_ptr(), 0) } == -1 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

fn mounted_volume(path: &CStr) -> io::Result<Option<[u8; 8]>> {
    let count = mount_count(ptr::null_mut(), 0)?;
    let mut entries = vec![MaybeUninit::<libc::statfs>::uninit(); count];
    let bytes = c_int::try_from(size_of_val(entries.as_slice())).map_err(io::Error::other)?;
    let returned = mount_count(entries.as_mut_ptr().cast(), bytes)?;
    let mut identity = None;
    for entry in entries.into_iter().take(returned) {
        let entry = unsafe { entry.assume_init() };
        let name = entry.f_mntonname.map(|byte| byte as u8);
        if CStr::from_bytes_until_nul(&name).ok() == Some(path) {
            if identity.is_some() {
                return Ok(None);
            }
            let volume = unsafe { std::mem::transmute::<libc::fsid_t, [u8; 8]>(entry.f_fsid) };
            identity = Some(volume);
        }
    }
    Ok(identity)
}

fn mount_count(entries: *mut libc::statfs, bytes: c_int) -> io::Result<usize> {
    let count = unsafe { libc::getfsstat(entries, bytes, libc::MNT_NOWAIT) };
    usize::try_from(count).map_err(|_| io::Error::last_os_error())
}

struct Bridge {
    session: UnixDatagram,
    relay: UnixDatagram,
    detached: AtomicBool,
    closing: AtomicBool,
    transport_error: Mutex<Option<io::Error>>,
}

impl Bridge {
    fn new() -> io::Result<Self> {
        let (session, relay) = UnixDatagram::pair()?;
        let size = SOCKET_BUFFER;
        for socket in [&session, &relay] {
            for option in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
                let result = unsafe {
                    libc::setsockopt(
                        socket.as_raw_fd(),
                        libc::SOL_SOCKET,
                        option,
                        (&raw const size).cast(),
                        size_of_val(&size) as libc::socklen_t,
                    )
                };
                if result == -1 {
                    return Err(io::Error::last_os_error());
                }
            }
        }
        Ok(Self {
            session,
            relay,
            detached: AtomicBool::new(false),
            closing: AtomicBool::new(false),
            transport_error: Mutex::new(None),
        })
    }

    fn run(
        &self,
        channel: &impl MountChannel,
        mountpoint: &Path,
        serve: impl FnOnce(UnixDatagram, SyncSender<()>) -> io::Result<()> + Send,
        mounted: impl FnOnce(),
        attached: impl FnOnce() -> io::Result<()>,
        unmount: impl Fn() -> io::Result<()>,
    ) -> io::Result<()> {
        let socket = self.session.try_clone()?;
        let (ready, initialized) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            let close = Close {
                bridge: self,
                channel,
            };
            let requests = thread::Builder::new()
                .name("nessa-storage-fskit-requests".into())
                .spawn_scoped(scope, || {
                    let result = self.requests(channel);
                    self.record_transport_error(result);
                })?;
            let replies = thread::Builder::new()
                .name("nessa-storage-fskit-replies".into())
                .spawn_scoped(scope, || {
                    let result = self.replies(channel);
                    self.record_transport_error(result);
                })?;
            let session = thread::Builder::new()
                .name("nessa-storage-fskit-session".into())
                .spawn_scoped(scope, move || {
                    let result = serve(socket, ready);
                    let drained = send(&self.session, &[]);
                    if drained.is_err() {
                        self.stop();
                    }
                    (result, drained)
                })?;

            channel.mount(mountpoint)?;
            mounted();
            let unmount = || {
                if self.detached.load(Ordering::Acquire) {
                    return Ok(());
                }
                unmount()
            };
            let initialized = initialized.recv().is_ok();
            let attachment = if initialized {
                match attached() {
                    Err(error) if unmount().is_err() => return Err(error),
                    result => Some(result),
                }
            } else {
                None
            };

            let session = session.join().unwrap_or_else(|_| {
                self.stop();
                (
                    Err(io::Error::other("FSKit session thread panicked")),
                    Ok(()),
                )
            });
            let replies = join(replies);
            let result = match session.0 {
                Err(error)
                    if initialized
                        && self.detached.load(Ordering::Acquire)
                        && error.kind() == io::ErrorKind::InvalidData =>
                {
                    Ok(())
                }
                result => result,
            };
            let result = replies.and(result).and(session.1);
            if !matches!(attachment, Some(Err(_)))
                && (result.is_err()
                    || self.transport_error.lock().unwrap().is_some()
                    || !initialized)
            {
                let _ = unmount();
            }
            drop(close);
            let requests = join(requests);
            let transport = self
                .transport_error
                .lock()
                .unwrap()
                .take()
                .map_or(Ok(()), Err);
            let result = match attachment {
                Some(attachment) => attachment.and(result),
                None => result.and(Err(io::Error::new(
                    io::ErrorKind::NotConnected,
                    "FSKit session ended before initialization",
                ))),
            };
            transport.and(requests).and(result)
        })
    }

    fn record_transport_error(&self, result: io::Result<()>) {
        if let Err(error) = result {
            let mut first = self.transport_error.lock().unwrap();
            if first.is_none() && !self.closing.load(Ordering::Acquire) {
                *first = Some(error);
                self.stop();
            }
        }
    }

    fn stop(&self) {
        let _ = self.session.shutdown(Shutdown::Both);
        let _ = self.relay.shutdown(Shutdown::Both);
    }

    fn requests(&self, channel: &impl MountChannel) -> io::Result<()> {
        let mut buffer = vec![0; MAX_MESSAGE + 1];
        loop {
            let size = match channel.receive(&mut buffer) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.raw_os_error() == Some(libc::ENODEV) => 0,
                result => result?,
            };
            if size == 0 {
                if !self.closing.load(Ordering::Acquire) {
                    self.detached.store(true, Ordering::Release);
                }
                let _ = self.session.shutdown(Shutdown::Read);
                return Ok(());
            }
            send(&self.relay, message(&buffer, size)?)?;
        }
    }

    fn replies(&self, channel: &impl MountChannel) -> io::Result<()> {
        let mut buffer = vec![0; MAX_MESSAGE + 1];
        loop {
            match self.relay.recv(&mut buffer) {
                Ok(0) => return Ok(()),
                Ok(size) => channel.send(message(&buffer, size)?)?,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

struct Close<'a, C: MountChannel> {
    bridge: &'a Bridge,
    channel: &'a C,
}

impl<C: MountChannel> Drop for Close<'_, C> {
    fn drop(&mut self) {
        self.bridge.closing.store(true, Ordering::Release);
        self.bridge.stop();
        self.channel.close();
    }
}

fn message(buffer: &[u8], size: usize) -> io::Result<&[u8]> {
    if size > MAX_MESSAGE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "FSKit message exceeds the transport limit",
        ));
    }
    Ok(&buffer[..size])
}

fn send(socket: &UnixDatagram, message: &[u8]) -> io::Result<()> {
    loop {
        match socket.send(message) {
            Ok(sent) if sent == message.len() => return Ok(()),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "short FSKit datagram",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

fn join(worker: ScopedJoinHandle<'_, ()>) -> io::Result<()> {
    worker
        .join()
        .map_err(|_| io::Error::other("FSKit transport thread panicked"))
}

#[cfg(test)]
mod tests;
