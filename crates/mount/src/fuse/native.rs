use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::SystemTime;

use fuser::{Config, Filesystem, Session};
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use signal_hook::low_level::emulate_default_handler;

use super::{Attributes, MountHost, SingleFile};

#[cfg(target_os = "macos")]
mod fskit;
#[cfg(target_os = "macos")]
pub(super) use fskit::serve as serve_fskit;

pub(super) struct Native;

impl MountHost for Native {
    fn is_directory(&mut self, path: &Path) -> io::Result<bool> {
        Ok(fs::symlink_metadata(path)?.is_dir())
    }

    fn canonicalize(&mut self, path: &Path) -> io::Result<PathBuf> {
        path.canonicalize()
    }

    fn is_empty(&mut self, path: &Path) -> io::Result<bool> {
        Ok(fs::read_dir(path)?.next().transpose()?.is_none())
    }

    fn attributes(&mut self) -> Attributes {
        let now = now();
        // These calls only retrieve the process's current effective IDs.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        Attributes { now, uid, gid }
    }

    fn serve(
        &mut self,
        mountpoint: &Path,
        filesystem: SingleFile,
        config: &Config,
    ) -> io::Result<()> {
        serve(filesystem, mountpoint, config, || Ok(()))
    }
}

pub(super) fn now() -> SystemTime {
    SystemTime::now()
}

pub(super) fn serve(
    filesystem: impl Filesystem,
    mountpoint: &Path,
    config: &Config,
    attached: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let close_signals = signals.handle();
    let mut session = Session::new(filesystem, mountpoint, config)?;
    let mut unmounter = session.unmount_callable();
    thread::scope(|scope| {
        thread::Builder::new()
            .name("nessa-storage-unmount".into())
            .spawn_scoped(scope, move || {
                let mut signals = signals.forever();
                if signals.next().is_some() {
                    if let Err(error) = unmounter.unmount() {
                        eprintln!("Could not unmount nessa-storage: {error}");
                    }
                    // A second termination request retains its process-level meaning.
                    if let Some(signal) = signals.next() {
                        let _ = emulate_default_handler(signal);
                    }
                }
            })?;
        let result = attached().and_then(|()| session.run());
        close_signals.close();
        result
    })
}
