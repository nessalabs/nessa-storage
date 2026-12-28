use std::ffi::OsStr;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEmpty,
    ReplyEntry, ReplyOpen, ReplyStatfs, ReplyXattr, Request, Session,
};
use nessa_storage_core::Reader;
use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;
use signal_hook::low_level::emulate_default_handler;

const FILE: INodeNo = INodeNo(2);
const TTL: Duration = Duration::from_secs(60);
const BLOCK_SIZE: u32 = 4096;
const MAX_NAME_BYTES: usize = 255;

pub(super) fn mount(reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()> {
    validate_filename(filename)?;
    if reader.size() > i64::MAX as u64 {
        return Err(io::Error::from_raw_os_error(libc::EFBIG));
    }

    let mountpoint = empty_directory(mountpoint)?;
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let close_signals = signals.handle();
    let filesystem = SingleFile::new(reader, filename);
    let mut session = Session::new(filesystem, mountpoint, &config())?;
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
        let result = session.run();
        close_signals.close();
        result
    })
}

fn config() -> Config {
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("nessa-storage".into()),
        MountOption::RO,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::NoExec,
    ];
    #[cfg(target_os = "linux")]
    {
        config.n_threads = Some(4);
    }
    config
}

fn validate_filename(name: &str) -> io::Result<()> {
    if name.is_empty()
        || matches!(name, "." | "..")
        || name.len() > MAX_NAME_BYTES
        || name.contains(['/', '\0'])
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mount filename must be a single POSIX filename of at most 255 bytes",
        ));
    }
    Ok(())
}

fn empty_directory(path: &Path) -> io::Result<PathBuf> {
    // Check the final component even when the caller supplies a trailing slash.
    let path = match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => parent.join(name),
        _ => path.to_path_buf(),
    };
    if !fs::symlink_metadata(&path)?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mount point must be an existing directory",
        ));
    }
    let path = path.canonicalize()?;
    if fs::read_dir(&path)?.next().transpose()?.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::DirectoryNotEmpty,
            format!("mount point is not empty: {}", path.display()),
        ));
    }
    Ok(path)
}

struct SingleFile {
    reader: Arc<Reader>,
    name: String,
    root_attr: FileAttr,
    file_attr: FileAttr,
}

impl SingleFile {
    fn new(reader: Arc<Reader>, name: &str) -> Self {
        let now = SystemTime::now();
        // These calls only retrieve the process's current effective IDs.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let root_attr = FileAttr {
            ino: INodeNo::ROOT,
            size: 0,
            blocks: 0,
            atime: now,
            mtime: now,
            ctime: now,
            crtime: now,
            kind: FileType::Directory,
            perm: 0o500,
            nlink: 2,
            uid,
            gid,
            rdev: 0,
            blksize: BLOCK_SIZE,
            flags: 0,
        };
        let size = reader.size();
        let file_attr = FileAttr {
            ino: FILE,
            size,
            blocks: size.div_ceil(512),
            kind: FileType::RegularFile,
            perm: 0o400,
            nlink: 1,
            ..root_attr
        };

        Self {
            reader,
            name: name.into(),
            root_attr,
            file_attr,
        }
    }

    fn attr(&self, ino: INodeNo) -> Result<&FileAttr, Errno> {
        match ino {
            INodeNo::ROOT => Ok(&self.root_attr),
            FILE => Ok(&self.file_attr),
            _ => Err(Errno::ENOENT),
        }
    }

    fn read_file(&self, ino: INodeNo, offset: u64, size: u32) -> Result<Vec<u8>, Errno> {
        if self.attr(ino)?.kind == FileType::Directory {
            return Err(Errno::EISDIR);
        }
        let length = self
            .file_attr
            .size
            .saturating_sub(offset)
            .min(u64::from(size)) as usize;
        if length == 0 {
            return Ok(Vec::new());
        }
        self.reader.read_at(offset, length).map_err(read_errno)
    }
}

fn read_errno(error: io::Error) -> Errno {
    if let Some(errno) = error.raw_os_error() {
        return Errno::from_i32(errno);
    }
    match error.kind() {
        io::ErrorKind::Interrupted => Errno::EINTR,
        io::ErrorKind::PermissionDenied => Errno::EACCES,
        io::ErrorKind::TimedOut => Errno::ETIMEDOUT,
        io::ErrorKind::OutOfMemory => Errno::ENOMEM,
        _ => Errno::EIO,
    }
}

impl Filesystem for SingleFile {
    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let attr = match self.attr(parent) {
            Ok(attr) if attr.kind != FileType::Directory => return reply.error(Errno::ENOTDIR),
            Ok(_) if name == OsStr::new(&self.name) => &self.file_attr,
            Ok(_) if name == "." || name == ".." => &self.root_attr,
            _ => return reply.error(Errno::ENOENT),
        };
        reply.entry(&TTL, attr, Generation(0));
    }

    fn getattr(&self, _: &Request, ino: INodeNo, _: Option<FileHandle>, reply: ReplyAttr) {
        match self.attr(ino) {
            Ok(attr) => reply.attr(&TTL, attr),
            Err(errno) => reply.error(errno),
        }
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        match self.attr(ino) {
            Err(errno) => reply.error(errno),
            Ok(attr) if attr.kind == FileType::Directory => reply.error(Errno::EISDIR),
            Ok(_) if flags.0 & (libc::O_ACCMODE | libc::O_TRUNC) != libc::O_RDONLY => {
                reply.error(Errno::EROFS);
            }
            Ok(_) => reply.opened(FileHandle(0), FopenFlags::FOPEN_KEEP_CACHE),
        }
    }

    fn read(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        match self.read_file(ino, offset, size) {
            Ok(bytes) => reply.data(&bytes),
            Err(errno) => reply.error(errno),
        }
    }

    fn flush(&self, _: &Request, _: INodeNo, _: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        reply.ok();
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        match self.attr(ino) {
            Ok(attr) if attr.kind == FileType::Directory => {
                reply.opened(FileHandle(0), FopenFlags::empty());
            }
            Ok(_) => reply.error(Errno::ENOTDIR),
            Err(errno) => reply.error(errno),
        }
    }

    fn readdir(
        &self,
        _: &Request,
        ino: INodeNo,
        _: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        match self.attr(ino) {
            Ok(attr) if attr.kind == FileType::Directory => {}
            Ok(_) => return reply.error(Errno::ENOTDIR),
            Err(errno) => return reply.error(errno),
        }
        let entries = [
            (INodeNo::ROOT, FileType::Directory, "."),
            (INodeNo::ROOT, FileType::Directory, ".."),
            (FILE, FileType::RegularFile, &self.name),
        ];
        for (index, (ino, kind, name)) in entries.into_iter().enumerate() {
            let next_offset = index as u64 + 1;
            if next_offset > offset && reply.add(ino, next_offset, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn statfs(&self, _: &Request, _: INodeNo, reply: ReplyStatfs) {
        reply.statfs(
            self.file_attr.size.div_ceil(u64::from(BLOCK_SIZE)),
            0,
            0,
            2,
            0,
            BLOCK_SIZE,
            MAX_NAME_BYTES as u32,
            BLOCK_SIZE,
        );
    }

    fn getxattr(&self, _: &Request, ino: INodeNo, _: &OsStr, _: u32, reply: ReplyXattr) {
        reply.error(self.attr(ino).err().unwrap_or(Errno::NO_XATTR));
    }

    fn listxattr(&self, _: &Request, ino: INodeNo, size: u32, reply: ReplyXattr) {
        match self.attr(ino) {
            Ok(_) if size == 0 => reply.size(0),
            Ok(_) => reply.data(&[]),
            Err(errno) => reply.error(errno),
        }
    }
}

#[cfg(test)]
mod tests;
