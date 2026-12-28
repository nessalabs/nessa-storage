use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEmpty,
    ReplyEntry, ReplyOpen, ReplyStatfs, ReplyXattr, Request,
};
use nessa_storage_core::{MAX_FILENAME_BYTES, validate_filename};
use nessa_storage_reader::Reader;

mod coordinated;
mod native;
mod project;

pub(super) use coordinated::mount_coordinated;
pub(super) use project::{mount_project, mount_snapshot};

const FILE: INodeNo = INodeNo(2);
const TTL: Duration = Duration::from_secs(60);
const BLOCK_SIZE: u32 = 4096;

#[derive(Clone, Copy)]
struct Attributes {
    now: SystemTime,
    uid: u32,
    gid: u32,
}

trait MountHost {
    fn is_directory(&mut self, path: &Path) -> io::Result<bool>;
    fn canonicalize(&mut self, path: &Path) -> io::Result<PathBuf>;
    fn is_empty(&mut self, path: &Path) -> io::Result<bool>;
    fn attributes(&mut self) -> Attributes;
    fn serve(
        &mut self,
        mountpoint: &Path,
        filesystem: SingleFile,
        config: &Config,
    ) -> io::Result<()>;
}

pub(super) fn mount(reader: Arc<Reader>, filename: &str, mountpoint: &Path) -> io::Result<()> {
    mount_with(&mut native::Native, reader, filename, mountpoint)
}

fn mount_with(
    host: &mut impl MountHost,
    reader: Arc<Reader>,
    filename: &str,
    mountpoint: &Path,
) -> io::Result<()> {
    validate_filename(filename)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    if reader.size() > i64::MAX as u64 {
        return Err(io::Error::from_raw_os_error(libc::EFBIG));
    }

    let mountpoint = empty_directory(host, mountpoint)?;
    let metadata = host.attributes();
    let filesystem = SingleFile::new(reader, filename, metadata);
    host.serve(&mountpoint, filesystem, &config())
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

pub(super) fn prepare_mountpoint(path: &Path) -> io::Result<PathBuf> {
    empty_directory(&mut native::Native, path)
}

fn empty_directory(host: &mut impl MountHost, path: &Path) -> io::Result<PathBuf> {
    // Check the final component even when the caller supplies a trailing slash.
    let path = match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => parent.join(name),
        _ => path.to_path_buf(),
    };
    if !host.is_directory(&path)? {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mount point must be an existing directory",
        ));
    }
    let path = host.canonicalize(&path)?;
    if !host.is_empty(&path)? {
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
    fn new(reader: Arc<Reader>, name: &str, Attributes { now, uid, gid }: Attributes) -> Self {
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

    fn lookup_entry(&self, parent: INodeNo, name: &OsStr) -> Result<&FileAttr, Errno> {
        self.dir_attr(parent)?;
        match name {
            name if name == OsStr::new(&self.name) => Ok(&self.file_attr),
            name if name == "." || name == ".." => Ok(&self.root_attr),
            _ => Err(Errno::ENOENT),
        }
    }

    fn dir_attr(&self, ino: INodeNo) -> Result<&FileAttr, Errno> {
        let attr = self.attr(ino)?;
        if attr.kind != FileType::Directory {
            return Err(Errno::ENOTDIR);
        }
        Ok(attr)
    }

    fn dir_entries(&self, ino: INodeNo) -> Result<[(INodeNo, FileType, &str); 3], Errno> {
        self.dir_attr(ino)?;
        Ok([
            (INodeNo::ROOT, FileType::Directory, "."),
            (INodeNo::ROOT, FileType::Directory, ".."),
            (FILE, FileType::RegularFile, &self.name),
        ])
    }

    fn open_file(&self, ino: INodeNo, flags: OpenFlags) -> Result<(), Errno> {
        if self.attr(ino)?.kind == FileType::Directory {
            return Err(Errno::EISDIR);
        }
        if flags.0 & (libc::O_ACCMODE | libc::O_TRUNC) != libc::O_RDONLY {
            return Err(Errno::EROFS);
        }
        Ok(())
    }

    fn read_file(&self, ino: INodeNo, offset: u64, size: u32) -> Result<Vec<u8>, Errno> {
        if self.attr(ino)?.kind == FileType::Directory {
            return Err(Errno::EISDIR);
        }
        self.reader
            .read_at(offset, size as usize)
            .map_err(read_errno)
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
        match self.lookup_entry(parent, name) {
            Ok(attr) => reply.entry(&TTL, attr, Generation(0)),
            Err(errno) => reply.error(errno),
        }
    }

    fn getattr(&self, _: &Request, ino: INodeNo, _: Option<FileHandle>, reply: ReplyAttr) {
        match self.attr(ino) {
            Ok(attr) => reply.attr(&TTL, attr),
            Err(errno) => reply.error(errno),
        }
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        match self.open_file(ino, flags) {
            Ok(()) => reply.opened(FileHandle(0), FopenFlags::FOPEN_KEEP_CACHE),
            Err(errno) => reply.error(errno),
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
        match self.dir_attr(ino) {
            Ok(_) => reply.opened(FileHandle(0), FopenFlags::empty()),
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
        let entries = match self.dir_entries(ino) {
            Ok(entries) => entries,
            Err(errno) => return reply.error(errno),
        };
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
            MAX_FILENAME_BYTES as u32,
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
