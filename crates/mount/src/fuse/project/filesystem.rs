use std::ffi::OsStr;
use std::io;
use std::time::{Duration, SystemTime};

use fuser::{
    BsdFileFlags, Errno, FileHandle, Filesystem, FopenFlags, Generation, INodeNo, InitFlags,
    KernelConfig, LockOwner, OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate, ReplyData,
    ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr,
    Request, TimeOrNow, WriteFlags,
};
use nessa_storage_project::{Entry, MAX_ENTRIES, MAX_FILE_BYTES, local_blob};

use super::{BLOCK_SIZE, Project, sync_workspace};

const TTL: Duration = Duration::ZERO;

impl Filesystem for Project {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        let _ = config.add_capabilities(InitFlags::FUSE_ATOMIC_O_TRUNC);
        Ok(())
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.lookup(parent, name) {
            Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn forget(&self, _: &Request, ino: INodeNo, nlookup: u64) {
        self.state.lock().unwrap().forget(ino, nlookup);
    }

    fn getattr(&self, _: &Request, ino: INodeNo, handle: Option<FileHandle>, reply: ReplyAttr) {
        match self.getattr(ino, handle) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn setattr(
        &self,
        _: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _: Option<TimeOrNow>,
        _: Option<TimeOrNow>,
        _: Option<SystemTime>,
        handle: Option<FileHandle>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        flags: Option<BsdFileFlags>,
        _: bool,
        reply: ReplyAttr,
    ) {
        if uid.is_some_and(|uid| uid != self.attributes.uid)
            || gid.is_some_and(|gid| gid != self.attributes.gid)
            || flags.is_some_and(|flags| !flags.is_empty())
        {
            return reply.error(Errno::EPERM);
        }
        match self.setattr(ino, handle, size, mode) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn mkdir(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        _: u32,
        _: u32,
        _: Owner,
        reply: ReplyEntry,
    ) {
        match self.insert(parent, name, Entry::Directory, None) {
            Ok((attr, _)) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn create(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        _: bool,
        _: Owner,
        reply: ReplyCreate,
    ) {
        match self.insert(
            parent,
            name,
            empty_file(mode & !umask),
            Some(OpenFlags(flags)),
        ) {
            Ok((attr, Some(handle))) => reply.created(
                &TTL,
                &attr,
                Generation(0),
                handle,
                FopenFlags::FOPEN_DIRECT_IO,
            ),
            Ok((_, None)) => reply.error(Errno::EIO),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn mknod(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _: u32,
        _: Owner,
        reply: ReplyEntry,
    ) {
        if u64::from(mode) & u64::from(libc::S_IFMT) != u64::from(libc::S_IFREG) {
            return reply.error(Errno::EPERM);
        }
        match self.insert(parent, name, empty_file(mode & !umask), None) {
            Ok((attr, _)) => reply.entry(&TTL, &attr, Generation(0)),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn unlink(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        empty(reply, self.remove(parent, name, false));
    }

    fn rmdir(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        empty(reply, self.remove(parent, name, true));
    }

    fn rename(
        &self,
        _: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        #[cfg(target_os = "linux")]
        let no_replace = RenameFlags::RENAME_NOREPLACE;
        #[cfg(target_os = "macos")]
        let no_replace = RenameFlags::RENAME_EXCL;
        if !no_replace.contains(flags) {
            return reply.error(Errno::EINVAL);
        }
        empty(
            reply,
            self.rename(
                (parent, name),
                (newparent, newname),
                flags.contains(no_replace),
            ),
        );
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        match self.open(ino, flags) {
            Ok(handle) => reply.opened(handle, FopenFlags::FOPEN_DIRECT_IO),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn read(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        size: u32,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyData,
    ) {
        match self.read(ino, handle, offset, size) {
            Ok(bytes) => reply.data(&bytes),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn write(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
        _: WriteFlags,
        flags: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let result = self.write(ino, handle, offset, data).and_then(|size| {
            if flags.0 & (libc::O_SYNC | libc::O_DSYNC) != 0 {
                self.flush(ino, handle)?;
                sync_workspace(&self.workspace)?;
            }
            Ok(size)
        });
        match result {
            Ok(size) => reply.written(size),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn flush(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        _: LockOwner,
        reply: ReplyEmpty,
    ) {
        empty(reply, self.flush(ino, handle));
    }

    fn release(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        _: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        empty(reply, self.release(ino, handle));
    }

    fn fsync(&self, _: &Request, ino: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        empty(reply, self.fsync_file(ino, handle));
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        match self.opendir(ino) {
            Ok(handle) => reply.opened(handle, FopenFlags::empty()),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn readdir(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let entries = match self.state.lock().unwrap().directory(ino, handle) {
            Ok(entries) => entries,
            Err(error) => return reply.error(errno(error)),
        };
        for (index, (ino, kind, name)) in entries.iter().enumerate() {
            let next = index as u64 + 1;
            if next > offset && reply.add(*ino, next, *kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        empty(
            reply,
            self.state.lock().unwrap().close_directory(ino, handle),
        );
    }

    fn fsyncdir(&self, _: &Request, ino: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        let directory = self.state.lock().unwrap().directory(ino, handle);
        empty(
            reply,
            directory.and_then(|_| sync_workspace(&self.workspace)),
        );
    }

    fn statfs(&self, _: &Request, _: INodeNo, reply: ReplyStatfs) {
        let entries = self.workspace.tree().len() as u64;
        let max_entries = MAX_ENTRIES as u64;
        let blocks_per_entry = (MAX_FILE_BYTES as u64).div_ceil(u64::from(BLOCK_SIZE));
        let free_entries = max_entries.saturating_sub(entries);
        let free_blocks = free_entries * blocks_per_entry;
        reply.statfs(
            max_entries * blocks_per_entry,
            free_blocks,
            free_blocks,
            max_entries,
            free_entries,
            BLOCK_SIZE,
            255,
            BLOCK_SIZE,
        );
    }

    fn getxattr(&self, _: &Request, _: INodeNo, _: &OsStr, _: u32, reply: ReplyXattr) {
        reply.error(Errno::NO_XATTR);
    }

    fn listxattr(&self, _: &Request, _: INodeNo, size: u32, reply: ReplyXattr) {
        if size == 0 {
            reply.size(0);
        } else {
            reply.data(&[]);
        }
    }
}

impl Project {
    pub(super) fn fsync_file(&self, ino: INodeNo, handle: FileHandle) -> io::Result<()> {
        self.flush(ino, handle)?;
        sync_workspace(&self.workspace)
    }
}

fn empty_file(mode: u32) -> Entry {
    Entry::File {
        blob: local_blob(Vec::new()),
        executable: mode & 0o111 != 0,
    }
}

fn empty(reply: ReplyEmpty, result: io::Result<()>) {
    match result {
        Ok(()) => reply.ok(),
        Err(error) => reply.error(errno(error)),
    }
}

fn errno(error: io::Error) -> Errno {
    if let Some(errno) = error.raw_os_error() {
        return Errno::from_i32(errno);
    }
    match error.kind() {
        io::ErrorKind::InvalidInput => Errno::EINVAL,
        io::ErrorKind::NotFound => Errno::ENOENT,
        io::ErrorKind::NotADirectory => Errno::ENOTDIR,
        io::ErrorKind::AlreadyExists => Errno::EEXIST,
        io::ErrorKind::StorageFull => Errno::ENOSPC,
        io::ErrorKind::Interrupted => Errno::EINTR,
        io::ErrorKind::PermissionDenied => Errno::EACCES,
        io::ErrorKind::TimedOut => Errno::ETIMEDOUT,
        io::ErrorKind::OutOfMemory => Errno::ENOMEM,
        _ => super::super::read_errno(error),
    }
}
