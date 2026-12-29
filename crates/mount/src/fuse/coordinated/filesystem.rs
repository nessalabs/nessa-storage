use std::ffi::OsStr;
use std::io;
use std::time::{Duration, SystemTime};

#[cfg(target_os = "linux")]
use fuser::AccessFlags;
use fuser::{
    BsdFileFlags, Errno, FileHandle, Filesystem, FopenFlags, Generation, INodeNo, KernelConfig,
    LockOwner, OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, TimeOrNow, WriteFlags,
};
use nessa_storage_core::MAX_FILENAME_BYTES;
use nessa_storage_project::MAX_FILE_BYTES;
use nessa_storage_project::coordinated::Request as Call;

use super::{BLOCK_SIZE, Coordinated, init_config};

pub(super) const TTL: Duration = Duration::ZERO;
const FILE_OPEN: FopenFlags = FopenFlags::FOPEN_DIRECT_IO;

impl Filesystem for Coordinated {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        init_config(config)
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.lookup(parent, name) {
            Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
            Err(errno) => reply.error(errno),
        }
    }

    fn forget(&self, _: &Request, ino: INodeNo, nlookup: u64) {
        let _ = self.done(Call::Forget {
            ino: ino.0,
            count: nlookup,
        });
    }

    fn getattr(&self, _: &Request, ino: INodeNo, handle: Option<FileHandle>, reply: ReplyAttr) {
        match self.getattr(ino, handle) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(errno) => reply.error(errno),
        }
    }

    #[cfg(target_os = "linux")]
    fn access(&self, _: &Request, ino: INodeNo, mask: AccessFlags, reply: ReplyEmpty) {
        empty(reply, self.check_access(ino, mask));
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
            Err(errno) => reply.error(errno),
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
        match self.mkdir(parent, name) {
            Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
            Err(errno) => reply.error(errno),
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
        match self.create(parent, name, mode & !umask, OpenFlags(flags)) {
            Ok((attr, handle)) => reply.created(&TTL, &attr, Generation(0), handle, FILE_OPEN),
            Err(errno) => reply.error(errno),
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
        let result = self
            .create(
                parent,
                name,
                mode & !umask,
                OpenFlags(libc::O_RDONLY | libc::O_EXCL),
            )
            .and_then(|(attr, handle)| {
                self.close(attr.ino, handle)?;
                Ok(attr)
            });
        match result {
            Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
            Err(errno) => reply.error(errno),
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
        new_parent: INodeNo,
        new_name: &OsStr,
        flags: RenameFlags,
        _: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        empty(
            reply,
            self.rename(parent, name, new_parent, new_name, flags),
        );
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        match self.open(ino, flags) {
            Ok(handle) => reply.opened(handle, FILE_OPEN),
            Err(errno) => reply.error(errno),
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
            Err(errno) => reply.error(errno),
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
        match self.write(ino, handle, offset, data, flags) {
            Ok(size) => reply.written(size),
            Err(errno) => reply.error(errno),
        }
    }

    fn flush(&self, _: &Request, _: INodeNo, _: FileHandle, _: LockOwner, reply: ReplyEmpty) {
        empty(reply, self.flush());
    }

    fn release(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        flags: OpenFlags,
        _: Option<LockOwner>,
        _: bool,
        reply: ReplyEmpty,
    ) {
        empty(reply, self.release(ino, handle, flags));
    }

    fn fsync(&self, _: &Request, ino: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        empty(reply, self.sync(ino, handle));
    }

    fn opendir(&self, _: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        match self.opendir(ino) {
            Ok(handle) => reply.opened(handle, FopenFlags::empty()),
            Err(errno) => reply.error(errno),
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
        match self.readdir(ino, handle, offset, |ino, offset, kind, name| {
            reply.add(ino, offset, kind, name)
        }) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        }
    }

    fn releasedir(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        _: OpenFlags,
        reply: ReplyEmpty,
    ) {
        empty(reply, self.close(ino, handle));
    }

    fn fsyncdir(&self, _: &Request, ino: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        empty(reply, self.sync(ino, handle));
    }

    #[cfg(target_os = "linux")]
    fn setlk(
        &self,
        _: &Request,
        ino: INodeNo,
        handle: FileHandle,
        _: LockOwner,
        start: u64,
        end: u64,
        typ: i32,
        _: u32,
        sleep: bool,
        reply: ReplyEmpty,
    ) {
        empty(reply, self.lock(ino, handle, (start, end), typ, sleep));
    }

    fn statfs(&self, _: &Request, _: INodeNo, reply: ReplyStatfs) {
        let (entries, capacity) = match self.stat() {
            Ok(stats) => stats,
            Err(errno) => return reply.error(errno),
        };
        let free = capacity - entries;
        let blocks_per_entry = (MAX_FILE_BYTES as u64).div_ceil(u64::from(BLOCK_SIZE));
        let free_blocks = free.saturating_mul(blocks_per_entry);
        reply.statfs(
            capacity.saturating_mul(blocks_per_entry),
            free_blocks,
            free_blocks,
            capacity,
            free,
            BLOCK_SIZE,
            MAX_FILENAME_BYTES as u32,
            BLOCK_SIZE,
        );
    }
}

fn empty(reply: ReplyEmpty, result: Result<(), Errno>) {
    match result {
        Ok(()) => reply.ok(),
        Err(errno) => reply.error(errno),
    }
}
