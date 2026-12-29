use std::collections::hash_map::RandomState;
use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use fuser::{
    BsdFileFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags,
    Generation, INodeNo, LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory,
    ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite, ReplyXattr, Request, TimeOrNow, WriteFlags,
};
#[cfg(target_os = "linux")]
use fuser::{InitFlags, KernelConfig};
use nessa_storage_project::{Blob, Entry, PublishedView, ReadView, read_range};

use super::filesystem::{empty, errno};
use super::{
    Attributes, File, MountHost, State, checked_entry, kind, lookup_entry, native, os,
    prepare_mountpoint, project_attr,
};

const SNAPSHOT_TTL: Duration = super::super::TTL;
const READ_ONLY: Errno = Errno::EROFS;
const HANDLELESS: FileHandle = FileHandle(0);
const FILE_FLAGS: FopenFlags = {
    #[cfg(target_os = "linux")]
    {
        FopenFlags::FOPEN_KEEP_CACHE.union(FopenFlags::FOPEN_NOFLUSH)
    }
    #[cfg(target_os = "macos")]
    {
        FopenFlags::FOPEN_KEEP_CACHE
    }
};
const DIRECTORY_FLAGS: FopenFlags = {
    #[cfg(target_os = "linux")]
    {
        FopenFlags::FOPEN_CACHE_DIR.union(FopenFlags::FOPEN_KEEP_CACHE)
    }
    #[cfg(target_os = "macos")]
    {
        FopenFlags::empty()
    }
};

pub(crate) fn mount_snapshot(published: PublishedView, mountpoint: &Path) -> io::Result<()> {
    let mountpoint = prepare_mountpoint(mountpoint)?;
    let snapshot = SnapshotMount::new(published, native::Native.attributes());
    native::serve(snapshot, &mountpoint, &config(), || Ok(()))
}

fn config() -> Config {
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("nessa-storage-snapshot".into()),
        MountOption::RO,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::NoAtime,
    ];
    #[cfg(target_os = "linux")]
    {
        config.n_threads = Some(4);
    }
    config
}

struct SnapshotMount {
    published: PublishedView,
    state: Mutex<State>,
    attributes: Attributes,
    inode_hints: RandomState,
    no_open: bool,
    last_read_view: Mutex<Option<(INodeNo, Arc<ReadView>)>>,
}

impl SnapshotMount {
    fn new(published: PublishedView, attributes: Attributes) -> Self {
        Self {
            published,
            state: Mutex::new(State::new()),
            attributes,
            inode_hints: RandomState::new(),
            no_open: false,
            last_read_view: Mutex::new(None),
        }
    }

    fn with_inode<T, R>(
        &self,
        ino: INodeNo,
        resolve: impl FnOnce(&str, FileType) -> io::Result<T>,
        finish: impl FnOnce(&mut State, String, T) -> io::Result<R>,
    ) -> io::Result<R> {
        let (path, expected) = {
            let state = self.state.lock().unwrap();
            let (path, expected) = state.binding(ino)?;
            (path.to_owned(), expected)
        };
        let result = resolve(&path, expected)?;
        let mut state = self.state.lock().unwrap();
        state.binding(ino)?;
        finish(&mut state, path, result)
    }

    fn lookup(&self, parent: INodeNo, name: &OsStr) -> io::Result<Option<FileAttr>> {
        self.with_inode(
            parent,
            |path, expected| lookup_entry(self.published.view(), path, expected, name),
            |state, _, (path, entry)| {
                Ok(entry.map(|entry| {
                    let ino = state.reference(&path, kind(&entry));
                    self.attr(ino, &entry)
                }))
            },
        )
    }

    fn attr(&self, ino: INodeNo, entry: &Entry) -> FileAttr {
        readonly_attr(project_attr(self.attributes, ino, entry))
    }

    fn getattr(&self, ino: INodeNo, handle: Option<FileHandle>) -> io::Result<FileAttr> {
        let handleless = self.no_open && handle == Some(HANDLELESS);
        if let Some(handle) = handle.filter(|_| !handleless) {
            let state = self.state.lock().unwrap();
            if let Ok(file) = state.file(ino, handle) {
                return Ok(readonly_attr(
                    file.lock().unwrap().attr(self.attributes, ino),
                ));
            }
            state.directory(ino, handle)?;
            return Ok(self.attr(ino, &Entry::Directory));
        }
        self.with_inode(
            ino,
            |path, expected| checked_entry(self.published.view(), path, expected),
            |_, _, entry| {
                if handleless && matches!(entry, Entry::Directory) {
                    return Err(os(libc::EBADF));
                }
                Ok(self.attr(ino, &entry))
            },
        )
    }

    fn open(&self, ino: INodeNo, flags: OpenFlags) -> io::Result<FileHandle> {
        check_readonly(flags)?;
        if self.no_open {
            self.check_file(ino)?;
            return Err(os(libc::ENOSYS));
        }
        self.with_inode(
            ino,
            |path, expected| checked_entry(self.published.view(), path, expected),
            |state, path, entry| {
                let file = File::new(ino, path, &entry, flags, self.attributes.now)?;
                Ok(state.open(ino, file))
            },
        )
    }

    fn read(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        size: u32,
    ) -> io::Result<Vec<u8>> {
        if self.no_open {
            if handle != HANDLELESS {
                return Err(os(libc::EBADF));
            }
            return self.read_handleless(ino, offset, size as usize);
        }
        let file = self.state.lock().unwrap().file(ino, handle)?;
        let view = file.lock().unwrap().read_view()?;
        view.read_range(self.published.store(), offset, size as usize)
    }

    fn read_handleless(&self, ino: INodeNo, offset: u64, size: usize) -> io::Result<Vec<u8>> {
        let cached = {
            let state = self.state.lock().unwrap();
            if state.binding(ino)?.1 != FileType::RegularFile {
                return Err(os(libc::EBADF));
            }
            self.last_read_view
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(cached_ino, _)| *cached_ino == ino)
                .map(|(_, view)| Arc::clone(view))
        };
        if let Some(view) = cached {
            return view.read_range(self.published.store(), offset, size);
        }

        let blob = self.with_inode(
            ino,
            |path, expected| checked_entry(self.published.view(), path, expected),
            |_, _, entry| match entry {
                Entry::File { blob, .. } => Ok(blob),
                Entry::Directory => Err(os(libc::EBADF)),
            },
        )?;
        if !matches!(blob, Blob::Chunks { .. }) {
            return read_range(self.published.store(), &blob, offset, size);
        }
        let view = Arc::new(ReadView::new(&blob)?);
        *self.last_read_view.lock().unwrap() = Some((ino, Arc::clone(&view)));
        view.read_range(self.published.store(), offset, size)
    }

    fn check_file(&self, ino: INodeNo) -> io::Result<()> {
        let state = self.state.lock().unwrap();
        let (_, kind) = state.binding(ino)?;
        if kind != FileType::RegularFile {
            return Err(os(libc::EISDIR));
        }
        Ok(())
    }

    fn flush(&self, ino: INodeNo, handle: FileHandle) -> io::Result<()> {
        if self.no_open && handle == HANDLELESS {
            self.check_file(ino)?;
            return Err(os(libc::ENOSYS));
        }
        self.state.lock().unwrap().file(ino, handle).map(|_| ())
    }

    fn release(&self, ino: INodeNo, handle: FileHandle) -> io::Result<()> {
        if self.no_open && handle == HANDLELESS {
            return self.check_file(ino);
        }
        let mut state = self.state.lock().unwrap();
        state.file(ino, handle)?;
        state.close_file(handle, ino);
        Ok(())
    }

    fn opendir(&self, ino: INodeNo, flags: OpenFlags) -> io::Result<FileHandle> {
        check_readonly(flags)?;
        self.with_inode(
            ino,
            |path, expected| checked_entry(self.published.view(), path, expected),
            |state, path, entry| {
                if !matches!(entry, Entry::Directory) {
                    return Err(os(libc::ENOTDIR));
                }
                Ok(state.open_directory(
                    self.published.view().clone(),
                    path,
                    ino,
                    self.inode_hints.clone(),
                ))
            },
        )
    }

    fn read_directory(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        add: impl FnMut(INodeNo, u64, FileType, &str) -> bool,
    ) -> io::Result<()> {
        let directory = self.state.lock().unwrap().directory(ino, handle)?;
        directory.read(offset, add)
    }
}

fn readonly_attr(mut attr: FileAttr) -> FileAttr {
    attr.perm &= !0o222;
    attr
}

fn check_readonly(flags: OpenFlags) -> io::Result<()> {
    if flags.0 & (libc::O_ACCMODE | libc::O_TRUNC | libc::O_CREAT) != libc::O_RDONLY {
        return Err(os(libc::EROFS));
    }
    Ok(())
}

impl Filesystem for SnapshotMount {
    #[cfg(target_os = "linux")]
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> io::Result<()> {
        self.no_open = config
            .add_capabilities(InitFlags::FUSE_NO_OPEN_SUPPORT)
            .is_ok();
        Ok(())
    }

    fn lookup(&self, _: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        match self.lookup(parent, name) {
            Ok(Some(attr)) => reply.entry(&SNAPSHOT_TTL, &attr, Generation(0)),
            #[cfg(target_os = "linux")]
            Ok(None) => reply.entry_with_ttls(
                &Duration::ZERO,
                &SNAPSHOT_TTL,
                &self.attr(INodeNo(0), &Entry::Directory),
                Generation(0),
            ),
            #[cfg(target_os = "macos")]
            Ok(None) => reply.error(Errno::ENOENT),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn forget(&self, _: &Request, ino: INodeNo, count: u64) {
        self.state.lock().unwrap().forget(ino, count);
    }

    fn getattr(&self, _: &Request, ino: INodeNo, handle: Option<FileHandle>, reply: ReplyAttr) {
        match self.getattr(ino, handle) {
            Ok(attr) => reply.attr(&SNAPSHOT_TTL, &attr),
            Err(error) => reply.error(errno(error)),
        }
    }

    fn setattr(
        &self,
        _: &Request,
        _: INodeNo,
        _: Option<u32>,
        _: Option<u32>,
        _: Option<u32>,
        _: Option<u64>,
        _: Option<TimeOrNow>,
        _: Option<TimeOrNow>,
        _: Option<SystemTime>,
        _: Option<FileHandle>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<SystemTime>,
        _: Option<BsdFileFlags>,
        _: bool,
        reply: ReplyAttr,
    ) {
        reply.error(READ_ONLY);
    }

    fn open(&self, _: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        match self.open(ino, flags) {
            Ok(handle) => reply.opened(handle, FILE_FLAGS),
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
        _: INodeNo,
        _: FileHandle,
        _: u64,
        _: &[u8],
        _: WriteFlags,
        _: OpenFlags,
        _: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        reply.error(READ_ONLY);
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

    fn opendir(&self, _: &Request, ino: INodeNo, flags: OpenFlags, reply: ReplyOpen) {
        match self.opendir(ino, flags) {
            Ok(handle) => reply.opened(handle, DIRECTORY_FLAGS),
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
        let read = self.read_directory(ino, handle, offset, |child, next, kind, name| {
            !reply.add(child, next, kind, name)
        });
        match read {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(errno(error)),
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
        empty(
            reply,
            self.state.lock().unwrap().close_directory(ino, handle),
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

#[cfg(test)]
mod tests;
