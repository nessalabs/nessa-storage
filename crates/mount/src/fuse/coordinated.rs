use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

#[cfg(target_os = "linux")]
use fuser::{AccessFlags, SessionACL};
use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, INodeNo, InitFlags, KernelConfig, MountOption,
    OpenFlags, RenameFlags,
};
use nessa_storage_project::coordinated::{
    Access, Attr, Client, Fault, HandleOperation, Kind, MAX_IO, Request, Response,
};

use self::queue::{Action, Queue};
use super::{Attributes, BLOCK_SIZE, MountHost, native, prepare_mountpoint};
use crate::CoordinatedWorkers;

mod filesystem;
mod queue;
#[cfg(test)]
mod tests;

pub(crate) fn mount_coordinated(
    client: Arc<dyn Client>,
    mountpoint: &Path,
    workers: CoordinatedWorkers,
) -> io::Result<()> {
    let mountpoint = prepare_mountpoint(mountpoint)?;
    let queue = Arc::new(Queue::default());
    let filesystem = Coordinated {
        client,
        attributes: native::Native.attributes(),
        queue: queue.clone(),
    };
    native::serve(filesystem, &mountpoint, &config(workers), || Ok(()))?;
    if queue.fenced() {
        return Err(io::Error::from_raw_os_error(libc::EIO));
    }
    Ok(())
}

fn config(workers: CoordinatedWorkers) -> Config {
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("nessa-storage-coordinated".to_owned()),
        MountOption::RW,
        #[cfg(target_os = "macos")]
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::NoAtime,
    ];
    config.n_threads = match workers {
        CoordinatedWorkers::One => None,
        CoordinatedWorkers::Two => Some(2),
        CoordinatedWorkers::Four => Some(4),
    };
    #[cfg(target_os = "linux")]
    {
        config.acl = SessionACL::Owner;
    }
    config
}

fn init_config(config: &mut KernelConfig) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    config
        .add_capabilities(InitFlags::FUSE_FLOCK_LOCKS | InitFlags::FUSE_ATOMIC_O_TRUNC)
        .map_err(|flags| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                format!("required FUSE capabilities unavailable: {flags:?}"),
            )
        })?;
    #[cfg(target_os = "macos")]
    let _ = config.add_capabilities(InitFlags::FUSE_ATOMIC_O_TRUNC);
    config
        .set_max_write(MAX_IO as u32)
        .map_err(|size| io::Error::other(format!("FUSE maximum write limit refused: {size}")))?;
    Ok(())
}

struct Coordinated {
    client: Arc<dyn Client>,
    attributes: Attributes,
    queue: Arc<Queue>,
}

impl Coordinated {
    fn call<T>(
        &self,
        request: Request,
        project: impl FnOnce(Response) -> Option<T>,
    ) -> Result<T, Errno> {
        self.submit(Action::Request(request), project)
    }

    fn submit<T>(
        &self,
        action: Action,
        project: impl FnOnce(Response) -> Option<T>,
    ) -> Result<T, Errno> {
        project(
            self.queue
                .call(self.client.as_ref(), action)
                .map_err(errno)?,
        )
        .ok_or(Errno::EIO)
    }

    fn done(&self, request: Request) -> Result<(), Errno> {
        self.call(request, |response| {
            matches!(response, Response::Done).then_some(())
        })
    }

    fn lookup(&self, parent: INodeNo, name: &OsStr) -> Result<FileAttr, Errno> {
        self.attribute(Request::Lookup {
            parent: parent.0,
            name: basename(name)?,
        })
    }

    fn getattr(&self, ino: INodeNo, handle: Option<FileHandle>) -> Result<FileAttr, Errno> {
        self.attribute(Request::Attr {
            ino: ino.0,
            handle: handle.map(|id| id.0),
        })
    }

    #[cfg(target_os = "linux")]
    fn check_access(&self, ino: INodeNo, mask: AccessFlags) -> Result<(), Errno> {
        let attr = self.getattr(ino, None)?;
        let owner_mode = (i32::from(attr.perm) >> 6) & 0o7;
        if mask.bits() & !owner_mode != 0 {
            return Err(Errno::EACCES);
        }
        Ok(())
    }

    fn setattr(
        &self,
        ino: INodeNo,
        handle: Option<FileHandle>,
        size: Option<u64>,
        mode: Option<u32>,
    ) -> Result<FileAttr, Errno> {
        self.attribute(Request::SetAttr {
            ino: ino.0,
            handle: handle.map(|id| id.0),
            size,
            executable: mode.map(executable),
        })
    }

    fn mkdir(&self, parent: INodeNo, name: &OsStr) -> Result<FileAttr, Errno> {
        self.attribute(Request::Mkdir {
            parent: parent.0,
            name: basename(name)?,
        })
    }

    fn attribute(&self, request: Request) -> Result<FileAttr, Errno> {
        self.call(request, |response| match response {
            Response::Attr(attr) => Some(self.file_attr(attr)),
            _ => None,
        })
    }

    fn create(
        &self,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        flags: OpenFlags,
    ) -> Result<(FileAttr, FileHandle), Errno> {
        self.opened(Request::Create {
            parent: parent.0,
            name: basename(name)?,
            executable: executable(mode),
            exclusive: flags.0 & libc::O_EXCL != 0,
            access: access(flags)?,
        })
    }

    fn open(&self, ino: INodeNo, flags: OpenFlags) -> Result<FileHandle, Errno> {
        let access = access(flags)?;
        let action = if read_only(access) {
            Action::Handle(HandleOperation::Open { ino: ino.0 })
        } else {
            Action::Request(Request::Open { ino: ino.0, access })
        };
        self.submit(action, |response| match response {
            Response::Opened { handle, .. } => Some(FileHandle(handle)),
            _ => None,
        })
    }

    fn opendir(&self, ino: INodeNo) -> Result<FileHandle, Errno> {
        self.call(Request::OpenDir { ino: ino.0 }, |response| match response {
            Response::Directory { handle, .. } => Some(FileHandle(handle)),
            _ => None,
        })
    }

    fn opened(&self, request: Request) -> Result<(FileAttr, FileHandle), Errno> {
        self.call(request, |response| match response {
            Response::Opened { attr, handle } => Some((self.file_attr(attr), FileHandle(handle))),
            _ => None,
        })
    }

    fn read(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        size: u32,
    ) -> Result<Vec<u8>, Errno> {
        if size as usize > MAX_IO {
            return Err(Errno::EFBIG);
        }
        self.call(
            Request::Read {
                ino: ino.0,
                handle: handle.0,
                offset,
                size,
                known: None,
                delegate: false,
            },
            |response| match response {
                Response::Data {
                    bytes: Some(bytes),
                    delegated: false,
                    ..
                } => Some(bytes),
                _ => None,
            },
        )
    }

    fn write(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        offset: u64,
        data: &[u8],
        flags: OpenFlags,
    ) -> Result<u32, Errno> {
        if data.len() > MAX_IO {
            return Err(Errno::EFBIG);
        }
        let sync = flags.0 & (libc::O_SYNC | libc::O_DSYNC) != 0;
        self.call(
            Request::Write {
                ino: ino.0,
                handle: handle.0,
                offset,
                data: data.to_vec(),
                append: flags.0 & libc::O_APPEND != 0,
                sync,
            },
            |response| match response {
                Response::Written(count) => Some(count),
                _ => None,
            },
        )
    }

    fn flush(&self) -> Result<(), Errno> {
        self.submit(Action::Flush, |response| {
            matches!(response, Response::Done).then_some(())
        })
    }

    fn release(&self, ino: INodeNo, handle: FileHandle, flags: OpenFlags) -> Result<(), Errno> {
        if access(flags).is_ok_and(read_only) {
            return self.submit(
                Action::Handle(HandleOperation::Close {
                    ino: ino.0,
                    handle: handle.0,
                }),
                |response| matches!(response, Response::Done).then_some(()),
            );
        }
        self.close(ino, handle)
    }

    fn close(&self, ino: INodeNo, handle: FileHandle) -> Result<(), Errno> {
        self.done(Request::Close {
            ino: ino.0,
            handle: handle.0,
        })
    }

    fn sync(&self, ino: INodeNo, handle: FileHandle) -> Result<(), Errno> {
        self.done(Request::Sync {
            ino: ino.0,
            handle: handle.0,
        })
    }

    fn remove(&self, parent: INodeNo, name: &OsStr, directory: bool) -> Result<(), Errno> {
        self.done(Request::Remove {
            parent: parent.0,
            name: basename(name)?,
            directory,
        })
    }

    fn rename(
        &self,
        parent: INodeNo,
        name: &OsStr,
        new_parent: INodeNo,
        new_name: &OsStr,
        flags: RenameFlags,
    ) -> Result<(), Errno> {
        #[cfg(target_os = "linux")]
        let no_replace = RenameFlags::RENAME_NOREPLACE;
        #[cfg(target_os = "macos")]
        let no_replace = RenameFlags::RENAME_EXCL;
        if !no_replace.contains(flags) {
            return Err(Errno::EINVAL);
        }
        self.done(Request::Rename {
            parent: parent.0,
            name: basename(name)?,
            new_parent: new_parent.0,
            new_name: basename(new_name)?,
            exclusive: flags.contains(no_replace),
        })
    }

    fn readdir(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        mut offset: u64,
        mut push: impl FnMut(INodeNo, u64, FileType, &str) -> bool,
    ) -> Result<(), Errno> {
        loop {
            let rows = self.call(
                Request::ReadDir {
                    ino: ino.0,
                    handle: handle.0,
                    offset,
                },
                |response| match response {
                    Response::Rows(rows) => Some(rows),
                    _ => None,
                },
            )?;
            if rows.is_empty() {
                return Ok(());
            }
            for row in rows {
                offset += 1;
                if push(INodeNo(row.ino), offset, file_type(row.kind), &row.name) {
                    return Ok(());
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn lock(
        &self,
        ino: INodeNo,
        handle: FileHandle,
        range: (u64, u64),
        typ: i32,
        sleep: bool,
    ) -> Result<(), Errno> {
        use nessa_storage_project::coordinated::Lock;

        if range != (0, i64::MAX as u64) {
            return Err(Errno::EOPNOTSUPP);
        }
        let lock = match typ {
            libc::F_RDLCK => Lock::Shared,
            libc::F_WRLCK => Lock::Exclusive,
            libc::F_UNLCK => Lock::Unlock,
            _ => return Err(Errno::EINVAL),
        };
        match self.done(Request::Lock {
            ino: ino.0,
            handle: handle.0,
            lock,
        }) {
            Err(Errno::EAGAIN) if sleep => Err(Errno::EOPNOTSUPP),
            result => result,
        }
    }

    fn stat(&self) -> Result<(u64, u64), Errno> {
        self.call(Request::Stat, |response| match response {
            Response::Stat { entries, capacity } => Some((entries, capacity)),
            _ => None,
        })
    }

    fn file_attr(&self, attr: Attr) -> FileAttr {
        let Attributes { now, uid, gid } = self.attributes;
        let modified = now
            .checked_add(Duration::from_nanos(attr.generation))
            .unwrap_or(now);
        let (perm, nlink) = match attr.kind {
            Kind::Directory => (0o755, 2),
            Kind::File if attr.executable => (0o755, 1),
            Kind::File => (0o644, 1),
        };
        FileAttr {
            ino: INodeNo(attr.ino),
            size: attr.size,
            blocks: attr.size.div_ceil(512),
            atime: now,
            mtime: modified,
            ctime: modified,
            crtime: now,
            kind: file_type(attr.kind),
            perm,
            nlink: if attr.linked { nlink } else { 0 },
            uid,
            gid,
            rdev: 0,
            blksize: BLOCK_SIZE,
            flags: 0,
        }
    }
}

fn access(flags: OpenFlags) -> Result<Access, Errno> {
    let (read, write) = match flags.0 & libc::O_ACCMODE {
        libc::O_RDONLY => (true, false),
        libc::O_WRONLY => (false, true),
        libc::O_RDWR => (true, true),
        _ => return Err(Errno::EINVAL),
    };
    Ok(Access {
        read,
        write,
        truncate: flags.0 & libc::O_TRUNC != 0,
    })
}

fn read_only(access: Access) -> bool {
    access.read && !access.write && !access.truncate
}

fn executable(mode: u32) -> bool {
    mode & 0o111 != 0
}

fn basename(name: &OsStr) -> Result<String, Errno> {
    name.to_str().map(str::to_owned).ok_or(Errno::EINVAL)
}

fn file_type(kind: Kind) -> FileType {
    match kind {
        Kind::File => FileType::RegularFile,
        Kind::Directory => FileType::Directory,
    }
}

fn errno(fault: Fault) -> Errno {
    match fault {
        Fault::Missing => Errno::ENOENT,
        Fault::Exists => Errno::EEXIST,
        Fault::NotDirectory => Errno::ENOTDIR,
        Fault::IsDirectory => Errno::EISDIR,
        Fault::NotEmpty => Errno::ENOTEMPTY,
        Fault::Invalid => Errno::EINVAL,
        Fault::BadHandle => Errno::EBADF,
        Fault::Stale => Errno::ESTALE,
        Fault::TooLarge => Errno::EFBIG,
        Fault::Full => Errno::ENOSPC,
        Fault::Busy => Errno::EAGAIN,
        Fault::Denied => Errno::EACCES,
        Fault::Unsupported => Errno::EOPNOTSUPP,
        Fault::Io | Fault::Disconnected => Errno::EIO,
    }
}
