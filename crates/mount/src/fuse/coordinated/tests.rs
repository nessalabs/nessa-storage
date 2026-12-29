use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use nessa_storage_core::identity::INODE_HINT_BIT;
use nessa_storage_project::coordinated::{ROOT, Row, WINDOW};

use super::*;

type Exchange = (Request, Result<Response, Fault>);

struct Script(Mutex<VecDeque<Exchange>>);

impl Client for Script {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let (expected, response) = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected request");
        assert_eq!(request, &expected);
        response
    }
}

fn mount(exchanges: impl IntoIterator<Item = Exchange>) -> (Coordinated, Arc<Script>) {
    let script = Arc::new(Script(Mutex::new(exchanges.into_iter().collect())));
    let fs = Coordinated {
        client: script.clone(),
        attributes: Attributes {
            now: UNIX_EPOCH,
            uid: 100,
            gid: 101,
        },
        queue: Arc::default(),
    };
    (fs, script)
}

const FILE: INodeNo = INodeNo(2);
const ID: FileHandle = FileHandle(5);

fn attr(ino: u64, kind: Kind) -> Attr {
    Attr {
        ino,
        kind,
        size: 0,
        executable: kind == Kind::Directory,
        linked: true,
        generation: 0,
    }
}

#[test]
fn spec_coord_007_flags() {
    let file = Attr {
        executable: true,
        ..attr(FILE.0, Kind::File)
    };
    let (fs, script) = mount([
        (
            Request::Create {
                parent: ROOT,
                name: "run".into(),
                executable: true,
                exclusive: true,
                access: Access {
                    read: false,
                    write: true,
                    truncate: false,
                },
            },
            Ok(Response::Opened {
                attr: file,
                handle: ID.0,
            }),
        ),
        (
            Request::Open {
                ino: FILE.0,
                access: Access {
                    read: true,
                    write: true,
                    truncate: true,
                },
            },
            Ok(Response::Opened {
                attr: file,
                handle: ID.0,
            }),
        ),
        (
            Request::Write {
                ino: FILE.0,
                handle: ID.0,
                offset: 12,
                data: vec![2, 3],
                append: true,
                sync: true,
            },
            Ok(Response::Written(2)),
        ),
        (
            Request::Write {
                ino: FILE.0,
                handle: ID.0,
                offset: 12,
                data: vec![2, 3],
                append: false,
                sync: false,
            },
            Ok(Response::Written(2)),
        ),
        (
            Request::Read {
                ino: FILE.0,
                handle: ID.0,
                offset: 12,
                size: 2,
                known: None,
                delegate: false,
            },
            Ok(Response::Data {
                generation: 1,
                file_size: 22,
                bytes: Some(vec![2, 3]),
                delegated: false,
            }),
        ),
        (
            Request::Read {
                ino: FILE.0,
                handle: ID.0,
                offset: 12,
                size: 2,
                known: None,
                delegate: false,
            },
            Ok(Response::Data {
                generation: 2,
                file_size: 14,
                bytes: Some(vec![4, 5]),
                delegated: false,
            }),
        ),
        (
            Request::SetAttr {
                ino: FILE.0,
                handle: Some(ID.0),
                size: Some(9),
                executable: Some(false),
            },
            Ok(Response::Attr(Attr {
                size: 9,
                executable: false,
                generation: 1,
                ..file
            })),
        ),
        (
            Request::Sync {
                ino: FILE.0,
                handle: ID.0,
            },
            Ok(Response::Done),
        ),
        (
            Request::Close {
                ino: FILE.0,
                handle: ID.0,
            },
            Ok(Response::Done),
        ),
    ]);

    let (created, handle) = fs
        .create(
            INodeNo::ROOT,
            OsStr::new("run"),
            0o755,
            OpenFlags(libc::O_WRONLY | libc::O_EXCL | libc::O_APPEND),
        )
        .unwrap();
    assert_eq!((created.ino, created.perm, handle), (FILE, 0o755, ID));
    assert_eq!(
        fs.open(FILE, OpenFlags(libc::O_RDWR | libc::O_TRUNC)),
        Ok(ID)
    );
    assert_eq!(
        fs.write(
            FILE,
            ID,
            12,
            &[2, 3],
            OpenFlags(libc::O_DSYNC | libc::O_APPEND)
        ),
        Ok(2)
    );
    assert_eq!(
        fs.write(FILE, ID, 12, &[2, 3], OpenFlags(libc::O_WRONLY)),
        Ok(2)
    );
    assert_eq!(fs.read(FILE, ID, 12, 2), Ok(vec![2, 3]));
    assert_eq!(fs.read(FILE, ID, 12, 2), Ok(vec![4, 5]));
    let resized = fs.setattr(FILE, Some(ID), Some(9), Some(0o644)).unwrap();
    assert_eq!((resized.size, resized.perm), (9, 0o644));
    assert!(resized.mtime > created.mtime);
    assert_eq!(fs.flush(), Ok(()));
    assert_eq!(fs.flush(), Ok(()));
    assert_eq!(fs.sync(FILE, ID), Ok(()));
    assert_eq!(fs.close(FILE, ID), Ok(()));
    assert_eq!(
        config(CoordinatedWorkers::One)
            .mount_options
            .contains(&MountOption::DefaultPermissions),
        cfg!(target_os = "macos")
    );
    assert!(script.0.lock().unwrap().is_empty());
}

#[test]
fn spec_parallel_008_configured() {
    assert_eq!(
        config(CoordinatedWorkers::default()).n_threads.unwrap_or(1),
        1
    );
    #[cfg(target_os = "linux")]
    for (workers, expected) in [(CoordinatedWorkers::Two, 2), (CoordinatedWorkers::Four, 4)] {
        assert_eq!(config(workers).n_threads, Some(expected));
    }
    #[cfg(target_os = "macos")]
    for workers in [CoordinatedWorkers::Two, CoordinatedWorkers::Four] {
        let (filesystem, _) = mount([]);
        let error =
            crate::mount_coordinated_with_workers(filesystem.client, Path::new(""), workers)
                .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn spec_kernel_001_owner() {
    let config = config(CoordinatedWorkers::One);
    assert_eq!(config.acl, SessionACL::Owner);
    assert!(
        !config
            .mount_options
            .contains(&MountOption::DefaultPermissions)
    );
    assert!(config.mount_options.contains(&MountOption::NoDev));
    assert!(config.mount_options.contains(&MountOption::NoSuid));

    let query = Request::Attr {
        ino: FILE.0,
        handle: None,
    };
    let (fs, script) = mount([
        (query.clone(), Ok(Response::Attr(attr(FILE.0, Kind::File)))),
        (query.clone(), Ok(Response::Attr(attr(FILE.0, Kind::File)))),
        (query, Err(Fault::Missing)),
    ]);
    assert_eq!(
        fs.check_access(FILE, AccessFlags::R_OK | AccessFlags::W_OK),
        Ok(())
    );
    assert_eq!(fs.check_access(FILE, AccessFlags::F_OK), Ok(()));
    assert_eq!(fs.check_access(FILE, AccessFlags::F_OK), Err(Errno::ENOENT));
    assert!(script.0.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn spec_kernel_001_execute() {
    let query = Request::Attr {
        ino: FILE.0,
        handle: None,
    };
    let file = attr(FILE.0, Kind::File);
    let executable = Attr {
        executable: true,
        generation: 1,
        ..file
    };
    let revoked = Attr {
        generation: 2,
        ..file
    };
    let root = Request::Attr {
        ino: ROOT,
        handle: None,
    };
    let (fs, script) = mount([
        (query.clone(), Ok(Response::Attr(file))),
        (query.clone(), Ok(Response::Attr(executable))),
        (query, Ok(Response::Attr(revoked))),
        (root, Ok(Response::Attr(attr(ROOT, Kind::Directory)))),
    ]);
    assert_eq!(fs.check_access(FILE, AccessFlags::X_OK), Err(Errno::EACCES));
    assert_eq!(
        fs.check_access(FILE, AccessFlags::R_OK | AccessFlags::X_OK),
        Ok(())
    );
    assert_eq!(fs.check_access(FILE, AccessFlags::X_OK), Err(Errno::EACCES));
    assert_eq!(fs.check_access(INodeNo::ROOT, AccessFlags::X_OK), Ok(()));
    assert!(script.0.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn spec_kernel_001_fenced() {
    let query = Request::Attr {
        ino: FILE.0,
        handle: None,
    };
    let (fs, script) = mount([(query, Err(Fault::Disconnected))]);
    assert_eq!(fs.check_access(FILE, AccessFlags::F_OK), Err(Errno::EIO));
    assert_eq!(fs.check_access(FILE, AccessFlags::X_OK), Err(Errno::EIO));
    assert_eq!(fs.flush(), Err(Errno::EIO));
    assert!(script.0.lock().unwrap().is_empty());
}

#[test]
fn spec_kernel_001_metadata() {
    assert_eq!(filesystem::TTL, Duration::ZERO);
    let query = Request::Attr {
        ino: FILE.0,
        handle: None,
    };
    let initial = attr(FILE.0, Kind::File);
    let updated = Attr {
        size: 8,
        executable: true,
        generation: 1,
        ..initial
    };
    let (fs, script) = mount([
        (query.clone(), Ok(Response::Attr(initial))),
        (query, Ok(Response::Attr(updated))),
    ]);
    let before = fs.getattr(FILE, None).unwrap();
    let after = fs.getattr(FILE, None).unwrap();
    assert_eq!((before.size, before.perm), (0, 0o644));
    assert_eq!((after.size, after.perm), (8, 0o755));
    assert!(after.mtime > before.mtime);
    assert!(script.0.lock().unwrap().is_empty());
}

#[test]
fn coordinated_read_rejects_short_bytes_before_eof() {
    let read = Request::Read {
        ino: FILE.0,
        handle: ID.0,
        offset: 12,
        size: 2,
        known: None,
        delegate: false,
    };
    let reply = |file_size| Response::Data {
        generation: 1,
        file_size,
        bytes: Some(vec![2]),
        delegated: false,
    };
    let (fs, script) = mount([(read.clone(), Ok(reply(13))), (read, Ok(reply(14)))]);
    assert_eq!(fs.read(FILE, ID, 12, 2), Ok(vec![2]));
    assert_eq!(fs.read(FILE, ID, 12, 2), Err(Errno::EIO));
    assert_eq!(fs.read(FILE, ID, 12, 2), Err(Errno::EIO));
    assert!(script.0.lock().unwrap().is_empty());
}

#[test]
fn spec_coord_007_errors() {
    let write = Request::Write {
        ino: FILE.0,
        handle: ID.0,
        offset: 0,
        data: vec![8],
        append: false,
        sync: false,
    };
    for uncertain in [
        Err(Fault::Disconnected),
        Ok(Response::Written(2)),
        Ok(Response::Written(0)),
        Ok(Response::Done),
    ] {
        let (fs, script) = mount([
            (
                Request::Lookup {
                    parent: ROOT,
                    name: "missing".into(),
                },
                Err(Fault::Missing),
            ),
            (
                Request::Sync {
                    ino: FILE.0,
                    handle: ID.0,
                },
                Err(Fault::Io),
            ),
            (write.clone(), Err(Fault::Full)),
            (write.clone(), uncertain),
        ]);
        assert_eq!(
            fs.lookup(INodeNo::ROOT, OsStr::new("missing")).unwrap_err(),
            Errno::ENOENT
        );
        assert_eq!(fs.sync(FILE, ID), Err(Errno::EIO));
        assert_eq!(
            fs.write(FILE, ID, 0, &[8], OpenFlags(libc::O_WRONLY)),
            Err(Errno::ENOSPC)
        );
        assert_eq!(
            fs.write(FILE, ID, 0, &[8], OpenFlags(libc::O_WRONLY)),
            Err(Errno::EIO)
        );
        assert_eq!(fs.flush(), Err(Errno::EIO));
        assert_eq!(fs.close(FILE, ID), Err(Errno::EIO));
        assert_eq!(fs.read(FILE, ID, 0, 1), Err(Errno::EIO));
        assert!(script.0.lock().unwrap().is_empty());
    }
}

#[test]
fn spec_coord_007_directory() {
    let dir = INodeNo(3);
    let read = |offset| Request::ReadDir {
        ino: dir.0,
        handle: ID.0,
        offset,
    };
    let mut initial = vec![
        Row {
            name: ".".into(),
            ino: dir.0,
            kind: Kind::Directory,
        },
        Row {
            name: "..".into(),
            ino: ROOT,
            kind: Kind::Directory,
        },
    ];
    initial.extend((2..WINDOW).map(|row| Row {
        name: format!("file-{row:04}"),
        ino: INODE_HINT_BIT | row as u64,
        kind: Kind::File,
    }));
    let last = Row {
        name: "last".into(),
        ino: INODE_HINT_BIT | WINDOW as u64,
        kind: Kind::File,
    };
    let (fs, script) = mount([
        (
            Request::OpenDir { ino: dir.0 },
            Ok(Response::Directory {
                attr: attr(dir.0, Kind::Directory),
                handle: ID.0,
                rows: Some(initial.clone()),
            }),
        ),
        (read(0), Ok(Response::Rows(initial.clone()))),
        (read(2), Ok(Response::Rows(initial[2..].to_vec()))),
        (read(WINDOW as u64), Ok(Response::Rows(vec![last.clone()]))),
        (read(WINDOW as u64 + 1), Ok(Response::Rows(Vec::new()))),
        (read(0), Ok(Response::Rows(initial))),
        (read(WINDOW as u64), Ok(Response::Rows(vec![last]))),
        (read(WINDOW as u64 + 1), Ok(Response::Rows(Vec::new()))),
        (
            Request::Sync {
                ino: dir.0,
                handle: ID.0,
            },
            Ok(Response::Done),
        ),
        (
            Request::Close {
                ino: dir.0,
                handle: ID.0,
            },
            Ok(Response::Done),
        ),
    ]);
    assert_eq!(fs.opendir(dir), Ok(ID));
    let mut small = Vec::new();
    fs.readdir(dir, ID, 0, |ino, next, kind, name| {
        if small.len() == 2 {
            return true;
        }
        small.push((ino, next, kind, name.to_owned()));
        false
    })
    .unwrap();
    assert_eq!(
        small,
        vec![
            (dir, 1, FileType::Directory, ".".into()),
            (INodeNo::ROOT, 2, FileType::Directory, "..".into())
        ],
    );

    let mut resumed = Vec::new();
    fs.readdir(dir, ID, small[1].1, |_, next, _, name| {
        resumed.push((next, name.to_owned()));
        false
    })
    .unwrap();
    assert_eq!(resumed.first(), Some(&(3, "file-0002".into())));
    assert_eq!(resumed.last(), Some(&(WINDOW as u64 + 1, "last".into())));

    let mut offsets = Vec::new();
    fs.readdir(dir, ID, 0, |_, next, _, _| {
        offsets.push(next);
        false
    })
    .unwrap();
    assert_eq!(offsets, (1..=WINDOW as u64 + 1).collect::<Vec<_>>());
    assert_eq!(fs.sync(dir, ID), Ok(()));
    assert_eq!(fs.close(dir, ID), Ok(()));
    assert!(script.0.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn flock_releases_only_on_unlock_or_final_close() {
    use nessa_storage_project::coordinated::Lock;

    let range = (0, i64::MAX as u64);
    let lock = |lock| Request::Lock {
        ino: FILE.0,
        handle: ID.0,
        lock,
    };
    let (fs, script) = mount([
        (lock(Lock::Exclusive), Err(Fault::Busy)),
        (lock(Lock::Exclusive), Err(Fault::Busy)),
        (lock(Lock::Shared), Ok(Response::Done)),
        (lock(Lock::Unlock), Ok(Response::Done)),
        (lock(Lock::Exclusive), Ok(Response::Done)),
        (
            Request::Close {
                ino: FILE.0,
                handle: ID.0,
            },
            Ok(Response::Done),
        ),
    ]);
    assert_eq!(
        fs.lock(FILE, ID, range, libc::F_WRLCK, false),
        Err(Errno::EAGAIN)
    );
    assert_eq!(
        fs.lock(FILE, ID, range, libc::F_WRLCK, true),
        Err(Errno::EOPNOTSUPP)
    );
    assert_eq!(
        fs.lock(FILE, ID, (1, 4), libc::F_WRLCK, false),
        Err(Errno::EOPNOTSUPP)
    );
    assert_eq!(fs.lock(FILE, ID, range, libc::F_RDLCK, false), Ok(()));
    assert_eq!(fs.lock(FILE, ID, range, libc::F_UNLCK, false), Ok(()));
    assert_eq!(fs.lock(FILE, ID, range, libc::F_WRLCK, false), Ok(()));
    assert_eq!(fs.flush(), Ok(()));
    assert_eq!(fs.flush(), Ok(()));
    assert_eq!(fs.close(FILE, ID), Ok(()));
    assert!(script.0.lock().unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires /dev/fuse and permission to mount"]
fn linux_kernel_flock_follows_the_open_file_description() {
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;

    use nessa_storage_project::coordinated::Lock;

    struct Locks {
        next: AtomicU64,
        held: Mutex<Option<u64>>,
        released: mpsc::Sender<()>,
    }

    impl Client for Locks {
        fn call(&self, request: &Request) -> Result<Response, Fault> {
            let file = attr(FILE.0, Kind::File);
            match request {
                Request::Attr { ino: ROOT, .. } => Ok(Response::Attr(attr(ROOT, Kind::Directory))),
                Request::Lookup { parent: ROOT, name } if name == "item" => {
                    Ok(Response::Attr(file))
                }
                Request::Attr { ino, .. } if *ino == FILE.0 => Ok(Response::Attr(file)),
                Request::Open { ino, .. } if *ino == FILE.0 => Ok(Response::Opened {
                    attr: file,
                    handle: self.next.fetch_add(1, Ordering::Relaxed),
                }),
                Request::Lock { handle, lock, .. } => {
                    let mut held = self.held.lock().unwrap();
                    match lock {
                        Lock::Exclusive if held.is_some_and(|owner| owner != *handle) => {
                            return Err(Fault::Busy);
                        }
                        Lock::Exclusive => *held = Some(*handle),
                        Lock::Unlock if *held == Some(*handle) => *held = None,
                        _ => {}
                    }
                    Ok(Response::Done)
                }
                Request::Close { handle, .. } => {
                    let mut held = self.held.lock().unwrap();
                    if *held == Some(*handle) {
                        *held = None;
                        let _ = self.released.send(());
                    }
                    Ok(Response::Done)
                }
                Request::Forget { .. } => Ok(Response::Done),
                unexpected => panic!("unexpected request: {unexpected:?}"),
            }
        }
    }

    fn flock(file: &File, operation: i32) -> io::Result<()> {
        let status = unsafe { libc::flock(file.as_raw_fd(), operation) };
        if status == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    let (released, observed) = mpsc::channel();
    let locks = Arc::new(Locks {
        next: AtomicU64::new(1),
        held: Mutex::default(),
        released,
    });
    let mountpoint = tempfile::tempdir().unwrap();
    let fs = Coordinated {
        client: locks.clone(),
        attributes: native::Native.attributes(),
        queue: Arc::default(),
    };
    let mount =
        fuser::spawn_mount(fs, mountpoint.path(), &config(CoordinatedWorkers::One)).unwrap();
    let path = mountpoint.path().join("item");
    let first = File::open(&path).unwrap();
    let duplicate = first.try_clone().unwrap();
    let second = File::open(&path).unwrap();
    flock(&first, libc::LOCK_EX | libc::LOCK_NB).unwrap();
    assert!(locks.held.lock().unwrap().is_some());
    assert_eq!(
        flock(&second, libc::LOCK_EX | libc::LOCK_NB)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EAGAIN),
    );
    assert_eq!(
        flock(&second, libc::LOCK_EX).unwrap_err().raw_os_error(),
        Some(libc::EOPNOTSUPP),
    );
    drop(first);
    assert_eq!(
        flock(&second, libc::LOCK_EX | libc::LOCK_NB)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EAGAIN),
    );
    drop(duplicate);
    observed.recv_timeout(Duration::from_secs(5)).unwrap();
    flock(&second, libc::LOCK_EX | libc::LOCK_NB).unwrap();
    flock(&second, libc::LOCK_UN).unwrap();
    assert!(locks.held.lock().unwrap().is_none());
    drop(second);
    mount.umount_and_join().unwrap();
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires /dev/fuse and permission to mount"]
fn linux_kernel_write_follows_current_append_flag() {
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::os::fd::AsRawFd;

    #[derive(Default)]
    struct Writes(Mutex<Vec<(u64, bool)>>);

    impl Client for Writes {
        fn call(&self, request: &Request) -> Result<Response, Fault> {
            let file = attr(FILE.0, Kind::File);
            match request {
                Request::Attr { ino: ROOT, .. } => Ok(Response::Attr(attr(ROOT, Kind::Directory))),
                Request::Lookup { parent: ROOT, name } if name == "item" => {
                    Ok(Response::Attr(file))
                }
                Request::Attr { ino, .. } if *ino == FILE.0 => Ok(Response::Attr(file)),
                Request::Open { ino, .. } if *ino == FILE.0 => Ok(Response::Opened {
                    attr: file,
                    handle: ID.0,
                }),
                Request::Write {
                    handle,
                    data,
                    append,
                    ..
                } => {
                    self.0.lock().unwrap().push((*handle, *append));
                    Ok(Response::Written(data.len() as u32))
                }
                Request::Close { .. } | Request::Forget { .. } => Ok(Response::Done),
                unexpected => panic!("unexpected request: {unexpected:?}"),
            }
        }
    }

    let writes = Arc::new(Writes::default());
    let mountpoint = tempfile::tempdir().unwrap();
    let fs = Coordinated {
        client: writes.clone(),
        attributes: native::Native.attributes(),
        queue: Arc::default(),
    };
    let mount =
        fuser::spawn_mount(fs, mountpoint.path(), &config(CoordinatedWorkers::One)).unwrap();
    let path = mountpoint.path().join("item");
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    let fd = file.as_raw_fd();
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(flags >= 0);
    assert_eq!(flags & libc::O_APPEND, 0);

    file.write_all(b"first").unwrap();
    assert_eq!(
        unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_APPEND) },
        0
    );
    file.write_all(b"second").unwrap();
    assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFL, flags) }, 0);
    file.write_all(b"third").unwrap();

    assert_eq!(
        *writes.0.lock().unwrap(),
        [(ID.0, false), (ID.0, true), (ID.0, false)]
    );
    drop(file);
    mount.umount_and_join().unwrap();
}
