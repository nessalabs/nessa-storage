pub mod cache;
mod directory;
mod engine;
mod files;
mod metadata;
mod names;

use std::time::Duration;

use nessa_storage_core::identity::INODE_HINT_BIT;
use nessa_storage_core::project::MAX_FILE_BYTES;
use nessa_storage_core::validate_filename;

pub use nessa_storage_core::identity::{Lock, ROOT};

pub use engine::{Coordinator, Session};

pub const MAX_IO: usize = 1_048_576;
pub const WINDOW: usize = 256;
pub const CLIENT_WINDOW: Duration = Duration::from_millis(80);
pub const SERVER_WINDOW: Duration = Duration::from_millis(160);

pub trait LeaseClock: Send + Sync {
    fn now(&self) -> Result<Duration, Fault>;
    fn wait(&self, delay: Duration) -> Result<(), Fault>;

    fn wait_for_return(&self, delay: Duration) -> Result<(), Fault> {
        self.wait(delay)
    }
}

pub trait Client: Send + Sync {
    fn call(&self, request: &Request) -> Result<Response, Fault>;

    fn recall_pending(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Kind {
    File,
    Directory,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Attr {
    pub ino: u64,
    pub kind: Kind,
    pub size: u64,
    pub executable: bool,
    pub linked: bool,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Access {
    pub read: bool,
    pub write: bool,
    pub truncate: bool,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Fault {
    Missing,
    Exists,
    NotDirectory,
    IsDirectory,
    NotEmpty,
    Invalid,
    BadHandle,
    Stale,
    TooLarge,
    Full,
    Busy,
    Denied,
    Unsupported,
    Io,
    Disconnected,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum Request {
    Lookup {
        parent: u64,
        name: String,
    },
    Forget {
        ino: u64,
        count: u64,
    },
    Attr {
        ino: u64,
        handle: Option<u64>,
    },
    Create {
        parent: u64,
        name: String,
        executable: bool,
        exclusive: bool,
        access: Access,
    },
    Mkdir {
        parent: u64,
        name: String,
    },
    Open {
        ino: u64,
        access: Access,
    },
    Read {
        ino: u64,
        handle: u64,
        offset: u64,
        size: u32,
        known: Option<u64>,
        delegate: bool,
    },
    Write {
        ino: u64,
        handle: u64,
        offset: u64,
        data: Vec<u8>,
        append: bool,
        sync: bool,
    },
    SetAttr {
        ino: u64,
        handle: Option<u64>,
        size: Option<u64>,
        executable: Option<bool>,
    },
    Remove {
        parent: u64,
        name: String,
        directory: bool,
    },
    Rename {
        parent: u64,
        name: String,
        new_parent: u64,
        new_name: String,
        exclusive: bool,
    },
    Lock {
        ino: u64,
        handle: u64,
        lock: Lock,
    },
    Sync {
        ino: u64,
        handle: u64,
    },
    Close {
        ino: u64,
        handle: u64,
    },
    OpenDir {
        ino: u64,
    },
    ReadDir {
        ino: u64,
        handle: u64,
        offset: u64,
    },
    Stat,
    YieldRead,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Row {
    pub ino: u64,
    pub name: String,
    pub kind: Kind,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum Response {
    Done,
    Attr(Attr),
    Opened {
        attr: Attr,
        handle: u64,
    },
    Directory {
        attr: Attr,
        handle: u64,
        rows: Option<Vec<Row>>,
    },
    Data {
        generation: u64,
        file_size: u64,
        bytes: Option<Vec<u8>>,
        delegated: bool,
    },
    Written(u32),
    Rows(Vec<Row>),
    Stat {
        entries: u64,
        capacity: u64,
    },
}

impl Request {
    pub fn accepts(&self, response: &Response) -> bool {
        use Request::*;
        match (self, response) {
            (
                _,
                Response::Attr(self::Attr { ino: 0, .. })
                | Response::Opened {
                    attr: self::Attr { ino: 0, .. },
                    ..
                }
                | Response::Opened { handle: 0, .. },
            ) => false,
            (
                Forget { .. }
                | Remove { .. }
                | Rename { .. }
                | Lock { .. }
                | Sync { .. }
                | Close { .. }
                | YieldRead,
                Response::Done,
            ) => true,
            (Lookup { parent, name }, Response::Attr(attr)) => {
                attr.linked
                    && match name.as_str() {
                        "." => attr.ino == *parent && attr.kind == Kind::Directory,
                        ".." => attr.kind == Kind::Directory,
                        _ => true,
                    }
            }
            (Mkdir { .. }, Response::Attr(attr)) => attr.linked && attr.kind == Kind::Directory,
            (Attr { ino, .. }, Response::Attr(attr)) => *ino == attr.ino,
            (
                SetAttr {
                    ino,
                    size,
                    executable,
                    ..
                },
                Response::Attr(attr),
            ) => {
                *ino == attr.ino
                    && size.is_none_or(|size| attr.kind == Kind::File && attr.size == size)
                    && (attr.kind == Kind::Directory
                        || executable.is_none_or(|mode| attr.executable == mode))
            }
            (Create { .. }, Response::Opened { attr, .. }) => {
                attr.linked && attr.kind == Kind::File
            }
            (Open { ino, .. }, Response::Opened { attr, .. }) => {
                *ino == attr.ino && attr.kind == Kind::File
            }
            (OpenDir { ino }, Response::Directory { attr, handle, rows }) => {
                (ROOT..INODE_HINT_BIT).contains(ino)
                    && *ino == attr.ino
                    && attr.kind == Kind::Directory
                    && attr.size == 0
                    && attr.executable
                    && attr.linked
                    && *handle != 0
                    && rows.as_deref().is_none_or(|rows| valid_rows(*ino, 0, rows))
            }
            (
                Read {
                    offset,
                    size,
                    known,
                    delegate,
                    ..
                },
                Response::Data {
                    generation,
                    file_size,
                    bytes,
                    delegated,
                },
            ) => {
                let matched = *known == Some(*generation);
                let expected = u64::from(*size).min(file_size.saturating_sub(*offset));
                *size as usize <= MAX_IO
                    && *file_size <= MAX_FILE_BYTES as u64
                    && (!*delegate || known.is_some())
                    && (!*delegated || (*delegate && matched))
                    && match bytes {
                        Some(bytes) => !matched && bytes.len() as u64 == expected,
                        None => matched,
                    }
            }
            (Write { data, .. }, Response::Written(written)) => *written as usize == data.len(),
            (ReadDir { ino, offset, .. }, Response::Rows(rows)) => valid_rows(*ino, *offset, rows),
            (Stat, Response::Stat { entries, capacity }) => entries <= capacity,
            _ => false,
        }
    }
}

fn valid_rows(ino: u64, offset: u64, rows: &[Row]) -> bool {
    if !(ROOT..INODE_HINT_BIT).contains(&ino)
        || rows.len() > WINDOW
        || offset.checked_add(rows.len() as u64).is_none()
        || (offset < 2 && rows.len() < (2 - offset) as usize)
    {
        return false;
    }
    let mut previous_child = None;
    rows.iter().zip(offset..).all(|(row, index)| match index {
        0 => row.name == "." && row.kind == Kind::Directory && row.ino == ino,
        1 => {
            row.name == ".."
                && row.kind == Kind::Directory
                && (ROOT..INODE_HINT_BIT).contains(&row.ino)
                && ((ino == ROOT) == (row.ino == ino))
        }
        _ => {
            let name = row.name.as_str();
            let ordered = previous_child.is_none_or(|previous| previous < name);
            previous_child = Some(name);
            ordered
                && (INODE_HINT_BIT..2 * INODE_HINT_BIT).contains(&row.ino)
                && validate_filename(name).is_ok()
        }
    })
}
