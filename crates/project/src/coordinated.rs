pub mod cache;
pub mod direct;
mod directory;
mod engine;
mod files;
mod metadata;
mod names;

use std::time::Duration;

use nessa_storage_core::identity::INODE_HINT_BIT;
use nessa_storage_core::project::MAX_FILE_BYTES;
use nessa_storage_core::validate_filename;

use direct::{DirectRequest, Output};

pub use nessa_storage_core::identity::{Lock, ROOT};

pub use engine::{Coordinator, Session};

pub const MAX_IO: usize = 1_048_576;
pub const WINDOW: usize = 256;
pub const MAX_HANDLE_BATCH: usize = 4;
pub const CLIENT_WINDOW: Duration = Duration::from_millis(80);
pub const SERVER_WINDOW: Duration = BrowseWindow::Short.server_window();
pub const MAX_SERVER_WINDOW: Duration = BrowseWindow::Long.server_window();

#[derive(Debug, Clone, Copy, Default, Eq, PartialEq)]
pub enum BrowseWindow {
    #[default]
    Short,
    Long,
}

impl BrowseWindow {
    pub const fn client_window(self) -> Duration {
        match self {
            Self::Short => CLIENT_WINDOW,
            Self::Long => Duration::from_millis(800),
        }
    }

    pub const fn server_window(self) -> Duration {
        self.client_window()
            .checked_mul(2)
            .expect("bounded browse window")
    }
}

pub trait LeaseClock: Send + Sync {
    fn now(&self) -> Result<Duration, Fault>;
    fn wait(&self, delay: Duration) -> Result<(), Fault>;

    fn wait_for_return(&self, delay: Duration) -> Result<(), Fault> {
        self.wait(delay)
    }
}

pub trait Client: Send + Sync {
    fn call(&self, request: &Request) -> Result<Response, Fault>;

    fn call_handles(
        &self,
        operations: &[HandleOperation],
    ) -> Result<Vec<Result<Response, Fault>>, Fault> {
        if !valid_handle_batch(operations.len()) {
            return Err(Fault::Invalid);
        }
        let request = Request::HandleBatch(operations.to_vec());
        let response = self.call(&request)?;
        if !request.accepts(&response) {
            return Err(Fault::Disconnected);
        }
        match response {
            Response::Handles(replies) => Ok(replies),
            _ => Err(Fault::Disconnected),
        }
    }

    fn direct(&self, _request: &DirectRequest, _output: &mut dyn Output) -> Result<(), Fault> {
        Err(Fault::Unsupported)
    }

    fn recall_pending(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Kind {
    File,
    Directory,
}

impl Kind {
    pub fn valid_metadata(self, size: u64, executable: bool) -> bool {
        match self {
            Self::File => size <= MAX_FILE_BYTES as u64,
            Self::Directory => size == 0 && executable,
        }
    }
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

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum HandleOperation {
    Open { ino: u64 },
    Close { ino: u64, handle: u64 },
}

impl HandleOperation {
    pub fn request(self) -> Request {
        match self {
            Self::Open { ino } => Request::Open {
                ino,
                access: Access {
                    read: true,
                    write: false,
                    truncate: false,
                },
            },
            Self::Close { ino, handle } => Request::Close { ino, handle },
        }
    }
}

pub fn valid_handle_batch(len: usize) -> bool {
    (2..=MAX_HANDLE_BATCH).contains(&len)
}

fn accepts_handles(operations: &[HandleOperation], replies: &[Result<Response, Fault>]) -> bool {
    if !valid_handle_batch(operations.len()) || operations.len() != replies.len() {
        return false;
    }
    let mut last_open = None;
    let mut allocated = 0;
    for (index, (operation, reply)) in operations.iter().zip(replies).enumerate() {
        let Ok(reply) = reply else {
            if *reply == Err(Fault::Disconnected) {
                return false;
            }
            continue;
        };
        if !operation.request().accepts(reply) {
            return false;
        }
        let earlier = &replies[..index];
        match (operation, reply) {
            (_, Response::Opened { attr, handle }) => {
                if *handle <= allocated
                    || earlier.iter().any(|before| {
                        matches!(before, Ok(Response::Opened { attr: previous, .. })
                        if previous.ino == attr.ino && previous != attr)
                    })
                {
                    return false;
                }
                allocated = *handle;
                last_open = Some(*handle);
            }
            (HandleOperation::Close { ino, handle }, Response::Done) => {
                if last_open.is_some_and(|latest| *handle > latest)
                    || operations[..index]
                        .iter()
                        .zip(earlier)
                        .any(|(before, result)| match (before, result) {
                            (
                                _,
                                Ok(Response::Opened {
                                    attr,
                                    handle: opened,
                                }),
                            ) => opened == handle && attr.ino != *ino,
                            (HandleOperation::Close { handle: closed, .. }, Ok(Response::Done)) => {
                                closed == handle
                            }
                            _ => false,
                        })
                {
                    return false;
                }
                allocated = allocated.max(*handle);
            }
            _ => return false,
        }
    }
    true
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
    Browse(BrowseWindow, Box<Request>),
    HandleBatch(Vec<HandleOperation>),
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
    Handles(Vec<Result<Response, Fault>>),
    MissingChild,
    Browsed {
        window: BrowseWindow,
        epoch: u64,
        delegated: bool,
        reply: Box<Response>,
    },
}

impl Response {
    pub fn delegated(&self) -> bool {
        self.protection().is_some()
    }

    pub fn protection(&self) -> Option<Duration> {
        match self {
            Self::Data {
                delegated: true, ..
            } => Some(SERVER_WINDOW),
            Self::Browsed {
                window,
                delegated: true,
                ..
            } => Some(window.server_window()),
            _ => None,
        }
    }

    fn within_epoch(&self, epoch: u64) -> bool {
        match self {
            Self::Handles(replies) => replies.iter().all(|reply| {
                reply
                    .as_ref()
                    .ok()
                    .and_then(Self::attributes)
                    .is_none_or(|attr| attr.generation <= epoch)
            }),
            _ => self
                .attributes()
                .is_none_or(|attr| attr.generation <= epoch),
        }
    }

    fn attributes(&self) -> Option<&Attr> {
        match self {
            Self::Attr(attr) | Self::Opened { attr, .. } | Self::Directory { attr, .. } => {
                Some(attr)
            }
            _ => None,
        }
    }
}

impl Request {
    pub fn browsable(&self) -> bool {
        if let Self::HandleBatch(operations) = self {
            return valid_handle_batch(operations.len());
        }
        matches!(
            self,
            Self::Lookup { .. }
                | Self::Attr { handle: None, .. }
                | Self::OpenDir { .. }
                | Self::ReadDir { .. }
                | Self::Close { .. }
                | Self::Open {
                    access: Access {
                        read: true,
                        write: false,
                        truncate: false,
                    },
                    ..
                }
        )
    }

    pub fn accepts(&self, response: &Response) -> bool {
        use Request::*;
        if response.attributes().is_some_and(|attr| !valid_attr(attr)) {
            return false;
        }
        match (self, response) {
            (
                Browse(expected, request),
                Response::Browsed {
                    window,
                    epoch,
                    delegated,
                    reply,
                },
            ) => {
                window == expected
                    && request.browsable()
                    && if matches!(reply.as_ref(), Response::MissingChild) {
                        *delegated
                            && matches!(request.as_ref(), Lookup { parent, name }
                                if real_ino(*parent) && validate_filename(name).is_ok())
                    } else {
                        reply.within_epoch(*epoch) && request.accepts(reply)
                    }
            }
            (_, Response::Opened { handle: 0, .. } | Response::Directory { handle: 0, .. }) => {
                false
            }
            (
                Forget { .. }
                | Remove { .. }
                | Rename { .. }
                | Lock { .. }
                | Sync { .. }
                | YieldRead,
                Response::Done,
            ) => true,
            (Close { ino, handle }, Response::Done) => real_ino(*ino) && *handle != 0,
            (HandleBatch(operations), Response::Handles(replies)) => {
                accepts_handles(operations, replies)
            }
            (Lookup { parent, name }, Response::Attr(attr)) => {
                real_ino(*parent)
                    && attr.linked
                    && match name.as_str() {
                        "." => attr.ino == *parent && attr.kind == Kind::Directory,
                        ".." => {
                            attr.kind == Kind::Directory
                                && ((*parent == ROOT) == (attr.ino == *parent))
                        }
                        _ => {
                            attr.ino != ROOT
                                && attr.ino != *parent
                                && validate_filename(name).is_ok()
                        }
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
                *ino == attr.ino && attr.linked && attr.kind == Kind::File
            }
            (OpenDir { ino }, Response::Directory { attr, rows, .. }) => {
                *ino == attr.ino
                    && attr.kind == Kind::Directory
                    && attr.linked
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
            (
                ReadDir {
                    ino,
                    handle,
                    offset,
                },
                Response::Rows(rows),
            ) => *handle != 0 && valid_rows(*ino, *offset, rows),
            (Stat, Response::Stat { entries, capacity }) => entries <= capacity,
            _ => false,
        }
    }
}

fn real_ino(ino: u64) -> bool {
    (ROOT..INODE_HINT_BIT).contains(&ino)
}

fn valid_attr(attr: &Attr) -> bool {
    real_ino(attr.ino)
        && (attr.ino != ROOT || (attr.linked && attr.kind == Kind::Directory))
        && attr.kind.valid_metadata(attr.size, attr.executable)
}

fn valid_rows(ino: u64, offset: u64, rows: &[Row]) -> bool {
    if !real_ino(ino)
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
                && real_ino(row.ino)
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

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: Attr = Attr {
        ino: ROOT + 1,
        kind: Kind::File,
        size: 6,
        executable: false,
        linked: true,
        generation: 3,
    };
    const DIRECTORY: Attr = Attr {
        ino: ROOT,
        kind: Kind::Directory,
        size: 0,
        executable: true,
        linked: true,
        generation: 4,
    };

    fn browsed(epoch: u64, delegated: bool, reply: Response) -> Response {
        Response::Browsed {
            window: BrowseWindow::Short,
            epoch,
            delegated,
            reply: Box::new(reply),
        }
    }

    fn open(access: Access) -> Request {
        Request::Open {
            ino: FILE.ino,
            access,
        }
    }

    #[test]
    fn accepts_one_browsable_operation_and_reply() {
        let attr = Request::Attr {
            ino: FILE.ino,
            handle: None,
        };
        for (request, reply) in [
            (
                Request::Lookup {
                    parent: ROOT,
                    name: "file".into(),
                },
                Response::Attr(FILE),
            ),
            (
                attr,
                Response::Attr(Attr {
                    linked: false,
                    ..FILE
                }),
            ),
            (
                open(Access {
                    read: true,
                    write: false,
                    truncate: false,
                }),
                Response::Opened {
                    attr: FILE,
                    handle: 1,
                },
            ),
            (
                Request::OpenDir { ino: ROOT },
                Response::Directory {
                    attr: DIRECTORY,
                    handle: 2,
                    rows: None,
                },
            ),
            (
                Request::ReadDir {
                    ino: ROOT,
                    handle: 2,
                    offset: 2,
                },
                Response::Rows(Vec::new()),
            ),
            (
                Request::Close {
                    ino: FILE.ino,
                    handle: 1,
                },
                Response::Done,
            ),
        ] {
            assert!(request.browsable(), "{request:?}");
            for delegated in [false, true] {
                let wrapped = browsed(4, delegated, reply.clone());
                assert_eq!(wrapped.delegated(), delegated);
                assert!(!request.accepts(&wrapped));
                assert!(
                    Request::Browse(BrowseWindow::Short, Box::new(request.clone()))
                        .accepts(&wrapped)
                );
            }
        }
    }

    #[test]
    fn rejects_ineligible_operations_and_nested_envelopes() {
        for read in [false, true] {
            for write in [false, true] {
                for truncate in [false, true] {
                    let request = open(Access {
                        read,
                        write,
                        truncate,
                    });
                    assert_eq!(request.browsable(), read && !write && !truncate);
                }
            }
        }
        let close = Request::Close {
            ino: ROOT,
            handle: 2,
        };
        let browse = Request::Browse(BrowseWindow::Short, Box::new(close));
        let reply = browsed(0, false, Response::Done);
        assert!(!browse.accepts(&Response::Done));
        assert!(!browse.accepts(&browsed(0, true, reply.clone())));
        for request in [
            Request::Stat,
            Request::YieldRead,
            Request::Attr {
                ino: FILE.ino,
                handle: Some(1),
            },
            browse,
        ] {
            assert!(!request.browsable(), "{request:?}");
            assert!(!Request::Browse(BrowseWindow::Short, Box::new(request)).accepts(&reply));
        }
    }

    #[test]
    fn rejects_unsupported_attributes_and_epochs() {
        for (attr, epoch) in [
            (FILE, FILE.generation - 1),
            (Attr { ino: 0, ..FILE }, 4),
            (
                Attr {
                    ino: INODE_HINT_BIT,
                    ..FILE
                },
                4,
            ),
            (
                Attr {
                    ino: u64::MAX,
                    ..FILE
                },
                4,
            ),
            (Attr { ino: ROOT, ..FILE }, 4),
            (
                Attr {
                    size: MAX_FILE_BYTES as u64 + 1,
                    ..FILE
                },
                4,
            ),
            (
                Attr {
                    size: 1,
                    ..DIRECTORY
                },
                4,
            ),
            (
                Attr {
                    executable: false,
                    ..DIRECTORY
                },
                4,
            ),
            (
                Attr {
                    linked: false,
                    ..DIRECTORY
                },
                4,
            ),
        ] {
            let request = Request::Browse(
                BrowseWindow::Short,
                Box::new(Request::Attr {
                    ino: attr.ino,
                    handle: None,
                }),
            );
            assert!(
                !request.accepts(&browsed(epoch, true, Response::Attr(attr))),
                "{attr:?}"
            );
        }
        assert!(
            Response::Data {
                generation: 0,
                file_size: 0,
                bytes: None,
                delegated: true,
            }
            .delegated()
        );
        assert!(!Response::Done.delegated());
    }
}
