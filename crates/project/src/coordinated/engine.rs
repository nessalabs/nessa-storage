use std::io::{self, ErrorKind};
use std::sync::{Arc, Mutex, MutexGuard};

use nessa_storage_core::identity::{IdentityError, Registry};

use crate::{Entry, Workspace};

use super::directory::Directory;
use super::files::Detached;
use super::{Access, Attr, Client, Fault, Kind, Request, Response};

pub struct Coordinator {
    workspace: Workspace,
    state: Mutex<State>,
}

pub struct Session {
    coordinator: Arc<Coordinator>,
    id: u64,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) registry: Registry<Handle, Detached>,
    generation: u64,
    fenced: bool,
}

pub(super) enum Handle {
    File(Access),
    Directory(Directory),
}

impl Coordinator {
    pub fn new(workspace: Workspace) -> Self {
        Self {
            workspace,
            state: Mutex::default(),
        }
    }

    pub fn connect(self: &Arc<Self>) -> Result<Session, Fault> {
        let mut state = self.state();
        state.ready(&self.workspace)?;
        Ok(Session {
            coordinator: self.clone(),
            id: state.registry.connect()?,
        })
    }

    pub fn publish(&self) -> Result<(), Fault> {
        self.state().publish(&self.workspace)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|poison| {
            let mut state = poison.into_inner();
            state.fenced = true;
            state
        })
    }
}

impl Client for Session {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let mut state = self.coordinator.state();
        let workspace = &self.coordinator.workspace;
        state.ready(workspace)?;
        state.registry.check_session(self.id)?;
        let result = state.call(workspace, self.id, request);
        state.ready(workspace)?;
        result
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.coordinator.state().registry.disconnect(self.id);
    }
}

impl State {
    fn ready(&self, workspace: &Workspace) -> Result<(), Fault> {
        if self.fenced || workspace.journal_failed() {
            return Err(Fault::Disconnected);
        }
        Ok(())
    }

    pub(super) fn publish(&mut self, workspace: &Workspace) -> Result<(), Fault> {
        self.ready(workspace)?;
        if workspace.dirty() {
            let result = workspace.sync_exclusive();
            self.ready(workspace)?;
            if !result? {
                self.fenced = true;
                return Err(Fault::Disconnected);
            }
        }
        Ok(())
    }

    fn call(
        &mut self,
        workspace: &Workspace,
        session: u64,
        request: &Request,
    ) -> Result<Response, Fault> {
        match *request {
            Request::Lookup { parent, ref name } => self.lookup(workspace, session, parent, name),
            Request::Forget { ino, count } => {
                self.registry.forget(session, ino, count)?;
                Ok(Response::Done)
            }
            Request::Attr { ino, handle } => {
                if let Some(handle) = handle {
                    self.registry.handle(session, ino, handle)?;
                }
                let entry = self.entry(workspace, ino)?;
                self.attr(ino, &entry).map(Response::Attr)
            }
            Request::Create {
                parent,
                ref name,
                executable,
                exclusive,
                access,
            } => self.create(
                workspace,
                session,
                (parent, name),
                executable,
                exclusive,
                access,
            ),
            Request::Mkdir { parent, ref name } => self.mkdir(workspace, session, parent, name),
            Request::Open { ino, access } => self.open(workspace, session, ino, access),
            Request::Read {
                ino,
                handle,
                offset,
                size,
            } => self.read(workspace, session, ino, handle, offset, size),
            Request::Write {
                ino,
                handle,
                offset,
                ref data,
                append,
                sync,
            } => self.write(
                workspace,
                (session, ino, handle),
                offset,
                data,
                append,
                sync,
            ),
            Request::SetAttr {
                ino,
                handle,
                size,
                executable,
            } => self.set_attr(workspace, session, ino, handle, size, executable),
            Request::Remove {
                parent,
                ref name,
                directory,
            } => self.remove(workspace, parent, name, directory),
            Request::Rename {
                parent,
                ref name,
                new_parent,
                ref new_name,
                exclusive,
            } => self.rename(workspace, (parent, name), (new_parent, new_name), exclusive),
            Request::Lock { ino, handle, lock } => {
                self.registry.lock(session, ino, handle, lock)?;
                Ok(Response::Done)
            }
            Request::Sync { ino, handle } => {
                self.registry.handle(session, ino, handle)?;
                self.publish(workspace)?;
                Ok(Response::Done)
            }
            Request::Close { ino, handle } => {
                self.registry.close(session, ino, handle)?;
                Ok(Response::Done)
            }
            Request::OpenDir { ino } => self.open_directory(workspace, session, ino),
            Request::ReadDir {
                ino,
                handle,
                offset,
            } => self.read_directory(session, ino, handle, offset),
            Request::Stat => {
                let view = workspace.view();
                Ok(Response::Stat {
                    entries: view.len() as u64,
                    capacity: view.capacity() as u64,
                })
            }
        }
    }

    pub(super) fn entry(&self, workspace: &Workspace, ino: u64) -> Result<Entry, Fault> {
        match self.registry.path(ino)? {
            Some(path) => workspace.view().get(path)?.ok_or(Fault::Stale),
            None => self
                .registry
                .detached(ino)
                .map(|file| file.entry.clone())
                .ok_or(Fault::Stale),
        }
    }

    pub(super) fn attr(&self, ino: u64, entry: &Entry) -> Result<Attr, Fault> {
        let (size, executable) = match entry {
            Entry::Directory => (0, true),
            Entry::File { blob, executable } => (blob.size(), *executable),
        };
        Ok(Attr {
            ino,
            kind: kind(entry),
            size,
            executable,
            linked: self.registry.path(ino)?.is_some(),
            generation: self.registry.generation(ino)?,
        })
    }

    pub(super) fn next_generation(&self) -> Result<u64, Fault> {
        self.generation.checked_add(1).ok_or(Fault::Full)
    }

    pub(super) fn changed(&mut self, generation: u64, inodes: impl IntoIterator<Item = u64>) {
        self.generation = generation;
        for ino in inodes {
            self.registry.set_generation(ino, generation);
        }
    }
}

pub(super) fn kind(entry: &Entry) -> Kind {
    match entry {
        Entry::Directory => Kind::Directory,
        Entry::File { .. } => Kind::File,
    }
}

impl From<IdentityError> for Fault {
    fn from(error: IdentityError) -> Self {
        match error {
            IdentityError::Disconnected => Self::Disconnected,
            IdentityError::Stale => Self::Stale,
            IdentityError::BadHandle => Self::BadHandle,
            IdentityError::Full => Self::Full,
            IdentityError::Busy => Self::Busy,
            IdentityError::Invalid => Self::Invalid,
        }
    }
}

impl From<io::Error> for Fault {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            ErrorKind::NotFound => Self::Missing,
            ErrorKind::AlreadyExists => Self::Exists,
            ErrorKind::NotADirectory => Self::NotDirectory,
            ErrorKind::IsADirectory => Self::IsDirectory,
            ErrorKind::DirectoryNotEmpty => Self::NotEmpty,
            ErrorKind::InvalidInput => Self::Invalid,
            ErrorKind::FileTooLarge => Self::TooLarge,
            ErrorKind::StorageFull => Self::Full,
            ErrorKind::WouldBlock => Self::Busy,
            ErrorKind::PermissionDenied => Self::Denied,
            ErrorKind::Unsupported => Self::Unsupported,
            _ => Self::Io,
        }
    }
}
