use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use nessa_storage_core::identity::{IdentityError, Registry};

use crate::{Blob, Entry, Workspace, local_blob};

use super::direct::{DirectRequest, Output, SearchCache, run_scan};
use super::directory::Directory;
use super::files::{Detached, SelectedRead};
use super::metadata::Metadata;
use super::{
    Access, Attr, BrowseWindow, Client, Fault, Kind, LeaseClock, MAX_SERVER_WINDOW, Request,
    Response, SERVER_WINDOW,
};

pub struct Coordinator {
    workspace: Workspace,
    publisher: Mutex<()>,
    search_cache: SearchCache,
    state: Mutex<State>,
}

pub struct Session {
    coordinator: Arc<Coordinator>,
    id: u64,
}

#[derive(Default)]
struct Draining<'a> {
    coordinator: Option<&'a Coordinator>,
}

struct Barrier {
    delay: Duration,
    recallable: bool,
}

struct FenceOnPanic<'a>(&'a Coordinator);

pub(super) enum Dispatch {
    Reply(Response),
    Written {
        count: u32,
        content: Option<(Blob, u64)>,
    },
    Read(SelectedRead),
}

pub(super) struct State {
    pub(super) registry: Registry<Handle, Detached>,
    pub(super) metadata: Metadata,
    leases: Leases,
    generation: u64,
    fenced: bool,
}

#[derive(Clone, Copy)]
enum GrantScope {
    File(u64),
    Directory(BrowseWindow),
}

impl GrantScope {
    fn protection(self) -> Duration {
        match self {
            Self::File(_) => SERVER_WINDOW,
            Self::Directory(window) => window.server_window(),
        }
    }
}

struct Grant {
    scope: GrantScope,
    until: Duration,
    recall: bool,
}

struct Leases {
    clock: Arc<dyn LeaseClock>,
    observed: Duration,
    active: BTreeMap<u64, Grant>,
    orphaned_file_until: Option<Duration>,
    orphaned_directory_until: Option<Duration>,
    draining: usize,
}

pub(super) enum Handle {
    File(Access),
    Directory(Directory),
}

impl Coordinator {
    pub fn new(workspace: Workspace, clock: Arc<dyn LeaseClock>) -> Result<Self, Fault> {
        let leases = Leases::new(clock)?;
        if !workspace.verify_recovered_attempt()? {
            return Err(Fault::Disconnected);
        }
        let search_cache = SearchCache::restore(workspace.search_index());
        Ok(Self {
            workspace,
            publisher: Mutex::new(()),
            search_cache,
            state: Mutex::new(State {
                registry: Registry::new(),
                metadata: Metadata::default(),
                leases,
                generation: 0,
                fenced: false,
            }),
        })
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
        self.publish_through(true)
    }

    pub fn publish_pending(&self) -> Result<(), Fault> {
        self.publish_through(false)?;
        self.search_cache
            .flush_pending(self.workspace.search_index());
        Ok(())
    }

    fn publish_through(&self, drain: bool) -> Result<(), Fault> {
        let _ticket = self.publication_ticket()?;
        self.publish_admitted(self.state(), drain)
    }

    fn publish_admitted<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        drain: bool,
    ) -> Result<(), Fault> {
        let workspace = &self.workspace;
        state.ready(workspace)?;
        let target = drain.then(|| workspace.publication_generation());
        loop {
            let attempt = workspace.prepare_exclusive();
            state.ready(workspace)?;
            let Some(attempt) = attempt? else {
                return Ok(());
            };
            let generation = attempt.generation();
            drop(state);

            let commit = workspace.upload_exclusive(attempt);
            state = self.state();
            state.ready(workspace)?;
            let Some(commit) = commit? else {
                state.fenced = true;
                return Err(Fault::Disconnected);
            };
            let installed = workspace.install_exclusive(commit);
            state.ready(workspace)?;
            installed?;
            if target.is_none_or(|target| generation >= target) {
                return Ok(());
            }
        }
    }

    fn publication_ticket(&self) -> Result<MutexGuard<'_, ()>, Fault> {
        self.publisher.lock().map_err(|_| Fault::Disconnected)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        let lock = self.state.lock();
        let failed = lock.is_err() || self.publisher.is_poisoned();
        let mut state = lock.unwrap_or_else(PoisonError::into_inner);
        if failed {
            state.fenced = true;
        }
        state
    }
}

impl Session {
    fn ready_state(&self) -> Result<MutexGuard<'_, State>, Fault> {
        let state = self.coordinator.state();
        state.ready(&self.coordinator.workspace)?;
        state.registry.check_session(self.id)?;
        Ok(state)
    }

    fn start_request(&self) -> Result<MutexGuard<'_, State>, Fault> {
        let mut state = self.ready_state()?;
        state.leases.active.remove(&self.id);
        Ok(state)
    }

    fn wait_for_barrier<'a, T>(
        &'a self,
        initial: MutexGuard<'a, State>,
        mut select: impl FnMut(&mut State) -> Result<(T, Option<Barrier>), Fault>,
        mut check: impl FnMut() -> Result<(), Fault>,
    ) -> Result<(MutexGuard<'a, State>, T), Fault> {
        let mut draining = Draining::default();
        let mut state = initial;
        loop {
            let (target, barrier) = select(&mut state)?;
            let Some(Barrier { delay, recallable }) = barrier else {
                draining.leave(&mut state);
                return Ok((state, target));
            };
            draining.enter(&self.coordinator, &mut state)?;
            let before_wait = state.leases.observed;
            let clock = Arc::clone(&state.leases.clock);
            drop(state);
            if recallable {
                clock.wait_for_return(delay)?;
            } else {
                clock.wait(delay)?;
            }
            check()?;
            state = self.ready_state()?;
            if state.leases.now()? <= before_wait {
                return Err(Fault::Io);
            }
        }
    }

    fn direct_put(
        &self,
        path: &str,
        data: &[u8],
        create_only: bool,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let coordinator = &self.coordinator;
        let workspace = &coordinator.workspace;
        drop(self.start_request()?);
        let blob = workspace.write_range(&local_blob(Vec::new()), 0, data)?;
        let ticket = coordinator.publication_ticket()?;
        output.check()?;
        let mut state = self.ready_state()?;
        if workspace.has_pending_attempt() {
            coordinator.publish_admitted(state, false)?;
            output.check()?;
            state = self.ready_state()?;
        }
        let (mut state, target) = self.wait_for_barrier(
            state,
            |state| {
                let target = state.put_target(workspace, path, create_only)?;
                let barrier = state.mutation_barrier(true, target.ino)?;
                Ok((target, barrier))
            },
            || output.check(),
        )?;
        let content = blob.clone();
        let edited = state.put(workspace, path, blob, target);
        state.ready(workspace)?;
        edited?;
        if coordinator.publish_admitted(state, true).is_err() {
            coordinator.state().disconnect(self.id);
            return Err(Fault::Disconnected);
        }
        drop(ticket);
        coordinator.search_cache.ingest(&content, 0, data);
        output.check()?;
        drop(self.ready_state()?);
        Ok(())
    }
}

impl Client for Session {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let workspace = &self.coordinator.workspace;
        let mut state = self.start_request()?;
        let synchronous_write =
            matches!(request, Request::Write { sync: true, data, .. } if !data.is_empty());
        let ticket = if matches!(
            request,
            Request::Sync { .. } | Request::Write { sync: true, .. }
        ) {
            drop(state);
            let ticket = self.coordinator.publication_ticket()?;
            state = self.ready_state()?;
            if synchronous_write && workspace.has_pending_attempt() {
                self.coordinator.publish_admitted(state, false)?;
                state = self.ready_state()?;
            }
            Some(ticket)
        } else {
            None
        };
        let (mut state, ()) = self.wait_for_barrier(
            state,
            |state| Ok(((), state.request_barrier(workspace, request)?)),
            || Ok(()),
        )?;
        let (operation, browse) = match request {
            Request::Browse(window, inner) if inner.browsable() => (inner.as_ref(), Some(*window)),
            Request::Browse(..) => return Err(Fault::Invalid),
            _ => (request, None),
        };
        let result = state.call(workspace, self.id, operation);
        state.ready(workspace)?;
        let (reply, content) = match result? {
            Dispatch::Reply(reply) => (reply, None),
            Dispatch::Written { count, content } => (Response::Written(count), content),
            Dispatch::Read(read) => {
                drop(state);
                let result = {
                    let _fence = FenceOnPanic(&self.coordinator);
                    read.fetch(workspace)
                };
                let mut state = self.coordinator.state();
                state.ready(workspace)?;
                state.registry.check_session(self.id)?;
                return result?.finish(&mut state);
            }
        };
        if reply == Response::MissingChild && browse.is_none() {
            return Err(Fault::Missing);
        }
        if ticket.is_some() {
            let published = self.coordinator.publish_admitted(state, true);
            if published.is_err() && synchronous_write {
                self.coordinator.state().disconnect(self.id);
                return Err(Fault::Disconnected);
            }
            published?;
        } else if let Some(window) = browse {
            let delegated = state
                .leases
                .grant(self.id, GrantScope::Directory(window))
                .unwrap_or(false);
            if !delegated && reply == Response::MissingChild {
                return Err(Fault::Missing);
            }
            return Ok(Response::Browsed {
                window,
                epoch: state.generation,
                delegated,
                reply: Box::new(reply),
            });
        } else {
            drop(state);
        }
        drop(ticket);
        if let (Some((blob, offset)), Request::Write { data, .. }) = (content, operation) {
            self.coordinator.search_cache.ingest(&blob, offset, data);
        }
        Ok(reply)
    }

    fn direct(&self, request: &DirectRequest, output: &mut dyn Output) -> Result<(), Fault> {
        request.validate()?;
        output.check()?;
        if let DirectRequest::Put {
            path,
            data,
            create_only,
        } = request
        {
            return self.direct_put(path, data, *create_only, output);
        }
        let workspace = &self.coordinator.workspace;
        let state = self.start_request()?;
        let view = workspace.view();
        drop(state);
        run_scan(
            &view,
            workspace,
            &self.coordinator.search_cache,
            request,
            output,
        )?;
        let mut progress = || {
            output.check()?;
            drop(self.ready_state()?);
            Ok(())
        };
        if let DirectRequest::Search { .. } = request {
            progress()?;
            self.coordinator
                .search_cache
                .flush(workspace.search_index(), &mut progress)?;
        }
        progress()
    }

    fn recall_pending(&self) -> bool {
        self.coordinator.state.try_lock().is_ok_and(|state| {
            !state.fenced
                && !self.coordinator.publisher.is_poisoned()
                && state
                    .leases
                    .active
                    .get(&self.id)
                    .is_some_and(|grant| grant.recall && grant.until > state.leases.observed)
        })
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.coordinator.state().disconnect(self.id);
    }
}

impl Drop for FenceOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.state().fenced = true;
        }
    }
}

impl<'a> Draining<'a> {
    fn enter(&mut self, coordinator: &'a Coordinator, state: &mut State) -> Result<(), Fault> {
        if self.coordinator.is_none() {
            state.leases.draining = state.leases.draining.checked_add(1).ok_or(Fault::Full)?;
            self.coordinator = Some(coordinator);
        }
        Ok(())
    }

    fn leave(&mut self, state: &mut State) {
        if self.coordinator.take().is_some() {
            state.leases.draining -= 1;
        }
    }
}

impl Drop for Draining<'_> {
    fn drop(&mut self) {
        if let Some(coordinator) = self.coordinator {
            self.leave(&mut coordinator.state());
        }
    }
}

impl Leases {
    fn new(clock: Arc<dyn LeaseClock>) -> Result<Self, Fault> {
        let mut leases = Self {
            clock,
            observed: Duration::ZERO,
            active: BTreeMap::new(),
            orphaned_file_until: None,
            orphaned_directory_until: None,
            draining: 0,
        };
        let deadline = leases.deadline(MAX_SERVER_WINDOW)?;
        leases.wait_until(deadline)?;
        Ok(leases)
    }

    fn now(&mut self) -> Result<Duration, Fault> {
        let now = self.clock.now()?;
        if now < self.observed {
            return Err(Fault::Io);
        }
        self.observed = now;
        Ok(now)
    }

    fn deadline(&mut self, protection: Duration) -> Result<Duration, Fault> {
        self.now()?.checked_add(protection).ok_or(Fault::Io)
    }

    fn grant(&mut self, session: u64, scope: GrantScope) -> Result<bool, Fault> {
        if self.draining > 0 {
            return Ok(false);
        }
        let until = self.deadline(scope.protection())?;
        self.active.insert(
            session,
            Grant {
                scope,
                until,
                recall: false,
            },
        );
        Ok(true)
    }

    fn delay(&mut self, until: Duration) -> Result<Option<Duration>, Fault> {
        let now = self.now()?;
        self.active.retain(|_, grant| grant.until > now);
        self.orphaned_file_until = self.orphaned_file_until.filter(|until| *until > now);
        self.orphaned_directory_until = self.orphaned_directory_until.filter(|until| *until > now);
        Ok(until.checked_sub(now).filter(|delay| !delay.is_zero()))
    }

    fn wait_until(&mut self, deadline: Duration) -> Result<(), Fault> {
        let mut now = self.now()?;
        while now < deadline {
            self.clock.wait(deadline - now)?;
            let next = self.now()?;
            if next == now {
                return Err(Fault::Io);
            }
            now = next;
        }
        Ok(())
    }
}

impl State {
    pub(super) fn disconnect(&mut self, session: u64) {
        if let Some(grant) = self.leases.active.remove(&session)
            && grant.until > self.leases.observed
        {
            let orphaned = match grant.scope {
                GrantScope::File(_) => &mut self.leases.orphaned_file_until,
                GrantScope::Directory(_) => &mut self.leases.orphaned_directory_until,
            };
            *orphaned = (*orphaned).max(Some(grant.until));
        }
        self.registry.disconnect(session);
    }

    pub(super) fn grant(&mut self, session: u64, ino: u64) -> Result<bool, Fault> {
        self.leases.grant(session, GrantScope::File(ino))
    }

    fn request_barrier(
        &mut self,
        workspace: &Workspace,
        request: &Request,
    ) -> Result<Option<Barrier>, Fault> {
        if self.leases.active.is_empty()
            && self.leases.orphaned_file_until.is_none()
            && self.leases.orphaned_directory_until.is_none()
        {
            return Ok(None);
        }
        if let Some(until) = self.leases.orphaned_directory_until {
            let operation = match request {
                Request::Browse(_, inner) => inner.as_ref(),
                _ => request,
            };
            if matches!(operation, Request::Lookup { .. } | Request::OpenDir { .. }) {
                return Ok(self.leases.delay(until)?.map(|delay| Barrier {
                    delay,
                    recallable: false,
                }));
            }
        }
        let (content, ino) = match request {
            Request::Write { ino, data, .. } if !data.is_empty() => (true, Some(*ino)),
            Request::SetAttr {
                ino, size: Some(_), ..
            } => (true, Some(*ino)),
            Request::Open { ino, access } if access.truncate && access.write => (true, Some(*ino)),
            Request::Create {
                parent,
                name,
                access,
                exclusive: false,
                ..
            } if access.truncate && access.write => {
                let path = self.create_path(&workspace.view(), *parent, name)?;
                (true, self.registry.ino(&path))
            }
            Request::SetAttr {
                executable: Some(_),
                ..
            }
            | Request::Create { .. }
            | Request::Mkdir { .. }
            | Request::Remove { .. }
            | Request::Rename { .. } => (false, None),
            Request::Browse(..)
            | Request::HandleBatch(..)
            | Request::Lookup { .. }
            | Request::Forget { .. }
            | Request::Attr { .. }
            | Request::Open { .. }
            | Request::Read { .. }
            | Request::Write { .. }
            | Request::SetAttr { .. }
            | Request::Lock { .. }
            | Request::Sync { .. }
            | Request::Close { .. }
            | Request::OpenDir { .. }
            | Request::ReadDir { .. }
            | Request::YieldRead
            | Request::Stat => return Ok(None),
        };
        self.mutation_barrier(content, ino)
    }

    fn mutation_barrier(
        &mut self,
        content: bool,
        ino: Option<u64>,
    ) -> Result<Option<Barrier>, Fault> {
        let conflicts = |grant: &Grant| match grant.scope {
            GrantScope::File(target) => Some(target) == ino,
            GrantScope::Directory(_) => true,
        };
        let until = self
            .leases
            .active
            .values()
            .filter(|grant| conflicts(grant))
            .map(|grant| grant.until)
            .chain(self.leases.orphaned_file_until.filter(|_| content))
            .chain(self.leases.orphaned_directory_until)
            .max();
        let Some(until) = until else {
            return Ok(None);
        };
        let Some(delay) = self.leases.delay(until)? else {
            return Ok(None);
        };
        let mut recallable = false;
        for grant in self
            .leases
            .active
            .values_mut()
            .filter(|grant| conflicts(grant))
        {
            grant.recall = true;
            recallable = true;
        }
        Ok(Some(Barrier { delay, recallable }))
    }

    fn ready(&self, workspace: &Workspace) -> Result<(), Fault> {
        if self.fenced || workspace.journal_failed() {
            return Err(Fault::Disconnected);
        }
        Ok(())
    }

    fn call(
        &mut self,
        workspace: &Workspace,
        session: u64,
        request: &Request,
    ) -> Result<Dispatch, Fault> {
        let reply = match *request {
            Request::Browse(..) => Err(Fault::Invalid),
            Request::HandleBatch(ref operations) => {
                if !super::valid_handle_batch(operations.len()) {
                    return Err(Fault::Invalid);
                }
                let mut replies = Vec::with_capacity(operations.len());
                for operation in operations {
                    let result = self.call(workspace, session, &operation.request());
                    self.ready(workspace)?;
                    match result {
                        Ok(Dispatch::Reply(reply)) => replies.push(Ok(reply)),
                        Err(Fault::Disconnected) => return Err(Fault::Disconnected),
                        Err(fault) => replies.push(Err(fault)),
                        Ok(_) => unreachable!("handle operations return immediate replies"),
                    }
                }
                Ok(Response::Handles(replies))
            }
            Request::Lookup { parent, ref name } => self.lookup(workspace, session, parent, name),
            Request::Forget { ino, count } => {
                self.registry.forget(session, ino, count)?;
                Ok(Response::Done)
            }
            Request::Attr { ino, handle } => {
                if let Some(handle) = handle {
                    self.registry.handle(session, ino, handle)?;
                }
                self.current_attr(workspace, ino).map(Response::Attr)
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
                known,
                delegate,
            } => {
                return self.select_read(
                    workspace,
                    (session, ino, handle),
                    (offset, size),
                    known,
                    delegate,
                );
            }
            Request::Write {
                ino,
                handle,
                offset,
                ref data,
                append,
                ..
            } => return self.write(workspace, (session, ino, handle), offset, data, append),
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
            } => self.read_directory(workspace, session, ino, handle, offset),
            Request::YieldRead => Ok(Response::Done),
            Request::Stat => {
                let view = workspace.view();
                Ok(Response::Stat {
                    entries: view.len() as u64,
                    capacity: view.capacity() as u64,
                })
            }
        };
        reply.map(Dispatch::Reply)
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
        self.attr_for(ino, entry.into())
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
