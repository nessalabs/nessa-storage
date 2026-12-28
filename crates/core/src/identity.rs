use std::collections::BTreeMap;

use crate::project::{MAX_PAGED_ENTRIES, validate_path};

pub const ROOT: u64 = 1;
pub const INODE_HINT_BIT: u64 = 1 << 62;
pub const MAX_SESSIONS: usize = 64;
const MAX_BINDINGS: usize = MAX_PAGED_ENTRIES + 1;
const MAX_HANDLES: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdentityError {
    Disconnected,
    Stale,
    BadHandle,
    Full,
    Busy,
    Invalid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lock {
    Shared,
    Exclusive,
    Unlock,
}

pub struct Registry<A, D> {
    paths: BTreeMap<String, u64>,
    inodes: BTreeMap<u64, Inode>,
    sessions: BTreeMap<u64, Session<A>>,
    detached: BTreeMap<u64, D>,
    next_ino: u64,
    next_handle: u64,
    next_session: u64,
    handles: usize,
}

struct Session<A> {
    lookups: BTreeMap<u64, u64>,
    handles: BTreeMap<u64, Open<A>>,
}

struct Open<A> {
    ino: u64,
    access: A,
    parent: Option<u64>,
    lock: Option<Held>,
}

struct Inode {
    path: Option<String>,
    generation: u64,
    lookups: u64,
    handles: usize,
    pins: usize,
    locks: FileLocks,
}

impl Inode {
    fn linked(path: &str) -> Self {
        Self {
            path: Some(path.to_owned()),
            generation: 0,
            lookups: 0,
            handles: 0,
            pins: 0,
            locks: FileLocks::Free,
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Held {
    Shared,
    Exclusive,
}

enum FileLocks {
    Free,
    Shared(usize),
    Exclusive,
}

impl FileLocks {
    fn acquire(&mut self, lock: Held) -> Result<(), IdentityError> {
        *self = match (&*self, lock) {
            (Self::Free, Held::Shared) => Self::Shared(1),
            (Self::Shared(count), Held::Shared) => Self::Shared(count + 1),
            (Self::Free, Held::Exclusive) => Self::Exclusive,
            _ => return Err(IdentityError::Busy),
        };
        Ok(())
    }

    fn release(&mut self, lock: Held) {
        *self = match (&*self, lock) {
            (Self::Shared(count), Held::Shared) if *count > 1 => Self::Shared(count - 1),
            (Self::Shared(1), Held::Shared) | (Self::Exclusive, Held::Exclusive) => Self::Free,
            _ => unreachable!("open lock must match its inode"),
        };
    }
}

impl<A, D> Default for Registry<A, D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<A, D> Registry<A, D> {
    pub fn new() -> Self {
        Self {
            paths: BTreeMap::from([(String::new(), ROOT)]),
            inodes: BTreeMap::from([(ROOT, Inode::linked(""))]),
            sessions: BTreeMap::new(),
            detached: BTreeMap::new(),
            next_ino: ROOT + 1,
            next_handle: 1,
            next_session: 1,
            handles: 0,
        }
    }

    pub fn connect(&mut self) -> Result<u64, IdentityError> {
        if self.sessions.len() == MAX_SESSIONS || self.next_session == u64::MAX {
            return Err(IdentityError::Full);
        }
        let session = self.next_session;
        self.next_session += 1;
        self.sessions.insert(
            session,
            Session {
                lookups: BTreeMap::new(),
                handles: BTreeMap::new(),
            },
        );
        Ok(session)
    }

    pub fn check_session(&self, session: u64) -> Result<(), IdentityError> {
        self.session(session).map(|_| ())
    }

    pub fn disconnect(&mut self, session: u64) {
        let Some(owner) = self.sessions.remove(&session) else {
            return;
        };
        for (_, open) in owner.handles {
            self.release_handle(open);
        }
        for (ino, count) in owner.lookups {
            self.release_lookups(ino, count);
        }
    }

    pub fn path(&self, ino: u64) -> Result<Option<&str>, IdentityError> {
        Ok(self.inode(ino)?.path.as_deref())
    }

    pub fn ino(&self, path: &str) -> Option<u64> {
        self.paths.get(path).copied()
    }

    pub fn generation(&self, ino: u64) -> Result<u64, IdentityError> {
        Ok(self.inode(ino)?.generation)
    }

    pub fn set_generation(&mut self, ino: u64, generation: u64) {
        if let Some(node) = self.inodes.get_mut(&ino) {
            node.generation = node.generation.max(generation);
        }
    }

    pub fn check_bind(&self, session: u64, path: &str) -> Result<(), IdentityError> {
        self.check_session(session)?;
        self.check_path(path)?;
        if let Some(ino) = self.ino(path)
            && self.inode(ino)?.lookups.checked_add(1).is_none()
        {
            return Err(IdentityError::Full);
        }
        Ok(())
    }

    pub fn bind(&mut self, session: u64, path: &str) -> Result<u64, IdentityError> {
        self.check_bind(session, path)?;
        if path.is_empty() {
            return Ok(ROOT);
        }
        let ino = self.bind_path(path);
        let owner = self.session_mut(session)?;
        *owner.lookups.entry(ino).or_default() += 1;
        self.inode_mut(ino).lookups += 1;
        Ok(ino)
    }

    pub fn forget(&mut self, session: u64, ino: u64, count: u64) -> Result<(), IdentityError> {
        let owner = self.session_mut(session)?;
        let Some(lookups) = owner.lookups.get_mut(&ino) else {
            return Ok(());
        };
        let released = count.min(*lookups);
        *lookups -= released;
        if *lookups == 0 {
            owner.lookups.remove(&ino);
        }
        self.release_lookups(ino, released);
        Ok(())
    }

    pub fn check_open(&self, session: u64) -> Result<(), IdentityError> {
        self.check_session(session)?;
        if self.handles == MAX_HANDLES || self.next_handle == u64::MAX {
            return Err(IdentityError::Full);
        }
        Ok(())
    }

    pub fn open(&mut self, session: u64, ino: u64, access: A) -> Result<u64, IdentityError> {
        self.check_open_target(session, ino)?;
        Ok(self.add_open(session, ino, access, None))
    }

    pub fn open_dir(
        &mut self,
        session: u64,
        ino: u64,
        parent_path: &str,
        access: impl FnOnce(u64) -> A,
    ) -> Result<u64, IdentityError> {
        self.check_open_target(session, ino)?;
        self.check_path(parent_path)?;
        let parent = self.bind_path(parent_path);
        self.inode_mut(parent).pins += 1;
        Ok(self.add_open(session, ino, access(parent), Some(parent)))
    }

    pub fn handle(&self, session: u64, ino: u64, handle: u64) -> Result<&A, IdentityError> {
        Ok(&matching_handle(self.session(session)?.handles.get(&handle), ino)?.access)
    }

    pub fn handle_mut(
        &mut self,
        session: u64,
        ino: u64,
        handle: u64,
    ) -> Result<&mut A, IdentityError> {
        let open = matching_handle(self.session_mut(session)?.handles.get_mut(&handle), ino)?;
        Ok(&mut open.access)
    }

    pub fn handles(&self) -> impl Iterator<Item = &A> {
        self.sessions
            .values()
            .flat_map(|owner| owner.handles.values().map(|open| &open.access))
    }

    pub fn close(&mut self, session: u64, ino: u64, handle: u64) -> Result<(), IdentityError> {
        self.handle(session, ino, handle)?;
        let open = self
            .session_mut(session)?
            .handles
            .remove(&handle)
            .expect("validated open handle");
        self.release_handle(open);
        Ok(())
    }

    pub fn lock(
        &mut self,
        session: u64,
        ino: u64,
        handle: u64,
        lock: Lock,
    ) -> Result<(), IdentityError> {
        let handles = &mut self
            .sessions
            .get_mut(&session)
            .ok_or(IdentityError::Disconnected)?
            .handles;
        let open = matching_handle(handles.get_mut(&handle), ino)?;
        let wanted = match lock {
            Lock::Shared => Some(Held::Shared),
            Lock::Exclusive => Some(Held::Exclusive),
            Lock::Unlock => None,
        };
        if open.lock == wanted {
            return Ok(());
        }
        let locks = &mut self.inodes.get_mut(&ino).expect("open inode").locks;
        if let Some(previous) = open.lock.take() {
            locks.release(previous);
        }
        if let Some(wanted) = wanted {
            locks.acquire(wanted)?;
            open.lock = Some(wanted);
        }
        Ok(())
    }

    pub fn is_open(&self, ino: u64) -> bool {
        self.inodes.get(&ino).is_some_and(|inode| inode.handles > 0)
    }

    pub fn detached(&self, ino: u64) -> Option<&D> {
        self.detached.get(&ino)
    }

    pub fn detached_mut(&mut self, ino: u64) -> Option<&mut D> {
        self.detached.get_mut(&ino)
    }

    pub fn detached_values(&self) -> impl Iterator<Item = &D> {
        self.detached.values()
    }

    pub fn detach(&mut self, path: &str, data: Option<D>) {
        if path.is_empty() {
            return;
        }
        if let Some(ino) = self.paths.remove(path) {
            self.inode_mut(ino).path = None;
            if let Some(data) = data.filter(|_| self.is_open(ino)) {
                self.detached.insert(ino, data);
            }
            self.retire_unused(ino);
        }
    }

    pub fn rename(&mut self, source: &str, target: &str, replaced: Option<D>) {
        if source == target || source.is_empty() || target.is_empty() {
            return;
        }
        let prefix = format!("{source}/");
        let descendants: Vec<_> = self
            .paths
            .range(prefix.clone()..)
            .take_while(|(path, _)| path.starts_with(&prefix))
            .map(|(path, _)| path.clone())
            .collect();
        self.detach(target, replaced);
        self.rebind(source, target);
        for path in descendants {
            let new_path = format!("{target}{}", &path[source.len()..]);
            self.rebind(&path, &new_path);
        }
    }

    fn check_open_target(&self, session: u64, ino: u64) -> Result<(), IdentityError> {
        self.check_open(session)?;
        if self.inode(ino)?.path.is_none() {
            return Err(IdentityError::Stale);
        }
        Ok(())
    }

    fn add_open(&mut self, session: u64, ino: u64, access: A, parent: Option<u64>) -> u64 {
        let handle = self.next_handle;
        self.session_mut(session)
            .expect("connected session")
            .handles
            .insert(
                handle,
                Open {
                    ino,
                    access,
                    parent,
                    lock: None,
                },
            );
        self.inode_mut(ino).handles += 1;
        self.next_handle += 1;
        self.handles += 1;
        handle
    }

    fn check_path(&self, path: &str) -> Result<(), IdentityError> {
        if path.is_empty() {
            return Ok(());
        }
        validate_path(path).map_err(|_| IdentityError::Invalid)?;
        if !self.paths.contains_key(path)
            && (self.inodes.len() == MAX_BINDINGS || self.next_ino == INODE_HINT_BIT)
        {
            return Err(IdentityError::Full);
        }
        Ok(())
    }

    fn bind_path(&mut self, path: &str) -> u64 {
        if let Some(ino) = self.ino(path) {
            return ino;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        self.paths.insert(path.to_owned(), ino);
        self.inodes.insert(ino, Inode::linked(path));
        ino
    }

    fn rebind(&mut self, old: &str, new: &str) {
        if let Some(ino) = self.paths.remove(old) {
            self.paths.insert(new.to_owned(), ino);
            self.inode_mut(ino).path = Some(new.to_owned());
        }
    }

    fn session(&self, session: u64) -> Result<&Session<A>, IdentityError> {
        self.sessions
            .get(&session)
            .ok_or(IdentityError::Disconnected)
    }

    fn session_mut(&mut self, session: u64) -> Result<&mut Session<A>, IdentityError> {
        self.sessions
            .get_mut(&session)
            .ok_or(IdentityError::Disconnected)
    }

    fn inode(&self, ino: u64) -> Result<&Inode, IdentityError> {
        self.inodes.get(&ino).ok_or(IdentityError::Stale)
    }

    fn inode_mut(&mut self, ino: u64) -> &mut Inode {
        self.inodes.get_mut(&ino).expect("retained inode")
    }

    fn release_handle(&mut self, open: Open<A>) {
        self.handles -= 1;
        let node = self.inode_mut(open.ino);
        node.handles -= 1;
        if let Some(lock) = open.lock {
            node.locks.release(lock);
        }
        if node.handles == 0 {
            self.detached.remove(&open.ino);
        }
        self.retire_unused(open.ino);
        if let Some(parent) = open.parent {
            self.inode_mut(parent).pins -= 1;
            self.retire_unused(parent);
        }
    }

    fn release_lookups(&mut self, ino: u64, count: u64) {
        self.inode_mut(ino).lookups -= count;
        self.retire_unused(ino);
    }

    fn retire_unused(&mut self, ino: u64) {
        if ino == ROOT {
            return;
        }
        let node = self.inodes.get(&ino).expect("retained inode");
        if node.lookups == 0 && node.handles == 0 && node.pins == 0 {
            let node = self.inodes.remove(&ino).expect("retained inode");
            if let Some(path) = node.path {
                self.paths.remove(&path);
            }
        }
    }
}

fn matching_handle<A, O>(open: Option<A>, ino: u64) -> Result<A, IdentityError>
where
    A: std::ops::Deref<Target = Open<O>>,
{
    open.filter(|open| open.ino == ino)
        .ok_or(IdentityError::BadHandle)
}
