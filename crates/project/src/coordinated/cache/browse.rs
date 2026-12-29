use std::{
    borrow::Borrow,
    collections::{HashMap, hash_map::Entry},
    hash::{Hash, Hasher},
    mem::size_of,
};

use nessa_storage_core::{MAX_FILENAME_BYTES, identity::INODE_HINT_BIT};

use super::super::{Attr, HandleOperation, ROOT, Request, Response};

const ATTR_GENERATION_CAPACITY: usize = 512;
const CREDIT_CAPACITY: usize = (512 * 1024) / size_of::<(u64, u64)>();
const COMPONENT_GENERATION_CAPACITY: usize = CREDIT_CAPACITY / 2;

#[derive(Default)]
pub(super) struct Browse {
    epoch: Option<u64>,
    root: Option<Attr>,
    names: Recent<NameKey, Name, COMPONENT_GENERATION_CAPACITY>,
    attrs: Recent<u64, ObservedAttr, ATTR_GENERATION_CAPACITY>,
    opens: Recent<(u64, u64), Attr, ATTR_GENERATION_CAPACITY>,
    anchors: Recent<u64, Anchor, COMPONENT_GENERATION_CAPACITY>,
    stamp: u64,
    credits: HashMap<u64, u64>,
}

#[derive(Eq, PartialEq)]
struct NameKey(u64, Box<str>);

impl Hash for NameKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

trait Component {
    fn parts(&self) -> (u64, &str);
}

impl Component for NameKey {
    fn parts(&self) -> (u64, &str) {
        (self.0, &self.1)
    }
}

impl Component for (u64, &str) {
    fn parts(&self) -> (u64, &str) {
        *self
    }
}

impl<'a> Borrow<dyn Component + 'a> for NameKey {
    fn borrow(&self) -> &(dyn Component + 'a) {
        self
    }
}

impl Hash for dyn Component + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn Component + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn Component + '_ {}

#[derive(Clone, Copy)]
struct Name {
    parent_stamp: u64,
    child: Option<ObservedAttr>,
}

#[derive(Clone, Copy)]
struct ObservedAttr {
    attr: Attr,
    stamp: u64,
}

#[derive(Clone, Copy)]
struct Anchor {
    stamp: u64,
    references: u64,
}

impl Browse {
    pub(super) fn clear(&mut self) {
        self.clear_observations();
        self.anchors = Recent::default();
    }

    pub(super) fn accepts_epoch(&self, epoch: u64) -> bool {
        self.epoch.is_none_or(|current| epoch >= current)
    }

    pub(super) fn hit(&mut self, request: &Request) -> Option<Response> {
        let attr = match request {
            Request::Lookup { parent, name } => {
                let key = (*parent, name.as_str());
                let found = self.names.get(&key as &dyn Component)?;
                if self.anchor(*parent) != Some(found.parent_stamp) {
                    return None;
                }
                let Some(child) = found.child else {
                    return Some(Response::MissingChild);
                };
                if self.anchor(child.attr.ino) != Some(child.stamp) || !self.credit(child.attr.ino)
                {
                    return None;
                }
                self.remember_attr(child.attr, child.stamp);
                child.attr
            }
            Request::Attr {
                ino: ROOT,
                handle: None,
            } => self.root?,
            Request::Attr { ino, handle: None } => {
                let found = self.attrs.get(ino)?;
                if self.anchor(*ino) != Some(found.stamp) {
                    return None;
                }
                found.attr
            }
            Request::Attr {
                ino,
                handle: Some(handle),
            } => self.open_attr(*ino, *handle)?,
            _ => return None,
        };
        Some(Response::Attr(attr))
    }

    pub(super) fn open_attr(&mut self, ino: u64, handle: u64) -> Option<Attr> {
        self.opens.get(&(ino, handle))
    }

    pub(super) fn retire_open(&mut self, ino: u64, handle: u64) {
        self.opens.remove(&(ino, handle));
    }

    pub(super) fn clear_opens(&mut self) {
        self.opens = Recent::default();
    }

    pub(super) fn observe(
        &mut self,
        epoch: u64,
        request: &Request,
        response: &Response,
        granted: bool,
    ) {
        if self.epoch != Some(epoch) {
            self.clear_observations();
            self.epoch = Some(epoch);
        }
        if granted
            && let (Request::HandleBatch(operations), Response::Handles(replies)) =
                (request, response)
        {
            for (operation, reply) in operations.iter().zip(replies) {
                match (operation, reply) {
                    (HandleOperation::Open { ino }, Ok(Response::Opened { attr, handle })) => {
                        self.opens.insert((*ino, *handle), *attr);
                    }
                    (HandleOperation::Close { ino, handle }, _) => self.retire_open(*ino, *handle),
                    _ => {}
                }
            }
        }
        if granted
            && let (Request::Open { ino, .. }, Response::Opened { attr, handle }) =
                (request, response)
        {
            self.opens.insert((*ino, *handle), *attr);
        }
        if granted
            && let (Request::Lookup { parent, name }, Response::MissingChild) = (request, response)
        {
            self.remember_name(*parent, name, None);
        }
        let Response::Attr(attr) = *response else {
            return;
        };
        if !attr.linked || !(ROOT..INODE_HINT_BIT).contains(&attr.ino) {
            return;
        }

        if let Request::Lookup { parent, name } = request {
            self.retain(attr.ino);
            if let Some(stamp) = self.anchor(attr.ino) {
                self.remember_name(*parent, name, Some(ObservedAttr { attr, stamp }));
            }
        }
        if let Some(stamp) = self.anchor(attr.ino) {
            self.remember_attr(attr, stamp);
        }
    }

    pub(super) fn forget(&mut self, ino: u64, mut count: u64) -> u64 {
        if let Some(owed) = self.credits.get_mut(&ino) {
            let settled = count.min(*owed);
            *owed -= settled;
            count -= settled;
            if *owed == 0 {
                self.credits.remove(&ino);
            }
        }
        if count != 0
            && self.anchors.get_with(&ino, |anchor| {
                anchor.references = anchor.references.saturating_sub(count);
                anchor.references == 0
            }) == Some(true)
        {
            self.anchors.remove(&ino);
            self.attrs.remove(&ino);
        }
        count
    }

    fn remember_name(&mut self, parent: u64, name: &str, child: Option<ObservedAttr>) {
        if name.len() <= MAX_FILENAME_BYTES
            && let Some(parent_stamp) = self.anchor(parent)
        {
            self.names.insert(
                NameKey(parent, name.into()),
                Name {
                    parent_stamp,
                    child,
                },
            );
        }
    }

    fn remember_attr(&mut self, attr: Attr, stamp: u64) {
        if attr.ino == ROOT {
            self.root = Some(attr);
        } else {
            self.attrs.insert(attr.ino, ObservedAttr { attr, stamp });
        }
    }

    fn clear_observations(&mut self) {
        self.root = None;
        self.names = Recent::default();
        self.attrs = Recent::default();
        self.clear_opens();
    }

    fn retain(&mut self, ino: u64) {
        if ino == ROOT {
            return;
        }
        if self
            .anchors
            .get_with(&ino, |anchor| anchor.references += 1)
            .is_none()
            && let Some(stamp) = self.stamp.checked_add(1)
        {
            self.stamp = stamp;
            self.anchors.insert(
                ino,
                Anchor {
                    stamp,
                    references: 1,
                },
            );
        }
    }

    fn anchor(&mut self, ino: u64) -> Option<u64> {
        if ino == ROOT {
            return Some(0);
        }
        self.anchors.get_with(&ino, |anchor| anchor.stamp)
    }

    fn credit(&mut self, ino: u64) -> bool {
        let full = self.credits.len() == CREDIT_CAPACITY;
        match self.credits.entry(ino) {
            Entry::Occupied(mut entry) => {
                let Some(next) = entry.get().checked_add(1) else {
                    return false;
                };
                entry.insert(next);
            }
            Entry::Vacant(entry) if !full => {
                entry.insert(1);
            }
            Entry::Vacant(_) => return false,
        }
        true
    }
}

struct Recent<K, V, const CAPACITY: usize> {
    current: HashMap<K, V>,
    previous: HashMap<K, V>,
}

impl<K, V, const CAPACITY: usize> Default for Recent<K, V, CAPACITY> {
    fn default() -> Self {
        Self {
            current: HashMap::new(),
            previous: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash, V, const CAPACITY: usize> Recent<K, V, CAPACITY> {
    fn get<Q: Eq + Hash + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        V: Copy,
    {
        self.get_with(key, |value| *value)
    }

    fn get_with<Q: Eq + Hash + ?Sized, T>(
        &mut self,
        key: &Q,
        access: impl FnOnce(&mut V) -> T,
    ) -> Option<T>
    where
        K: Borrow<Q>,
    {
        if let Some(value) = self.current.get_mut(key) {
            return Some(access(value));
        }
        let (key, value) = self.previous.remove_entry(key)?;
        if self.current.len() == CAPACITY {
            self.rotate();
        }
        Some(access(self.current.entry(key).or_insert(value)))
    }

    fn insert(&mut self, key: K, value: V) {
        let full = self.current.len() == CAPACITY;
        match self.current.entry(key) {
            Entry::Occupied(mut entry) => {
                entry.insert(value);
            }
            Entry::Vacant(entry) if !full => {
                self.previous.remove(entry.key());
                entry.insert(value);
            }
            Entry::Vacant(entry) => {
                let key = entry.into_key();
                self.rotate();
                self.current.insert(key, value);
            }
        }
    }

    fn remove(&mut self, key: &K) {
        if self.current.remove(key).is_none() {
            self.previous.remove(key);
        }
    }

    fn rotate(&mut self) {
        self.previous.clear();
        std::mem::swap(&mut self.previous, &mut self.current);
    }
}

#[cfg(test)]
mod tests;
