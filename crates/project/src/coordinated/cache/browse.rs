use std::{collections::HashMap, hash::Hash, mem::size_of};

use nessa_storage_core::identity::INODE_HINT_BIT;

use super::super::{Attr, ROOT, Request, Response};

const GENERATION_CAPACITY: usize = 512;
const CREDIT_CAPACITY: usize = (512 * 1024) / size_of::<(u64, u64)>();

#[derive(Default)]
pub(super) struct Browse {
    epoch: Option<u64>,
    root: Option<Attr>,
    names: Recent<(u64, String), Name>,
    attrs: Recent<u64, ObservedAttr>,
    opens: Recent<(u64, u64), Attr>,
    anchors: Recent<u64, Anchor>,
    stamp: u64,
    credits: HashMap<u64, u64>,
}

#[derive(Clone, Copy)]
struct Name {
    attr: Attr,
    parent_stamp: u64,
    child_stamp: u64,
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

    pub(super) fn hit(&mut self, request: &Request) -> Option<Response> {
        let attr = match request {
            Request::Lookup { parent, name } => {
                let found = *self.names.get_mut(&(*parent, name.clone()))?;
                if self.anchor(*parent) != Some(found.parent_stamp)
                    || self.anchor(found.attr.ino) != Some(found.child_stamp)
                    || !self.credit(found.attr.ino)
                {
                    return None;
                }
                found.attr
            }
            Request::Attr {
                ino: ROOT,
                handle: None,
            } => self.root?,
            Request::Attr { ino, handle: None } => {
                let found = *self.attrs.get_mut(ino)?;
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
        self.opens.get_mut(&(ino, handle)).copied()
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
            && let (Request::Open { ino, .. }, Response::Opened { attr, handle }) =
                (request, response)
        {
            self.opens.insert((*ino, *handle), *attr);
        }
        let Response::Attr(attr) = *response else {
            return;
        };
        if !attr.linked || !(ROOT..INODE_HINT_BIT).contains(&attr.ino) {
            return;
        }

        if let Request::Lookup { parent, name } = request {
            self.retain(attr.ino);
            if let Some(parent_stamp) = self.anchor(*parent)
                && let Some(child_stamp) = self.anchor(attr.ino)
            {
                self.names.insert(
                    (*parent, name.clone()),
                    Name {
                        attr,
                        parent_stamp,
                        child_stamp,
                    },
                );
            }
        }
        if attr.ino == ROOT {
            self.root = Some(attr);
        } else if let Some(stamp) = self.anchor(attr.ino) {
            self.attrs.insert(attr.ino, ObservedAttr { attr, stamp });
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
            && let Some(anchor) = self.anchors.get_mut(&ino)
        {
            anchor.references = anchor.references.saturating_sub(count);
            if anchor.references == 0 {
                self.anchors.remove(&ino);
                self.attrs.remove(&ino);
            }
        }
        count
    }

    fn clear_observations(&mut self) {
        self.epoch = None;
        self.root = None;
        self.names = Recent::default();
        self.attrs = Recent::default();
        self.clear_opens();
    }

    fn retain(&mut self, ino: u64) {
        if ino == ROOT {
            return;
        }
        if let Some(anchor) = self.anchors.get_mut(&ino) {
            anchor.references += 1;
        } else if let Some(stamp) = self.stamp.checked_add(1) {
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
        self.anchors.get_mut(&ino).map(|anchor| anchor.stamp)
    }

    fn credit(&mut self, ino: u64) -> bool {
        let full = self.credits.len() == CREDIT_CAPACITY;
        if let Some(owed) = self.credits.get_mut(&ino) {
            if let Some(next) = owed.checked_add(1) {
                *owed = next;
                return true;
            }
        } else if !full {
            self.credits.insert(ino, 1);
            return true;
        }
        false
    }
}

struct Recent<K, V> {
    current: HashMap<K, V>,
    previous: HashMap<K, V>,
}

impl<K, V> Default for Recent<K, V> {
    fn default() -> Self {
        Self {
            current: HashMap::new(),
            previous: HashMap::new(),
        }
    }
}

impl<K: Clone + Eq + Hash, V> Recent<K, V> {
    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if !self.current.contains_key(key) {
            let value = self.previous.remove(key)?;
            self.insert(key.clone(), value);
        }
        self.current.get_mut(key)
    }

    fn insert(&mut self, key: K, value: V) {
        if self.current.len() == GENERATION_CAPACITY && !self.current.contains_key(&key) {
            self.previous.clear();
            std::mem::swap(&mut self.previous, &mut self.current);
        }
        self.previous.remove(&key);
        self.current.insert(key, value);
    }

    fn remove(&mut self, key: &K) {
        self.current.remove(key);
        self.previous.remove(key);
    }
}

#[cfg(test)]
mod tests;
