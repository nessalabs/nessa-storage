use std::collections::{HashMap, VecDeque};

use sha2::{Digest, Sha256};

use crate::coordinated::cache::ByteAdmission;

use super::Content;

pub(super) const CAPACITY: usize = 131_072;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(super) struct Literal(pub(super) [u8; 32]);

impl Literal {
    pub(super) fn new(needle: &[u8]) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"nessa-storage/search-literal/v1\0");
        hasher.update(needle);
        Self(hasher.finalize().into())
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Key {
    literal: Literal,
    content: Content,
}

#[derive(Default)]
pub(super) struct Decisions {
    capacity: usize,
    values: HashMap<Key, bool>,
    order: VecDeque<Key>,
    admission: ByteAdmission,
    generation: u64,
    flushed: u64,
}

impl Decisions {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            ..Self::default()
        }
    }

    pub(super) fn get(&self, literal: Literal, content: Content) -> Option<bool> {
        self.values.get(&Key { literal, content }).copied()
    }

    pub(super) fn remember(&mut self, literal: Literal, content: Content, found: bool) -> bool {
        if self.capacity == 0 {
            return false;
        }
        let key = Key { literal, content };
        let full = self.order.len() == self.capacity;
        if full && (self.values.contains_key(&key) || !self.admission.admit_miss(1)) {
            return true;
        }
        if self.insert(key, found) && full {
            self.admission.record_admission(1);
        }
        true
    }

    fn insert(&mut self, key: Key, found: bool) -> bool {
        if let Some(&previous) = self.values.get(&key) {
            return previous == found;
        }
        let Some(generation) = self.generation.checked_add(1) else {
            return false;
        };
        if self.order.len() == self.capacity {
            let oldest = self.order.pop_front().expect("exact decisions full");
            self.values.remove(&oldest);
        }
        self.generation = generation;
        self.order.push_back(key);
        self.values.insert(key, found);
        true
    }

    pub(super) fn restore(
        &mut self,
        literal: Literal,
        content: Content,
        found: bool,
    ) -> Option<()> {
        (self.capacity != 0 && self.insert(Key { literal, content }, found)).then_some(())?;
        self.flushed = self.generation;
        Some(())
    }

    pub(super) fn generation(&self) -> u64 {
        self.generation
    }

    pub(super) fn pending(
        &self,
        through: u64,
        mut visit: impl FnMut(Literal, Content, bool) -> bool,
    ) -> u64 {
        let evicted = self.generation - self.order.len() as u64;
        let mut cursor = self.flushed.max(evicted.min(through));
        while cursor < through {
            let key = &self.order[(cursor - evicted) as usize];
            if !visit(key.literal, key.content, self.values[key]) {
                break;
            }
            cursor += 1;
        }
        cursor
    }

    pub(super) fn mark_flushed(&mut self, through: u64) {
        self.flushed = through;
    }
}
