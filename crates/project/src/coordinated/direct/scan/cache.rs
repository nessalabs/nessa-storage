use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::{Blob, chunks_blob};

use super::Fault;

const QUERIES: usize = 2;
pub(super) const DECISIONS: usize = 16_384;
pub(super) const RECENT_DECISIONS: usize = 256;

#[derive(Default)]
pub(crate) struct SearchCache {
    queries: Mutex<VecDeque<Query>>,
}

struct Query {
    needle: Vec<u8>,
    id: Arc<()>,
    decisions: HashMap<Content, bool>,
    recent: VecDeque<Content>,
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(super) struct Content {
    digest: [u8; 32],
    size: u64,
    chunked: bool,
}

impl Content {
    pub(super) fn new(blob: &Blob) -> Result<Self, Fault> {
        let chunked = if let Blob::Chunks { parts, digest, .. } = blob {
            if chunks_blob(parts.to_vec())?.digest() != *digest {
                return Err(Fault::Io);
            }
            true
        } else {
            false
        };
        Ok(Self {
            digest: blob.digest(),
            size: blob.size(),
            chunked,
        })
    }
}

impl SearchCache {
    pub(super) fn query(&self, needle: &[u8]) -> Arc<()> {
        let mut queries = self.queries.lock().expect("search cache lock");
        let query = if let Some(index) = queries.iter().position(|slot| slot.needle == needle) {
            queries.remove(index).expect("search cache query")
        } else {
            if queries.len() == QUERIES {
                queries.pop_front();
            }
            Query {
                needle: needle.to_vec(),
                id: Arc::new(()),
                decisions: HashMap::new(),
                recent: VecDeque::new(),
            }
        };
        let id = query.id.clone();
        queries.push_back(query);
        id
    }

    pub(super) fn get(&self, id: &Arc<()>, content: &Content) -> Option<bool> {
        self.queries
            .lock()
            .expect("search cache lock")
            .iter()
            .find(|query| Arc::ptr_eq(id, &query.id))?
            .decisions
            .get(content)
            .copied()
    }

    pub(super) fn insert(&self, id: &Arc<()>, content: Content, found: bool) {
        let mut queries = self.queries.lock().expect("search cache lock");
        let Some(query) = queries.iter_mut().find(|query| Arc::ptr_eq(id, &query.id)) else {
            return;
        };
        if query.decisions.contains_key(&content) {
            return;
        }
        if query.decisions.len() >= DECISIONS - RECENT_DECISIONS {
            if query.recent.len() == RECENT_DECISIONS {
                let oldest = query.recent.pop_front().expect("full search cache");
                query.decisions.remove(&oldest);
            }
            query.recent.push_back(content);
        }
        query.decisions.insert(content, found);
    }
}
