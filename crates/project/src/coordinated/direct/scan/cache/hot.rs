#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use super::{Content, DECISIONS, RECENT_DECISIONS};

const RECENT_QUERIES: usize = 2;
const PROTECTED_QUERIES: usize = 2;

#[derive(Default)]
pub(super) struct Queries {
    recent: VecDeque<Query>,
    protected: VecDeque<Query>,
}

struct Query {
    needle: Vec<u8>,
    id: Arc<()>,
    decisions: HashMap<Content, bool>,
    recent: VecDeque<Content>,
}

impl Queries {
    pub(super) fn query(&mut self, needle: &[u8]) -> Arc<()> {
        if let Some(index) = self.protected.iter().position(|slot| slot.needle == needle) {
            let query = self
                .protected
                .remove(index)
                .expect("protected search query");
            let id = query.id.clone();
            self.protected.push_back(query);
            return id;
        }

        if let Some(index) = self.recent.iter().position(|slot| slot.needle == needle) {
            let query = self.recent.remove(index).expect("recent search query");
            let id = query.id.clone();
            if self.protected.len() == PROTECTED_QUERIES {
                self.protected.pop_front();
            }
            self.protected.push_back(query);
            return id;
        }

        if self.recent.len() == RECENT_QUERIES {
            self.recent.pop_front();
        }
        let query = Query {
            needle: needle.to_vec(),
            id: Arc::new(()),
            decisions: HashMap::new(),
            recent: VecDeque::new(),
        };
        let id = query.id.clone();
        self.recent.push_back(query);
        id
    }

    pub(super) fn get(&self, id: &Arc<()>, content: &Content) -> Option<bool> {
        self.protected
            .iter()
            .chain(&self.recent)
            .find(|query| Arc::ptr_eq(id, &query.id))?
            .decisions
            .get(content)
            .copied()
    }

    pub(super) fn insert(&mut self, id: &Arc<()>, content: Content, found: bool) {
        let Some(query) = self
            .protected
            .iter_mut()
            .chain(&mut self.recent)
            .find(|query| Arc::ptr_eq(id, &query.id))
        else {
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
