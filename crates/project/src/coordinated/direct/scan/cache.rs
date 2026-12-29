#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::coordinated::cache::ByteAdmission;
use crate::{Blob, chunks_blob};

use super::Fault;
use super::summary::{Builder, Probes, Summary};

const QUERIES: usize = 2;
pub(super) const DECISIONS: usize = 16_384;
pub(super) const RECENT_DECISIONS: usize = 256;
const SUMMARY_BYTES: usize = 60 * 1024 * 1024;
const SUMMARIES: usize = 16_384;

#[derive(Default)]
pub(crate) struct SearchCache {
    queries: Mutex<VecDeque<Query>>,
    summaries: Mutex<Summaries>,
}

struct Summaries {
    filters: HashMap<Content, Summary>,
    order: VecDeque<Content>,
    bytes: usize,
    capacity: usize,
    max_entries: usize,
    admission: ByteAdmission,
}

pub(super) enum SummaryCheck {
    Excluded,
    Read,
    Build,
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
    pub(super) fn check_summary(&self, content: &Content, probes: &Probes) -> SummaryCheck {
        self.summaries
            .lock()
            .expect("search summaries lock")
            .check(content, probes)
    }

    pub(super) fn summarize(&self, content: Content, summary: Summary) {
        self.summaries
            .lock()
            .expect("search summaries lock")
            .insert(content, summary);
    }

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

impl Default for Summaries {
    fn default() -> Self {
        Self::new(SUMMARY_BYTES, SUMMARIES)
    }
}

impl Summaries {
    fn new(capacity: usize, max_entries: usize) -> Self {
        Self {
            filters: HashMap::new(),
            order: VecDeque::new(),
            bytes: 0,
            capacity,
            max_entries,
            admission: ByteAdmission::default(),
        }
    }

    fn check(&mut self, content: &Content, probes: &Probes) -> SummaryCheck {
        if let Some(summary) = self.filters.get(content) {
            return if summary.excludes(probes) {
                SummaryCheck::Excluded
            } else {
                SummaryCheck::Read
            };
        }

        let bytes = Builder::bytes_for(content.size);
        if self.fits(bytes) && (!self.pressured(bytes) || self.admission.admit_miss(bytes as u64)) {
            SummaryCheck::Build
        } else {
            SummaryCheck::Read
        }
    }

    fn insert(&mut self, content: Content, summary: Summary) {
        let bytes = summary.bytes();
        if !self.fits(bytes) || self.filters.contains_key(&content) {
            return;
        }
        if self.pressured(bytes) {
            self.admission.record_admission(bytes as u64);
        }
        while self.pressured(bytes) {
            let oldest = self.order.pop_front().expect("search summaries full");
            let evicted = self
                .filters
                .remove(&oldest)
                .expect("search summary present");
            self.bytes -= evicted.bytes();
        }
        self.bytes += bytes;
        self.order.push_back(content);
        self.filters.insert(content, summary);
    }

    fn fits(&self, bytes: usize) -> bool {
        bytes <= self.capacity && self.max_entries != 0
    }

    fn pressured(&self, bytes: usize) -> bool {
        self.bytes > self.capacity - bytes || self.filters.len() >= self.max_entries
    }
}
