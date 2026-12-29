mod exact;
mod hot;
mod ingestion;
mod persistence;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use crate::Blob;
use crate::content::chunk_digest;
use crate::coordinated::cache::ByteAdmission;

use super::summary::{Builder, Probes, Summary};
use super::{Fault, leaves, slices};
use exact::Decisions;
use hot::Queries;
use persistence::Dirty;

pub(super) const DECISIONS: usize = 16_384;
pub(super) const RECENT_DECISIONS: usize = 256;
const SUMMARY_BYTES: usize = 64 * 1024 * 1024;
const SUMMARIES: usize = 16_384;

#[derive(Default)]
pub(crate) struct SearchCache {
    queries: Mutex<Queries>,
    exact: Mutex<Decisions>,
    summaries: Mutex<Summaries>,
    pub(super) slices: slices::Index,
    pub(super) leaves: leaves::Index,
    pub(super) groups: super::groups::Index,
    pub(super) parallel_scan: AtomicBool,
    flushing: AtomicBool,
    background_append_failed: AtomicBool,
    ingesting: AtomicBool,
}

struct Summaries {
    filters: HashMap<Content, Retained>,
    order: VecDeque<Content>,
    bytes: usize,
    capacity: usize,
    max_entries: usize,
    admission: ByteAdmission,
    dirty: Dirty,
}

pub(super) enum SummaryCheck {
    Decided(bool),
    Read,
    Reuse,
    Build,
}

struct Retained {
    summary: Summary,
    sequence: Option<u64>,
}

pub(super) struct Query {
    hot: Arc<()>,
    exact: exact::Literal,
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub(super) struct Content {
    digest: [u8; 32],
    size: u64,
    chunked: bool,
}

impl Content {
    pub(super) fn new(blob: &Blob) -> Result<Self, Fault> {
        if let Blob::Chunks {
            parts,
            digest,
            size,
        } = blob
            && chunk_digest(*size, parts) != *digest
        {
            return Err(Fault::Io);
        }
        Ok(Self::described(blob))
    }

    pub(super) fn size(&self) -> u64 {
        self.size
    }

    fn described(blob: &Blob) -> Self {
        Self {
            digest: blob.digest(),
            size: blob.size(),
            chunked: matches!(blob, Blob::Chunks { .. }),
        }
    }
}

impl SearchCache {
    pub(super) fn can_skip_read(
        &self,
        blob: &Blob,
        query: &Query,
        slice_query: &slices::Query,
        probes: &Probes,
    ) -> bool {
        let content = Content::described(blob);
        self.get(query, &content).is_some()
            || self.slices.excludes(slice_query, content)
            || self
                .summaries
                .lock()
                .expect("search summaries lock")
                .filters
                .get(&content)
                .and_then(|retained| retained.summary.decision(probes))
                .is_some()
    }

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

    pub(super) fn query(&self, needle: &[u8]) -> Query {
        let hot = self
            .queries
            .lock()
            .expect("search cache lock")
            .query(needle);
        Query {
            hot,
            exact: exact::Literal::new(needle),
        }
    }

    pub(super) fn get(&self, query: &Query, content: &Content) -> Option<bool> {
        let hot = self
            .queries
            .lock()
            .expect("search cache lock")
            .get(&query.hot, content);
        hot.or_else(|| {
            self.exact
                .lock()
                .expect("exact decision lock")
                .get(query.exact, *content)
        })
    }

    pub(super) fn insert(&self, query: &Query, content: Content, found: bool) {
        self.queries
            .lock()
            .expect("search cache lock")
            .insert(&query.hot, content, found);
    }

    pub(super) fn remember(&self, query: &Query, content: Content, found: bool) {
        if !self
            .exact
            .lock()
            .expect("exact decision lock")
            .remember(query.exact, content, found)
        {
            self.insert(query, content, found);
        }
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
            dirty: Dirty::default(),
        }
    }

    fn check(&mut self, content: &Content, probes: &Probes) -> SummaryCheck {
        if let Some(retained) = self.filters.get(content) {
            return retained
                .summary
                .decision(probes)
                .map_or(SummaryCheck::Reuse, SummaryCheck::Decided);
        }

        if self.admit_summary(content) {
            SummaryCheck::Build
        } else {
            SummaryCheck::Read
        }
    }

    fn admit_summary(&mut self, content: &Content) -> bool {
        let bytes = Builder::bytes_for(content.size);
        self.fits(bytes) && (!self.pressured(bytes) || self.admission.admit_miss(bytes as u64))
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
            self.bytes -= evicted.summary.bytes();
            self.dirty.remove(evicted.sequence);
        }
        self.bytes += bytes;
        self.order.push_back(content);
        let sequence = self.dirty.record(content);
        self.filters.insert(content, Retained { summary, sequence });
    }

    fn fits(&self, bytes: usize) -> bool {
        bytes <= self.capacity && self.max_entries != 0
    }

    fn pressured(&self, bytes: usize) -> bool {
        self.bytes > self.capacity - bytes || self.filters.len() >= self.max_entries
    }
}
