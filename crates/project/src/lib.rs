use std::io;
use std::sync::Arc;

pub use nessa_storage_core::project::*;

mod content;
pub mod coordinated;
mod view;
mod workspace;

pub use content::{ReadView, chunks_blob, digest, local_blob, read_range, verify_span};
pub use view::{IndexPin, IndexPublish, ProjectIndex, ProjectRoot, ProjectView};
pub use workspace::{PublishedView, Workspace};

/// Controls prefetch for a verified batch of spans.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
    /// Allow the store to fetch nearby payload for subsequent reads.
    Adaptive,
    /// Fetch only demanded payload spans.
    Exact,
}

pub trait Store: Send + Sync {
    fn claim(&self, _owner_id: Option<[u8; 32]>) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "project store does not support writable mount claims",
        ))
    }

    fn latest(&self) -> io::Result<Snapshot>;
    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>>;
    /// Opens the specified revision, or the latest root when omitted.
    /// An empty store has an empty latest root and no numbered revisions.
    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        match revision {
            Some(revision) => self
                .revision(revision)
                .map(|root| root.map(ProjectRoot::Flat)),
            None => self.latest().map(|root| Some(ProjectRoot::Flat(root))),
        }
    }

    /// Conditionally publishes a complete candidate and returns its pinned root.
    fn publish_root(self: Arc<Self>, candidate: &Snapshot) -> io::Result<IndexPublish> {
        match self.publish(candidate)? {
            Publish::Created(snapshot) => Ok(IndexPublish::Created(ProjectRoot::Flat(snapshot))),
            Publish::Occupied => Ok(IndexPublish::Occupied),
        }
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish>;
    fn read(&self, span: Span) -> io::Result<Arc<[u8]>>;

    /// Indicates whether overlapping two reads preserves the store's read locality.
    fn independent_reads(&self, _left: Span, _right: Span) -> bool {
        true
    }

    /// Returns bytes verified against the span's length and digest.
    ///
    /// Stores may reuse an earlier verification for immutable cached bytes
    /// identified by the same span.
    fn read_verified(&self, span: Span) -> io::Result<Arc<[u8]>> {
        let data = self.read(span)?;
        verify_span(span, &data)?;
        Ok(data)
    }

    /// Returns verified leaves in the same order as the requested spans.
    fn read_verified_batch(&self, spans: &[Span], _mode: ReadMode) -> io::Result<Vec<Arc<[u8]>>> {
        spans.iter().map(|span| self.read_verified(*span)).collect()
    }

    /// Estimates a read mode for a search demand without performing storage I/O.
    ///
    /// Following spans are potential reads in scan order after excluding cached
    /// decisions. A complete sample reaches the end of the search scope.
    /// Returning no estimate preserves the caller's ordinary planning policy.
    fn estimate_search_read(
        &self,
        _span: Span,
        _following: &[Span],
        _complete: bool,
    ) -> Option<ReadMode> {
        None
    }

    /// Indicates whether the search demands can share a fetch based on span geometry alone.
    fn can_merge_search(&self, _spans: &[Span]) -> bool {
        false
    }

    /// Returns verified search leaves in input order, allowing bounded interior overfetch.
    fn read_search_batch(&self, spans: &[Span]) -> io::Result<Vec<Arc<[u8]>>> {
        self.read_verified_batch(spans, ReadMode::Exact)
    }
}

pub enum Publish {
    Created(Snapshot),
    Occupied,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Pending {
    pub base: Snapshot,
    pub local: Tree,
    pub attempt: Option<Snapshot>,
    /// The exact pinned root fingerprint when the trees are projections.
    pub sparse_base: Option<[u8; 32]>,
}

pub const MAX_SEARCH_BATCH: usize = 1024 * 1024;

pub trait SearchIndex: Send + Sync {
    fn visit(&self, receiver: &mut dyn FnMut(&[u8])) -> io::Result<()>;
    fn append(&self, payload: &[u8]) -> io::Result<()>;
}

pub trait Journal: Send + Sync {
    fn load(&self) -> io::Result<Option<Pending>>;
    fn save(&self, pending: &Pending) -> io::Result<()>;
    fn clear(&self) -> io::Result<()>;

    fn search_index(&self) -> Option<&dyn SearchIndex> {
        None
    }
}
