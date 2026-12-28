use std::io;
use std::sync::Arc;

pub use nessa_storage_core::project::*;

mod content;
mod workspace;

pub use content::{ReadView, chunks_blob, digest, local_blob, read_range, verify_span};
pub use workspace::Workspace;

pub trait Store: Send + Sync {
    fn latest(&self) -> io::Result<Snapshot>;
    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>>;
    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish>;
    fn read(&self, span: Span) -> io::Result<Arc<[u8]>>;

    /// Returns bytes verified against the span's length and digest.
    ///
    /// Stores may reuse an earlier verification for immutable cached bytes
    /// identified by the same span.
    fn read_verified(&self, span: Span) -> io::Result<Arc<[u8]>> {
        let data = self.read(span)?;
        verify_span(span, &data)?;
        Ok(data)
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
}

pub trait Journal: Send + Sync {
    fn load(&self) -> io::Result<Option<Pending>>;
    fn save(&self, pending: &Pending) -> io::Result<()>;
    fn clear(&self) -> io::Result<()>;
}
