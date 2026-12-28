use std::io;
use std::sync::Arc;

use sha2::{Digest, Sha256};

pub use nessa_storage_core::project::*;

pub fn local_blob(data: Vec<u8>) -> Blob {
    let digest = digest(&data);
    Blob::Local {
        data: data.into(),
        digest,
    }
}

pub fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

pub trait Store: Send + Sync {
    fn latest(&self) -> io::Result<Snapshot>;
    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>>;
    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish>;
    fn read(&self, span: Span) -> io::Result<Arc<[u8]>>;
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

mod workspace;
pub use workspace::Workspace;
