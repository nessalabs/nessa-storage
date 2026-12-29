use std::fs::File;
use std::io::{self, Read, Write};

use nessa_storage_project::{MAX_SEARCH_BATCH, digest};

use crate::invalid;

const MAGIC: &[u8; 8] = b"NSSASIX1";
const CHECKSUM_BYTES: usize = 32;
pub(super) const FRAME_BYTES: u64 = (size_of::<u32>() + CHECKSUM_BYTES) as u64;
pub(super) const MAX_INDEX_BYTES: u64 = 96 * 1024 * 1024;

pub(super) struct Header([u8; MAGIC.len() + CHECKSUM_BYTES]);

impl Header {
    pub(super) const BYTES: u64 = (MAGIC.len() + CHECKSUM_BYTES) as u64;

    pub(super) fn new(journal: &str, id: &[u8; 32]) -> Self {
        let mut bytes = [0; Self::BYTES as usize];
        bytes[..MAGIC.len()].copy_from_slice(MAGIC);
        bytes[MAGIC.len()..].copy_from_slice(&checksum(id, journal.as_bytes()));
        Self(bytes)
    }

    pub(super) fn bytes(&self) -> &[u8] {
        &self.0
    }

    pub(super) fn visit(
        &self,
        file: &mut File,
        length: u64,
        receiver: &mut dyn FnMut(&[u8]),
    ) -> io::Result<()> {
        if !(Self::BYTES..=MAX_INDEX_BYTES).contains(&length) {
            return Err(invalid("invalid search index length"));
        }
        let mut header = [0; Self::BYTES as usize];
        file.read_exact(&mut header)?;
        if header != self.0 {
            return Err(invalid("search index format or identity mismatch"));
        }
        let mut remaining = length - Self::BYTES;
        let mut payload = Vec::new();
        while remaining > 0 {
            if remaining < FRAME_BYTES {
                return Err(invalid("incomplete search index batch"));
            }
            let mut size = [0; size_of::<u32>()];
            file.read_exact(&mut size)?;
            let size = u32::from_le_bytes(size) as usize;
            if size == 0 || size > MAX_SEARCH_BATCH || size as u64 > remaining - FRAME_BYTES {
                return Err(invalid("invalid search index batch length"));
            }

            payload.resize(size, 0);
            file.read_exact(&mut payload)?;
            let mut expected = [0; CHECKSUM_BYTES];
            file.read_exact(&mut expected)?;
            if expected != self.frame_checksum(&payload) {
                return Err(invalid("search index batch checksum mismatch"));
            }
            receiver(&payload);
            remaining -= FRAME_BYTES + size as u64;
        }
        Ok(())
    }

    pub(super) fn append(&self, file: &mut File, payload: &[u8]) -> io::Result<()> {
        let checksum = self.frame_checksum(payload);
        file.write_all(&(payload.len() as u32).to_le_bytes())?;
        file.write_all(payload)?;
        file.write_all(&checksum)
    }

    fn frame_checksum(&self, payload: &[u8]) -> [u8; CHECKSUM_BYTES] {
        let binding = self.0[MAGIC.len()..]
            .try_into()
            .expect("search index header has a fixed-size binding");
        checksum(binding, payload)
    }
}

fn checksum(binding: &[u8; CHECKSUM_BYTES], payload: &[u8]) -> [u8; CHECKSUM_BYTES] {
    let mut data = [0; 2 * CHECKSUM_BYTES];
    data[..CHECKSUM_BYTES].copy_from_slice(binding);
    data[CHECKSUM_BYTES..].copy_from_slice(&digest(payload));
    digest(&data)
}
