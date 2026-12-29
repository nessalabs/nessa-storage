use std::sync::atomic::{AtomicBool, Ordering};

use crate::{Blob, CHUNK_BYTES, digest};

use super::{Builder, Content, SearchCache};

struct Ingesting<'a>(&'a AtomicBool);

impl Drop for Ingesting<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct Write<'a> {
    offset: usize,
    data: &'a [u8],
}

impl<'a> Write<'a> {
    fn bytes(&self, part: &'a Blob, start: usize) -> Option<&'a [u8]> {
        let len = part.size() as usize;
        let data = start
            .checked_sub(self.offset)
            .and_then(|start| self.data.get(start..start + len))
            .or(match part {
                Blob::Local { data, .. } => Some(data.as_ref()),
                _ => None,
            })?;
        (digest(data) == part.digest()).then_some(data)
    }
}

impl SearchCache {
    pub(crate) fn ingest(&self, blob: &Blob, offset: u64, data: &[u8]) {
        if data.is_empty()
            || self
                .ingesting
                .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_err()
        {
            return;
        }
        let _ingesting = Ingesting(&self.ingesting);
        let offset = offset as usize;
        let write = Write { offset, data };
        if (offset == 0 && data.len() as u64 == blob.size())
            || (matches!(blob, Blob::Local { .. }) && blob.size() <= CHUNK_BYTES as u64)
        {
            self.ingest_content(blob, &write);
        }
        if let Blob::Chunks { parts, .. } = blob {
            let first = (offset / CHUNK_BYTES).saturating_sub(1);
            let through = (offset + data.len()).div_ceil(CHUNK_BYTES);
            self.leaves.ingest(parts, first..through, |index| {
                write.bytes(&parts[index], index * CHUNK_BYTES)
            });
        }
    }

    fn ingest_content<'a>(&self, blob: &'a Blob, write: &Write<'a>) {
        let Ok(content) = Content::new(blob) else {
            return;
        };
        let build_summary = {
            let Ok(mut summaries) = self.summaries.try_lock() else {
                return;
            };
            !summaries.filters.contains_key(&content) && summaries.admit_summary(&content)
        };
        let mut summary = build_summary.then(|| Builder::new(content.size()));
        let mut signature = self.slices.builder(content);
        if summary.is_none() && signature.is_none() {
            return;
        }
        let mut start = 0;
        for part in blob.parts() {
            let Some(bytes) = write.bytes(part, start) else {
                return;
            };
            if let Some(summary) = &mut summary {
                summary.extend(bytes);
            }
            if let Some(signature) = &mut signature {
                signature.extend(bytes);
            }
            start += bytes.len();
        }
        if start as u64 != content.size() {
            return;
        }
        if let Some(summary) = summary {
            self.summarize(content, summary.finish());
        }
        if let Some(signature) = signature {
            self.slices.insert(content, signature.finish());
        }
    }
}
