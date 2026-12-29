#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{MAX_FILE_BYTES, MAX_SEARCH_BATCH, SearchIndex};

use super::{Builder, Content, Fault, SearchCache, Summaries, Summary};

const UNPACKED_VERSION: u8 = 1;
const VERSION: u8 = 2;
const DIGEST_BYTES: usize = 32;
const SIZE_BYTES: usize = size_of::<u64>();
const KEY_BYTES: usize = DIGEST_BYTES + SIZE_BYTES + 1;

#[derive(Default)]
pub(super) struct Dirty {
    enabled: bool,
    latest: u64,
    keys: BTreeMap<u64, Content>,
}

impl Dirty {
    pub(super) fn record(&mut self, content: Content) -> Option<u64> {
        if !self.enabled {
            return None;
        }
        self.latest += 1;
        self.keys.insert(self.latest, content);
        Some(self.latest)
    }

    pub(super) fn remove(&mut self, sequence: Option<u64>) {
        if let Some(sequence) = sequence {
            self.keys.remove(&sequence);
        }
    }
}

struct Flushing<'a>(&'a AtomicBool);

impl Drop for Flushing<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl SearchCache {
    pub(crate) fn restore(index: Option<&dyn SearchIndex>) -> Self {
        let mut summaries = Summaries::default();
        if let Some(index) = index {
            let mut valid = true;
            let result = index.visit(&mut |payload| {
                if valid {
                    valid = restore_batch(&mut summaries, payload).is_some();
                }
            });
            if result.is_err() || !valid {
                summaries = Summaries::default();
            }
            summaries.dirty.enabled = true;
        }
        Self {
            summaries: Mutex::new(summaries),
            ..Self::default()
        }
    }

    pub(crate) fn flush(
        &self,
        index: Option<&dyn SearchIndex>,
        mut progress: impl FnMut() -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        let Some(index) = index else {
            return Ok(());
        };
        if self
            .flushing
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return Ok(());
        }
        let _flushing = Flushing(&self.flushing);
        let latest = self
            .summaries
            .lock()
            .expect("search summaries lock")
            .dirty
            .latest;
        let mut batch = Vec::new();
        loop {
            self.summaries
                .lock()
                .expect("search summaries lock")
                .encode(latest, &mut batch);
            if batch.is_empty() || index.append(&batch).is_err() {
                return Ok(());
            }
            progress()?;
            batch.clear();
        }
    }
}

impl Summaries {
    fn encode(&mut self, latest: u64, batch: &mut Vec<u8>) {
        while let Some((&sequence, content)) = self.dirty.keys.first_key_value() {
            let packed_bytes = Summary::packed_bytes_for(content.size);
            let header = usize::from(batch.is_empty());
            if sequence > latest
                || batch.len() + header + KEY_BYTES + packed_bytes > MAX_SEARCH_BATCH
            {
                break;
            }
            if batch.is_empty() {
                batch.reserve_exact(MAX_SEARCH_BATCH);
                batch.push(VERSION);
            }
            batch.extend_from_slice(&content.digest);
            batch.extend_from_slice(&content.size.to_le_bytes());
            batch.push(u8::from(content.chunked));
            let summary = &self.filters[content].summary;
            for word in summary.packed_words(content.size) {
                batch.extend_from_slice(&word.to_le_bytes());
            }
            self.dirty.keys.pop_first();
        }
    }
}

fn restore_batch(summaries: &mut Summaries, payload: &[u8]) -> Option<()> {
    let (&version, mut rows) = payload.split_first()?;
    if rows.is_empty() || payload.len() > MAX_SEARCH_BATCH {
        return None;
    }
    match version {
        UNPACKED_VERSION => return Some(()),
        VERSION => {}
        _ => return None,
    }
    while !rows.is_empty() {
        let (content, data, tail) = row(rows)?;
        if summaries.fits(Builder::bytes_for(content.size)) {
            let (words, []) = data.as_chunks::<{ size_of::<u64>() }>() else {
                return None;
            };
            let packed = words.iter().copied().map(u64::from_le_bytes);
            summaries.insert(content, Summary::restore_packed(content.size, packed)?);
        }
        rows = tail;
    }
    Some(())
}

fn row(bytes: &[u8]) -> Option<(Content, &[u8], &[u8])> {
    let (key, rest) = bytes.split_at_checked(KEY_BYTES)?;
    let digest = key[..DIGEST_BYTES].try_into().ok()?;
    let size = u64::from_le_bytes(
        key[DIGEST_BYTES..DIGEST_BYTES + SIZE_BYTES]
            .try_into()
            .ok()?,
    );
    if size > MAX_FILE_BYTES as u64 {
        return None;
    }
    let chunked = match key[KEY_BYTES - 1] {
        0 => false,
        1 => true,
        _ => return None,
    };
    let (words, tail) = rest.split_at_checked(Summary::packed_bytes_for(size))?;
    Some((
        Content {
            digest,
            size,
            chunked,
        },
        words,
        tail,
    ))
}
