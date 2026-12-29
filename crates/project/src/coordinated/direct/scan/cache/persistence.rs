#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{MAX_FILE_BYTES, MAX_SEARCH_BATCH, SearchIndex};

use super::exact::{CAPACITY, Decisions, Literal};
use super::{Builder, Content, Fault, SearchCache, Summaries, Summary, slices};

const UNPACKED_VERSION: u8 = 1;
const PACKED_VERSION: u8 = 2;
const VERSION: u8 = 3;
const DIGEST_BYTES: usize = 32;
const SIZE_BYTES: usize = size_of::<u64>();
const KEY_BYTES: usize = DIGEST_BYTES + SIZE_BYTES + 1;
const ROW_BYTES: usize = KEY_BYTES + 1;
const SIGNATURE_BYTES: usize = slices::SIGNATURE_WORDS * SIZE_BYTES;
const SUMMARY: u8 = 0;
const SIGNATURE: u8 = 1;
const EXACT: u8 = 2;
const EXACT_BYTES: usize = DIGEST_BYTES + 1;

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
        let mut slices = slices::Index::default();
        let mut exact = Decisions::default();
        if let Some(index) = index {
            exact = Decisions::new(CAPACITY);
            let mut valid = true;
            let result = index.visit(&mut |payload| {
                if valid {
                    valid =
                        restore_batch(&mut summaries, &mut slices, &mut exact, payload).is_some();
                }
            });
            if result.is_err() || !valid {
                summaries = Summaries::default();
                slices = slices::Index::default();
                exact = Decisions::new(CAPACITY);
            }
            summaries.dirty.enabled = true;
        }
        Self {
            summaries: Mutex::new(summaries),
            exact: Mutex::new(exact),
            slices,
            ..Self::default()
        }
    }

    pub(crate) fn flush(
        &self,
        index: Option<&dyn SearchIndex>,
        progress: impl FnMut() -> Result<(), Fault>,
    ) -> Result<(), Fault> {
        self.flush_batches(index, progress, false)
    }

    pub(crate) fn flush_pending(&self, index: Option<&dyn SearchIndex>) {
        let _ = self.flush_batches(index, || Ok(()), true);
    }

    fn flush_batches(
        &self,
        index: Option<&dyn SearchIndex>,
        mut progress: impl FnMut() -> Result<(), Fault>,
        background: bool,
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
        if background && self.background_append_failed.load(Ordering::Relaxed) {
            return Ok(());
        }
        let latest = self
            .summaries
            .lock()
            .expect("search summaries lock")
            .dirty
            .latest;
        let slice_generation = self.slices.generation();
        let exact_generation = self.exact.lock().expect("exact decision lock").generation();
        let mut batch = Vec::new();
        let limit = if background { 1 } else { usize::MAX };
        for _ in 0..limit {
            self.summaries
                .lock()
                .expect("search summaries lock")
                .encode(latest, &mut batch);
            let through = self.slices.pending(slice_generation, |content, words| {
                if !append_key(&mut batch, content, SIGNATURE, SIGNATURE_BYTES) {
                    return false;
                }
                for word in words {
                    batch.extend_from_slice(&word.to_le_bytes());
                }
                true
            });
            let exact_through = self.exact.lock().expect("exact decision lock").pending(
                exact_generation,
                |literal, content, found| {
                    if !append_key(&mut batch, content, EXACT, EXACT_BYTES) {
                        return false;
                    }
                    batch.extend_from_slice(&literal.0);
                    batch.push(u8::from(found));
                    true
                },
            );
            if !batch.is_empty() && index.append(&batch).is_err() {
                self.background_append_failed.store(true, Ordering::Relaxed);
                return Ok(());
            }
            self.slices.mark_flushed(through);
            self.exact
                .lock()
                .expect("exact decision lock")
                .mark_flushed(exact_through);
            if batch.is_empty() {
                return Ok(());
            }
            progress()?;
            batch.clear();
        }
        Ok(())
    }
}

impl Summaries {
    fn encode(&mut self, latest: u64, batch: &mut Vec<u8>) {
        while let Some((&sequence, content)) = self.dirty.keys.first_key_value() {
            if sequence > latest
                || !append_key(
                    batch,
                    *content,
                    SUMMARY,
                    Summary::packed_bytes_for(content.size),
                )
            {
                break;
            }
            let summary = &self.filters[content].summary;
            for word in summary.packed_words(content.size) {
                batch.extend_from_slice(&word.to_le_bytes());
            }
            self.dirty.keys.pop_first();
        }
    }
}

fn append_key(batch: &mut Vec<u8>, content: Content, tag: u8, bytes: usize) -> bool {
    if batch.len() + usize::from(batch.is_empty()) + ROW_BYTES + bytes > MAX_SEARCH_BATCH {
        return false;
    }
    if batch.is_empty() {
        batch.reserve_exact(MAX_SEARCH_BATCH);
        batch.push(VERSION);
    }
    batch.extend_from_slice(&content.digest);
    batch.extend_from_slice(&content.size.to_le_bytes());
    batch.push(u8::from(content.chunked));
    batch.push(tag);
    true
}

fn restore_batch(
    summaries: &mut Summaries,
    slices: &mut slices::Index,
    exact: &mut Decisions,
    payload: &[u8],
) -> Option<()> {
    let (&version, mut rows) = payload.split_first()?;
    if rows.is_empty() || payload.len() > MAX_SEARCH_BATCH {
        return None;
    }
    match version {
        UNPACKED_VERSION | PACKED_VERSION => return Some(()),
        VERSION => {}
        _ => return None,
    }
    while !rows.is_empty() {
        let (content, tag, rest) = row_key(rows)?;
        match tag {
            SUMMARY => {
                let (data, tail) =
                    rest.split_at_checked(Summary::packed_bytes_for(content.size))?;
                if summaries.fits(Builder::bytes_for(content.size)) {
                    let (words, []) = data.as_chunks::<SIZE_BYTES>() else {
                        return None;
                    };
                    let packed = words.iter().copied().map(u64::from_le_bytes);
                    summaries.insert(content, Summary::restore_packed(content.size, packed)?);
                }
                rows = tail;
            }
            SIGNATURE => {
                let (data, tail) = rest.split_at_checked(SIGNATURE_BYTES)?;
                let (words, []) = data.as_chunks::<SIZE_BYTES>() else {
                    return None;
                };
                let words: &[[u8; SIZE_BYTES]; slices::SIGNATURE_WORDS] = words.try_into().ok()?;
                slices.restore(content, words.map(u64::from_le_bytes))?;
                rows = tail;
            }
            EXACT => {
                let (data, tail) = rest.split_at_checked(EXACT_BYTES)?;
                let literal = Literal(data[..DIGEST_BYTES].try_into().ok()?);
                let found = match data[DIGEST_BYTES] {
                    0 => false,
                    1 => true,
                    _ => return None,
                };
                exact.restore(literal, content, found)?;
                rows = tail;
            }
            _ => return None,
        }
    }
    Some(())
}

fn row_key(bytes: &[u8]) -> Option<(Content, u8, &[u8])> {
    let (key, rest) = bytes.split_at_checked(ROW_BYTES)?;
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
    Some((
        Content {
            digest,
            size,
            chunked,
        },
        key[KEY_BYTES],
        rest,
    ))
}
