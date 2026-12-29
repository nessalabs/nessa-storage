#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::{Blob, CHUNK_BYTES};

use super::super::MAX_NEEDLE_BYTES;
use super::matcher::Matcher;
use super::summary::{Builder as FilterBuilder, Probes, Summary};
use super::{Fault, MAX_IO};

const OVERLAP: usize = MAX_NEEDLE_BYTES - 1;
const SUMMARY_BYTES: usize = 16 * 1024 * 1024;
const BUILD_BYTES: usize = 16 * 1024 * 1024;
const BUFFER_BYTES: usize = CHUNK_BYTES + OVERLAP;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Leaf {
    digest: [u8; 32],
    length: usize,
}

impl From<&Blob> for Leaf {
    fn from(blob: &Blob) -> Self {
        Self {
            digest: blob.digest(),
            length: blob.size() as usize,
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct Key {
    leaf: Leaf,
    next: Option<Leaf>,
}

impl Key {
    fn at(parts: &[Blob], index: usize) -> Self {
        Self {
            leaf: Leaf::from(&parts[index]),
            next: parts.get(index + 1).map(Leaf::from),
        }
    }

    fn length(self, overlap: usize) -> usize {
        self.leaf.length + self.next.map_or(0, |next| next.length.min(overlap))
    }
}

const ENTRY_BYTES: usize = 2 * size_of::<Key>() + size_of::<Summary>();

#[derive(Default)]
pub(super) struct Index {
    retained: Mutex<Retained>,
    building: Arc<AtomicUsize>,
}

#[derive(Default)]
struct Retained {
    filters: HashMap<Key, Summary>,
    order: VecDeque<Key>,
    bytes: usize,
}

impl Index {
    pub(super) fn verify(
        &self,
        blob: &Blob,
        matcher: &Matcher<'_>,
        probes: &Probes,
        mut read: impl FnMut(u64, usize) -> Result<Vec<u8>, Fault>,
    ) -> Result<Option<bool>, Fault> {
        let Blob::Chunks { parts, .. } = blob else {
            return Ok(None);
        };
        let length = matcher.needle_len();
        if length == 0 || length > MAX_NEEDLE_BYTES {
            return Ok(None);
        }

        let Some(ranges) = self.ranges(parts, probes, length - 1) else {
            return Ok(None);
        };
        if ranges.is_empty() {
            return Ok(Some(false));
        }

        let mut found = false;
        for range in ranges {
            let mut matched = 0;
            let mut offset = range.start;
            while offset < range.end {
                let count = (range.end - offset).min(MAX_IO - offset % CHUNK_BYTES);
                let bytes = read(offset as u64, count)?;
                if bytes.len() != count {
                    return Err(Fault::Io);
                }
                if !found {
                    found = matcher.contains(&bytes, &mut matched);
                }
                offset += count;
            }
        }
        Ok(Some(found))
    }

    fn ranges(&self, parts: &[Blob], probes: &Probes, overlap: usize) -> Option<Vec<Range<usize>>> {
        let retained = self.retained.lock().expect("search leaf lock");
        if retained.filters.is_empty() {
            return None;
        }
        let mut ranges: Vec<Range<usize>> = Vec::new();
        let mut excluded = false;
        for index in 0..parts.len() {
            let key = Key::at(parts, index);
            if retained
                .filters
                .get(&key)
                .and_then(|summary| summary.decision(probes))
                == Some(false)
            {
                excluded = true;
                continue;
            }

            let start = index * CHUNK_BYTES;
            let end = start + key.length(overlap);
            if let Some(last) = ranges.last_mut()
                && start <= last.end
            {
                last.end = end;
            } else {
                ranges.push(start..end);
            }
        }
        excluded.then_some(ranges)
    }

    pub(super) fn builder(&self, blob: &Blob) -> Option<Builder> {
        let Blob::Chunks { parts, size, .. } = blob else {
            return None;
        };
        let retained = self.retained.try_lock().ok()?;
        let available = BUILD_BYTES - self.building.load(Ordering::Relaxed);
        if available <= BUFFER_BYTES {
            return None;
        }
        let mut bytes = BUFFER_BYTES;
        let mut planned = Vec::new();
        let mut keys = HashSet::new();
        for index in 0..parts.len() {
            let key = Key::at(parts, index);
            if retained.filters.contains_key(&key) || keys.contains(&key) {
                continue;
            }
            let cost = FilterBuilder::bytes_for(key.length(OVERLAP) as u64)
                + 2 * (size_of::<Planned>() + size_of::<Key>());
            if bytes + cost > available {
                break;
            }
            bytes += cost;
            keys.insert(key);
            planned.push(Planned {
                key,
                start: index * CHUNK_BYTES,
                summary: None,
            });
        }
        if planned.is_empty() {
            return None;
        }
        self.building.fetch_add(bytes, Ordering::Relaxed);
        drop(retained);

        Some(Builder {
            planned,
            reservation: Reservation {
                building: self.building.clone(),
                bytes,
            },
            size: *size as usize,
            seen: 0,
            next: 0,
            buffer: Vec::with_capacity(BUFFER_BYTES),
        })
    }

    pub(super) fn insert(&self, built: Built) {
        let Built {
            planned,
            _reservation,
        } = built;
        let mut retained = self.retained.lock().expect("search leaf lock");
        for leaf in planned {
            let summary = leaf.summary.expect("complete leaf summary");
            retained.insert(leaf.key, summary);
        }
    }

    pub(super) fn ingest<'a>(
        &self,
        parts: &[Blob],
        changed: Range<usize>,
        mut bytes: impl FnMut(usize) -> Option<&'a [u8]>,
    ) {
        for index in changed {
            let key = Key::at(parts, index);
            {
                let Ok(retained) = self.retained.try_lock() else {
                    return;
                };
                if retained.filters.contains_key(&key) {
                    continue;
                }
            }
            let Some(data) = bytes(index) else {
                continue;
            };
            let overlap = key.next.map_or(0, |next| next.length.min(OVERLAP));
            let tail = if overlap == 0 {
                &[][..]
            } else {
                let Some(next) = bytes(index + 1) else {
                    continue;
                };
                &next[..overlap]
            };
            let mut builder = FilterBuilder::new(key.length(OVERLAP) as u64);
            builder.extend(data);
            builder.extend(tail);
            let Ok(mut retained) = self.retained.try_lock() else {
                return;
            };
            retained.insert(key, builder.finish());
        }
    }
}

impl Retained {
    fn insert(&mut self, key: Key, summary: Summary) {
        if self.filters.contains_key(&key) {
            return;
        }
        let bytes = summary.bytes() + ENTRY_BYTES;
        while self.bytes > SUMMARY_BYTES - bytes {
            let oldest = self.order.pop_front().expect("search leaf index full");
            let evicted = self.filters.remove(&oldest).expect("search leaf retained");
            self.bytes -= evicted.bytes() + ENTRY_BYTES;
        }
        self.bytes += bytes;
        self.order.push_back(key);
        self.filters.insert(key, summary);
    }
}

struct Reservation {
    building: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.building.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct Planned {
    key: Key,
    start: usize,
    summary: Option<Summary>,
}

pub(super) struct Builder {
    planned: Vec<Planned>,
    buffer: Vec<u8>,
    reservation: Reservation,
    size: usize,
    seen: usize,
    next: usize,
}

impl Builder {
    pub(super) fn extend(&mut self, bytes: &[u8]) {
        let start = self.seen;
        self.seen = self.seen.saturating_add(bytes.len());
        if self.seen > self.size {
            return;
        }

        while let Some(leaf) = self.planned.get_mut(self.next) {
            let length = leaf.key.length(OVERLAP);
            let available = self.seen.saturating_sub(leaf.start).min(length);
            if available > self.buffer.len() {
                let offset = leaf.start + self.buffer.len() - start;
                let count = available - self.buffer.len();
                self.buffer
                    .extend_from_slice(&bytes[offset..offset + count]);
            }
            if self.buffer.len() != length {
                break;
            }

            let mut builder = FilterBuilder::new(length as u64);
            builder.extend(&self.buffer);
            leaf.summary = Some(builder.finish());
            let own = leaf.key.leaf.length;
            let end = leaf.start + own;
            self.next += 1;
            if self
                .planned
                .get(self.next)
                .is_some_and(|next| next.start == end)
            {
                self.buffer.copy_within(own.., 0);
                self.buffer.truncate(length - own);
            } else {
                self.buffer.clear();
            }
        }
    }

    pub(super) fn finish(self) -> Built {
        Built {
            planned: if self.seen == self.size && self.next == self.planned.len() {
                self.planned
            } else {
                Vec::new()
            },
            _reservation: self.reservation,
        }
    }
}

pub(super) struct Built {
    planned: Vec<Planned>,
    _reservation: Reservation,
}
