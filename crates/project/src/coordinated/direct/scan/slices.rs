#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use super::Content;

const GRAM_BYTES: usize = 3;
const ROWS: usize = 3_072;
pub(super) const SIGNATURE_WORDS: usize = ROWS / u64::BITS as usize;
const MAX_SLOTS: usize = 16_384;
const MAX_SATURATED: usize = 256;
const SLOT_WORDS: usize = MAX_SLOTS / u64::BITS as usize;
const SPARSE_SLOTS: usize = 64;
const MAX_PROBES: usize = 16;
const BUILD_BLOCK: usize = 4 * 1024;
const MAX_OCCUPIED_ROWS: usize = ROWS * 3 / 4;

pub(super) struct Index {
    identity: Arc<()>,
    state: Mutex<State>,
}

struct State {
    by_content: HashMap<Content, usize>,
    saturated: HashSet<Content>,
    saturation_order: VecDeque<Content>,
    slots: Vec<Slot>,
    rows: Box<[Row]>,
    capacity: usize,
    generation: u64,
    flushed: u64,
}

struct Slot {
    content: Content,
    signature: Box<[u64; SIGNATURE_WORDS]>,
    generation: u64,
}

pub(super) struct Query(Option<Snapshot>);

struct Snapshot {
    index: Arc<()>,
    generation: u64,
    evicted: u64,
    candidates: Box<[u64]>,
}

pub(super) struct Membership {
    index: Arc<()>,
    oldest: u64,
    newest: u64,
    words: Box<[(usize, u64)]>,
}

pub(super) enum MembershipCheck {
    Excluded,
    Possible,
    Evicted,
}

impl Membership {
    pub(super) fn check(&self, query: &Query) -> MembershipCheck {
        let Some(snapshot) = query.0.as_ref() else {
            return MembershipCheck::Possible;
        };
        if !Arc::ptr_eq(&self.index, &snapshot.index) || self.newest > snapshot.generation {
            return MembershipCheck::Possible;
        }
        if self.oldest <= snapshot.evicted {
            return MembershipCheck::Evicted;
        }
        if self
            .words
            .iter()
            .all(|&(word, mask)| snapshot.candidates[word] & mask == 0)
        {
            MembershipCheck::Excluded
        } else {
            MembershipCheck::Possible
        }
    }
}

impl Default for Index {
    fn default() -> Self {
        Self::new(MAX_SLOTS)
    }
}

impl Index {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            identity: Arc::new(()),
            state: Mutex::new(State {
                by_content: HashMap::new(),
                saturated: HashSet::new(),
                saturation_order: VecDeque::new(),
                slots: Vec::new(),
                rows: Box::default(),
                capacity,
                generation: 0,
                flushed: 0,
            }),
        }
    }

    pub(super) fn generation(&self) -> u64 {
        self.state.lock().expect("search slices lock").generation
    }

    pub(super) fn pending(
        &self,
        through: u64,
        mut visit: impl FnMut(Content, &[u64; SIGNATURE_WORDS]) -> bool,
    ) -> u64 {
        let state = self.state.lock().expect("search slices lock");
        let evicted = state.generation - state.slots.len() as u64;
        let mut cursor = state.flushed.max(evicted.min(through));
        while cursor < through {
            let slot = &state.slots[state.slot_after(cursor)];
            if !visit(slot.content, &slot.signature) {
                break;
            }
            cursor = slot.generation;
        }
        cursor
    }

    pub(super) fn mark_flushed(&self, through: u64) {
        self.state.lock().expect("search slices lock").flushed = through;
    }

    pub(super) fn restore(
        &mut self,
        content: Content,
        words: [u64; SIGNATURE_WORDS],
    ) -> Option<()> {
        let windows = content.size().checked_sub(GRAM_BYTES as u64 - 1)?;
        let occupied = words
            .iter()
            .map(|word| u64::from(word.count_ones()))
            .sum::<u64>();
        if occupied == 0 || occupied > windows.min(MAX_OCCUPIED_ROWS as u64) {
            return None;
        }
        let state = self.state.get_mut().expect("search slices lock");
        if let Some(&slot) = state.by_content.get(&content) {
            return (*state.slots[slot].signature == words).then_some(());
        }
        state.insert(content, Box::new(words));
        state.flushed = state.generation;
        Some(())
    }

    pub(super) fn query(&self, needle: &[u8]) -> Query {
        let windows = needle.windows(GRAM_BYTES);
        if windows.len() == 0 {
            return Query(None);
        }
        let mut probes = [0; MAX_PROBES];
        let mut count = 0;
        let step = windows.len().div_ceil(MAX_PROBES);
        for gram in windows.step_by(step) {
            let row =
                row((u32::from(gram[0]) << 16) | (u32::from(gram[1]) << 8) | u32::from(gram[2]));
            if !probes[..count].contains(&row) {
                probes[count] = row;
                count += 1;
            }
        }
        let state = self.state.lock().expect("search slices lock");
        if state.slots.is_empty() {
            return Query(None);
        }

        let rows = &state.rows;
        let probes = &mut probes[..count];
        probes.sort_unstable_by_key(|&row| rows[row].count());
        if rows[probes[0]].count() == state.slots.len() {
            return Query(None);
        }

        let words = state.slots.len().div_ceil(u64::BITS as usize);
        let mut candidates = vec![u64::MAX; words].into_boxed_slice();
        for &row in probes.iter() {
            rows[row].intersect(&mut candidates);
            if candidates.iter().all(|word| *word == 0) {
                break;
            }
        }
        Query(Some(Snapshot {
            index: self.identity.clone(),
            generation: state.generation,
            evicted: state.generation - state.slots.len() as u64,
            candidates,
        }))
    }

    pub(super) fn membership(&self, contents: &[Content]) -> Option<Membership> {
        let state = self.state.lock().expect("search slices lock");
        let mut words = [0u64; SLOT_WORDS];
        let mut oldest = u64::MAX;
        let mut newest = 0;
        for content in contents {
            if content.size() < GRAM_BYTES as u64 {
                continue;
            }
            let &slot = state.by_content.get(content)?;
            let generation = state.slots[slot].generation;
            oldest = oldest.min(generation);
            newest = newest.max(generation);
            words[word(slot)] |= bit(slot);
        }
        (newest != 0).then(|| Membership {
            index: self.identity.clone(),
            oldest,
            newest,
            words: words
                .into_iter()
                .enumerate()
                .filter(|&(_, mask)| mask != 0)
                .collect(),
        })
    }

    pub(super) fn excludes(&self, query: &Query, content: Content) -> bool {
        let Some(snapshot) = &query.0 else {
            return false;
        };
        if !Arc::ptr_eq(&self.identity, &snapshot.index) {
            return false;
        }
        let state = self.state.lock().expect("search slices lock");
        state.by_content.get(&content).is_some_and(|&slot| {
            state.slots[slot].generation <= snapshot.generation
                && snapshot.candidates[word(slot)] & bit(slot) == 0
        })
    }

    pub(super) fn builder(&self, content: Content) -> Option<Builder> {
        if content.size() < GRAM_BYTES as u64 {
            return None;
        }
        let state = self.state.lock().expect("search slices lock");
        (!state.by_content.contains_key(&content) && !state.saturated.contains(&content))
            .then(Builder::default)
    }

    pub(super) fn insert(&self, content: Content, signature: Signature) {
        if signature.bytes < GRAM_BYTES as u64 || signature.bytes != content.size() {
            return;
        }
        let mut state = self.state.lock().expect("search slices lock");
        if let Some(words) = signature.words {
            state.insert(content, words);
        } else if state.saturated.insert(content) {
            if state.saturation_order.len() == MAX_SATURATED {
                let oldest = state
                    .saturation_order
                    .pop_front()
                    .expect("search saturation log full");
                state.saturated.remove(&oldest);
            }
            state.saturation_order.push_back(content);
        }
    }
}

impl State {
    fn slot_after(&self, generation: u64) -> usize {
        (generation % self.capacity as u64) as usize
    }

    fn insert(&mut self, content: Content, signature: Box<[u64; SIGNATURE_WORDS]>) {
        if self.by_content.contains_key(&content) {
            return;
        }
        let Some(generation) = self.generation.checked_add(1) else {
            return;
        };
        let slot = self.slot_after(self.generation);
        if self.rows.is_empty() {
            self.rows = (0..ROWS).map(|_| Row::default()).collect();
        }
        let new = Slot {
            content,
            signature,
            generation,
        };
        if slot == self.slots.len() {
            self.slots.push(new);
        } else {
            let old = std::mem::replace(&mut self.slots[slot], new);
            self.by_content.remove(&old.content);
            occupied_rows(&old.signature, |row| self.rows[row].remove(slot));
        }
        occupied_rows(&self.slots[slot].signature, |row| {
            self.rows[row].insert(slot)
        });
        self.by_content.insert(content, slot);
        self.generation = generation;
    }
}

enum Row {
    Sparse(Vec<u16>),
    Dense { bits: Box<[u64]>, count: usize },
}

impl Default for Row {
    fn default() -> Self {
        Self::Sparse(Vec::new())
    }
}

impl Row {
    fn count(&self) -> usize {
        match self {
            Self::Sparse(slots) => slots.len(),
            Self::Dense { count, .. } => *count,
        }
    }

    fn insert(&mut self, slot: usize) {
        match self {
            Self::Sparse(slots) => {
                if slots.len() < SPARSE_SLOTS {
                    slots.push(slot as u16);
                    return;
                }
                let mut bits = vec![0; SLOT_WORDS].into_boxed_slice();
                for &slot in slots.iter() {
                    let slot = usize::from(slot);
                    bits[word(slot)] |= bit(slot);
                }
                bits[word(slot)] |= bit(slot);
                *self = Self::Dense {
                    bits,
                    count: SPARSE_SLOTS + 1,
                };
            }
            Self::Dense { bits, count } => {
                bits[word(slot)] |= bit(slot);
                *count += 1;
            }
        }
    }

    fn remove(&mut self, slot: usize) {
        match self {
            Self::Sparse(slots) => {
                let index = slots
                    .iter()
                    .position(|&member| usize::from(member) == slot)
                    .expect("search slice present");
                slots.swap_remove(index);
            }
            Self::Dense { bits, count } => {
                bits[word(slot)] &= !bit(slot);
                *count -= 1;
            }
        }
    }

    fn intersect(&self, candidates: &mut [u64]) {
        match self {
            Self::Sparse(slots) => {
                let mut retained = [0; SLOT_WORDS];
                for &slot in slots {
                    let slot = usize::from(slot);
                    retained[word(slot)] |= candidates[word(slot)] & bit(slot);
                }
                candidates.copy_from_slice(&retained[..candidates.len()]);
            }
            Self::Dense { bits, .. } => {
                for (candidate, seen) in candidates.iter_mut().zip(bits.iter()) {
                    *candidate &= seen;
                }
            }
        }
    }
}

pub(super) struct Signature {
    words: Option<Box<[u64; SIGNATURE_WORDS]>>,
    bytes: u64,
}

fn occupied_rows(words: &[u64; SIGNATURE_WORDS], mut visit: impl FnMut(usize)) {
    for (index, &word) in words.iter().enumerate() {
        let mut bits = word;
        while bits != 0 {
            visit(index * u64::BITS as usize + bits.trailing_zeros() as usize);
            bits &= bits - 1;
        }
    }
}

pub(super) struct Builder {
    words: Option<[u64; SIGNATURE_WORDS]>,
    gram: u32,
    needed: usize,
    bytes: u64,
}

impl Default for Builder {
    fn default() -> Self {
        Self {
            words: Some([0; SIGNATURE_WORDS]),
            gram: 0,
            needed: GRAM_BYTES - 1,
            bytes: 0,
        }
    }
}

impl Builder {
    pub(super) fn extend(&mut self, bytes: &[u8]) {
        self.bytes = self.bytes.saturating_add(bytes.len() as u64);
        let Some(words) = &mut self.words else {
            return;
        };
        let (prefix, bytes) = bytes.split_at(self.needed.min(bytes.len()));
        let mut gram = self.gram;
        for &byte in prefix {
            gram = (gram << 8) | u32::from(byte);
        }
        self.needed -= prefix.len();
        for block in bytes.chunks(BUILD_BLOCK) {
            for &byte in block {
                gram = (gram << 8) | u32::from(byte);
                let row = row(gram);
                words[word(row)] |= bit(row);
            }
            if self.bytes > (MAX_OCCUPIED_ROWS + GRAM_BYTES - 1) as u64
                && words
                    .iter()
                    .map(|word| word.count_ones() as usize)
                    .sum::<usize>()
                    > MAX_OCCUPIED_ROWS
            {
                self.words = None;
                return;
            }
        }
        self.gram = gram;
    }

    pub(super) fn finish(self) -> Signature {
        Signature {
            words: self.words.map(Box::new),
            bytes: self.bytes,
        }
    }
}

fn row(gram: u32) -> usize {
    let gram = gram & 0x00ff_ffff;
    let hash = (gram ^ (gram >> 11)).wrapping_mul(0x9e37_79b1);
    ((u64::from(hash) * ROWS as u64) >> u32::BITS) as usize
}

fn word(position: usize) -> usize {
    position / u64::BITS as usize
}

fn bit(position: usize) -> u64 {
    1 << (position % u64::BITS as usize)
}
