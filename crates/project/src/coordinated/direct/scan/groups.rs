#[cfg(test)]
mod tests;

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::view::WeakProjectView;
use crate::{MAX_PATH_BYTES, ProjectView};

use super::Content;
use super::slices::{self, MembershipCheck};
use super::summary::{GRAM_BYTES, gram_bits, gram_hash, roll};

const MAX_GROUPS: usize = 128;
const MAX_KEY_BYTES: usize = MAX_PATH_BYTES + 1;
const MIN_WORDS: usize = 256;
const MAX_WORDS: usize = 32 * 1024;
const MAX_TRAIN_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PROBES: usize = 16;
const BUILD_BLOCK: usize = 4 * 1024;
pub(super) const MIN_FILES: usize = 8;

#[derive(Default)]
pub(super) struct Index {
    state: Mutex<State>,
    training: AtomicBool,
}

#[derive(Default)]
struct State {
    view: Option<WeakProjectView>,
    scopes: HashMap<Arc<str>, HashMap<Arc<str>, Group>>,
    order: VecDeque<(Arc<str>, Arc<str>)>,
}

struct Group {
    next: Option<String>,
    words: Option<Box<[u64]>>,
    members: Option<Arc<slices::Membership>>,
}

pub(super) enum Lookup {
    Missing,
    Possible,
    Excluded(Option<String>),
}

impl Index {
    pub(super) fn lookup<'a>(
        &self,
        view: &ProjectView,
        prefix: &str,
        start: &str,
        query: &Query,
        slices: impl FnOnce() -> &'a slices::Query,
    ) -> Lookup {
        let state = self.state.lock().expect("search groups lock");
        if !state.matches(view) {
            return Lookup::Missing;
        }
        let Some(group) = state
            .scopes
            .get(prefix)
            .and_then(|scopes| scopes.get(start))
        else {
            return Lookup::Missing;
        };
        if group
            .words
            .as_ref()
            .is_some_and(|words| query.excludes(words))
        {
            return Lookup::Excluded(group.next.clone());
        }
        let Some(members) = group.members.clone() else {
            return Lookup::Possible;
        };
        let next = group.next.clone();
        drop(state);
        match members.check(slices()) {
            MembershipCheck::Excluded => Lookup::Excluded(next),
            MembershipCheck::Possible => Lookup::Possible,
            MembershipCheck::Evicted => Lookup::Missing,
        }
    }

    pub(super) fn train(&self, estimated_bytes: u64) -> Option<Training<'_>> {
        self.training
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()?;
        Some(Training {
            index: self,
            window: Arc::new(Mutex::new(Some(Window::new(estimated_bytes)))),
            contents: RefCell::default(),
        })
    }
}

impl State {
    fn matches(&self, view: &ProjectView) -> bool {
        self.view
            .as_ref()
            .is_some_and(|pinned| pinned.matches(view))
    }

    fn insert(&mut self, view: &ProjectView, prefix: &str, start: &str, mut group: Group) {
        if prefix.len() > MAX_KEY_BYTES
            || start.len() > MAX_KEY_BYTES
            || group
                .next
                .as_ref()
                .is_some_and(|next| next.len() > MAX_KEY_BYTES)
        {
            return;
        }
        if !self.matches(view) {
            *self = Self {
                view: Some(view.downgrade()),
                ..Self::default()
            };
        }
        if let Some(retained) = self
            .scopes
            .get_mut(prefix)
            .and_then(|groups| groups.get_mut(start))
        {
            if group.words.is_none() {
                group.words = retained.words.take();
            }
            if group.members.is_none() {
                group.members = retained.members.take();
            }
            *retained = group;
            return;
        }
        if self.order.len() == MAX_GROUPS {
            let (prefix, start) = self.order.pop_front().expect("search groups full");
            let groups = self.scopes.get_mut(&prefix).expect("search scope present");
            groups.remove(&start);
            if groups.is_empty() {
                self.scopes.remove(&prefix);
            }
        }
        let prefix = Arc::<str>::from(prefix);
        let start = Arc::<str>::from(start);
        self.order.push_back((prefix.clone(), start.clone()));
        self.scopes.entry(prefix).or_default().insert(start, group);
    }
}

pub(super) struct Query {
    hashes: Vec<u64>,
}

impl Query {
    pub(super) fn new(needle: &[u8]) -> Self {
        let grams = needle.windows(GRAM_BYTES);
        let step = grams.len().div_ceil(MAX_PROBES).max(1);
        Self {
            hashes: grams
                .step_by(step)
                .map(|bytes| gram_hash(bytes.iter().fold(0, |gram, &byte| roll(gram, byte))))
                .collect(),
        }
    }

    fn excludes(&self, words: &[u64]) -> bool {
        self.hashes.iter().any(|&hash| {
            let (word, mask) = probe(hash, words.len());
            words[word] & mask != mask
        })
    }
}

pub(super) struct Training<'a> {
    index: &'a Index,
    window: Arc<Mutex<Option<Window>>>,
    contents: RefCell<Vec<Content>>,
}

impl Training<'_> {
    pub(super) fn record(&self, content: Content) {
        self.contents.borrow_mut().push(content);
    }

    pub(super) fn require(&self, content: Content) {
        if content.size() != 0 {
            let mut state = self.window.lock().expect("search group training lock");
            if state
                .as_ref()
                .is_some_and(|window| !window.verified.contains(&content))
            {
                *state = None;
            }
        }
    }

    pub(super) fn file(&self, content: Content) -> Option<File> {
        let mut state = self.window.lock().expect("search group training lock");
        let window = state.as_mut()?;
        let size = content.size();
        if size == 0 || window.verified.contains(&content) {
            return None;
        }
        if size > MAX_TRAIN_BYTES - window.bytes {
            *state = None;
            return None;
        }
        window.bytes += size;
        window.pending += 1;
        Some(File(self.window.clone()))
    }

    pub(super) fn publish(
        self,
        view: &ProjectView,
        prefix: &str,
        start: &str,
        next: Option<String>,
        slices: &slices::Index,
    ) {
        let words = self
            .window
            .lock()
            .expect("search group training lock")
            .take()
            .filter(|window| window.pending == 0)
            .map(|window| window.words);
        let members = slices.membership(&self.contents.borrow()).map(Arc::new);
        if words.is_some() || members.is_some() {
            self.index.state.lock().expect("search groups lock").insert(
                view,
                prefix,
                start,
                Group {
                    next,
                    words,
                    members,
                },
            );
        }
    }
}

impl Drop for Training<'_> {
    fn drop(&mut self) {
        self.window
            .lock()
            .expect("search group training lock")
            .take();
        self.index.training.store(false, Ordering::Release);
    }
}

struct Window {
    words: Box<[u64]>,
    occupied: usize,
    bytes: u64,
    pending: usize,
    verified: HashSet<Content>,
}

impl Window {
    fn new(estimated_bytes: u64) -> Self {
        let words = estimated_bytes
            .div_ceil(4)
            .clamp(MIN_WORDS as u64, MAX_WORDS as u64);
        Self {
            words: vec![0; (words as usize).next_power_of_two()].into_boxed_slice(),
            occupied: 0,
            bytes: 0,
            pending: 0,
            verified: HashSet::new(),
        }
    }
}

pub(super) struct File(Arc<Mutex<Option<Window>>>);

impl File {
    pub(super) fn builder(self, content: Content) -> Builder {
        Builder {
            window: self.0,
            content,
            gram: 0,
            remaining: GRAM_BYTES - 1,
            bytes: 0,
        }
    }

    pub(super) fn abandon(self) {
        *self.0.lock().expect("search group training lock") = None;
    }
}

pub(super) struct Builder {
    window: Arc<Mutex<Option<Window>>>,
    content: Content,
    gram: u64,
    remaining: usize,
    bytes: u64,
}

impl Builder {
    pub(super) fn extend(&mut self, bytes: &[u8]) {
        self.bytes += bytes.len() as u64;
        for block in bytes.chunks(BUILD_BLOCK) {
            let mut state = self.window.lock().expect("search group training lock");
            let Some(window) = state.as_mut() else {
                return;
            };
            let (prefix, grams) = block.split_at(self.remaining.min(block.len()));
            for &byte in prefix {
                self.gram = roll(self.gram, byte);
            }
            self.remaining -= prefix.len();
            for &byte in grams {
                self.gram = roll(self.gram, byte);
                let (word, mask) = probe(gram_hash(self.gram), window.words.len());
                let present = &mut window.words[word];
                let added = mask & !*present;
                *present |= mask;
                window.occupied += added.count_ones() as usize;
            }
            if window.occupied > window.words.len() * 32 {
                *state = None;
            }
        }
    }

    pub(super) fn finish(self) {
        let mut state = self.window.lock().expect("search group training lock");
        if self.bytes != self.content.size() {
            *state = None;
        } else if let Some(window) = state.as_mut() {
            window.verified.insert(self.content);
            window.pending -= 1;
        }
    }
}

fn probe(hash: u64, words: usize) -> (usize, u64) {
    (hash as usize & (words - 1), gram_bits(hash))
}
