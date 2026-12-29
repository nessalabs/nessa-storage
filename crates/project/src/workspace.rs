use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use crate::{
    Blob, Entry, IndexPublish, Journal, MAX_ENTRIES, Pending, ProjectError, ProjectIndex,
    ProjectRoot, ProjectView, SearchIndex, Snapshot, Span, Store, Tree, TreeUsage, local_blob,
    merge_file, read_range, sparse_file_update, validate_author, validate_path, validate_tree,
};
use crate::{IndexPin, MAX_PAGED_ENTRIES, MergeError, merge_file_with_occupancy};

mod exclusive;
mod pins;
mod projection;

use pins::Pins;
use projection::{matches_flat, rebase};

const MAX_PUBLICATION_COLLISIONS: usize = 4;

pub struct Workspace {
    pub(super) store: Arc<dyn Store>,
    journal: Arc<dyn Journal>,
    journal_failed: AtomicBool,
    author: String,
    state: Mutex<State>,
    syncing: Mutex<PollState>,
    pins: Pins,
}

pub struct PublishedView {
    store: Arc<dyn Store>,
    view: ProjectView,
    revision: NonZeroU64,
}

impl PublishedView {
    pub fn open(store: Arc<dyn Store>, revision: NonZeroU64) -> io::Result<Self> {
        let root = find_revision(&store, revision.get())?.ok_or_else(|| {
            io::Error::new(
                ErrorKind::NotFound,
                format!("project revision {revision} does not exist"),
            )
        })?;
        let stored = match root {
            ProjectRoot::Flat(snapshot) => StoredSnapshot::flat(snapshot),
            ProjectRoot::Paged(_) => StoredSnapshot::open(root)?,
        };
        let view = ProjectView::new(stored.index, stored.tree.clone(), stored.tree);
        Ok(Self {
            store,
            view,
            revision,
        })
    }

    pub fn view(&self) -> &ProjectView {
        &self.view
    }

    pub fn store(&self) -> &dyn Store {
        self.store.as_ref()
    }

    pub fn revision(&self) -> u64 {
        self.revision.get()
    }
}

#[derive(Default)]
struct PollState {
    observed_next: bool,
}

#[derive(Clone)]
struct State {
    base: Arc<StoredSnapshot>,
    accepted: Option<Arc<StoredSnapshot>>,
    local: Arc<Tree>,
    attempt: Option<Attempt>,
    generation: u64,
    changed: bool,
    deferred: bool,
}

struct StoredSnapshot {
    revision: u64,
    author: String,
    tree: Arc<Tree>,
    index: Option<Arc<dyn ProjectIndex>>,
    parts: OnceLock<StoredParts>,
}

impl StoredSnapshot {
    fn open(root: ProjectRoot) -> io::Result<Self> {
        match root {
            ProjectRoot::Flat(snapshot) => Ok(Self::flat(remote_snapshot(snapshot)?)),
            ProjectRoot::Paged(index) => {
                if index.revision() == 0 || index.len() > MAX_PAGED_ENTRIES {
                    return Err(invalid_data("invalid paged root dimensions"));
                }
                validate_author(index.author()).map_err(invalid_data)?;
                Ok(Self {
                    revision: index.revision(),
                    author: index.author().to_owned(),
                    tree: Arc::default(),
                    index: Some(index),
                    parts: OnceLock::new(),
                })
            }
        }
    }

    fn flat(snapshot: Snapshot) -> Self {
        Self {
            revision: snapshot.revision,
            author: snapshot.author,
            tree: Arc::new(snapshot.tree),
            index: None,
            parts: OnceLock::new(),
        }
    }

    fn snapshot(&self) -> Snapshot {
        Snapshot {
            revision: self.revision,
            author: self.author.clone(),
            tree: (*self.tree).clone(),
        }
    }

    fn with_tree(&self, tree: Tree) -> Self {
        Self {
            revision: self.revision,
            author: self.author.clone(),
            index: self.index.clone(),
            tree: Arc::new(tree),
            parts: OnceLock::new(),
        }
    }
}

#[derive(Clone)]
struct Attempt {
    snapshot: Arc<Snapshot>,
    generation: u64,
}

enum HeadLookup {
    BestEffort,
    Required,
}

enum Resolution {
    Committed {
        snapshot: ProjectRoot,
        head: Option<ProjectRoot>,
    },
    Collision(ProjectRoot),
}

impl Workspace {
    pub fn open(
        store: Arc<dyn Store>,
        journal: Arc<dyn Journal>,
        author: String,
    ) -> io::Result<Self> {
        validate_author(&author).map_err(invalid_input)?;
        let state = match journal.load()? {
            Some(pending) => State::recover(&store, pending)?,
            None => State::clean(StoredSnapshot::open(latest(&store)?)?),
        };
        Ok(Self {
            store,
            journal,
            journal_failed: AtomicBool::new(false),
            author,
            state: Mutex::new(state),
            syncing: Mutex::new(PollState::default()),
            pins: Pins::default(),
        })
    }

    pub(crate) fn search_index(&self) -> Option<&dyn SearchIndex> {
        self.journal.search_index()
    }

    pub fn view(&self) -> ProjectView {
        self.state().view()
    }

    /// Keeps a writable path available through adoption of a new root.
    /// A stale view does not register a path. Callers must retry with the current view.
    pub fn pin(&self, view: &ProjectView, path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        let index = view.pin(path)?;
        let state = self.state();
        if !view.same_snapshot(&state.view()) {
            return Ok(None);
        }
        Ok(Some(self.pins.retain(path, index)))
    }

    /// Materializes a view only when it fits the local working-set limit.
    pub fn tree(&self) -> io::Result<Arc<Tree>> {
        let state = self.state();
        if state.base.index.is_none() {
            return Ok(state.local.clone());
        }
        let view = state.view();
        drop(state);
        projection::materialize(&view).map(Arc::new)
    }

    pub fn revision(&self) -> u64 {
        self.state().base.revision
    }

    pub fn read(&self, blob: &Blob) -> io::Result<Arc<[u8]>> {
        read_range(&*self.store, blob, 0, usize::MAX).map(Arc::from)
    }

    /// Replace matching local pieces with spans from the committed base or latest publication.
    pub fn reuse_stored(&self, blob: &Blob, path: &str) -> Option<Blob> {
        let (base, accepted) = {
            let state = self.state();
            (state.base.clone(), state.accepted.clone())
        };
        let mut reused = blob.clone();
        let mut changed = prefer_stored_parts(&mut reused, path, &base.tree, &base.parts);
        if let Some(accepted) = accepted
            && !Arc::ptr_eq(&base, &accepted)
        {
            changed |= prefer_stored_parts(&mut reused, path, &accepted.tree, &accepted.parts);
        }
        changed.then_some(reused)
    }

    pub fn reserve_file(&self, path: &str, executable: bool) -> io::Result<()> {
        validate_path(path).map_err(invalid_input)?;
        let mut state = self.state();
        let mut next = state.clone();
        next.seed([path], &[])?;
        if next.local.contains_key(path) {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "project entry already exists",
            ));
        }
        if let Some((parent, _)) = path.rsplit_once('/') {
            match next.local.get(parent) {
                Some(Entry::Directory) => {}
                Some(Entry::File { .. }) => {
                    return Err(io::Error::new(
                        ErrorKind::NotADirectory,
                        "project parent is a file",
                    ));
                }
                None => {
                    return Err(io::Error::new(
                        ErrorKind::NotFound,
                        "project parent does not exist",
                    ));
                }
            }
        }
        if next.local.len() >= MAX_ENTRIES {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                ProjectError::TooManyEntries,
            ));
        }
        let mut local = (*next.local).clone();
        local.insert(
            path.into(),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable,
            },
        );
        let mut next = next.with_local(local)?;
        next.deferred = true;
        *state = next;
        Ok(())
    }

    pub fn ensure_journaled(&self) -> io::Result<()> {
        self.ensure_state_journaled(&mut self.state())
    }

    pub fn edit<T>(&self, change: impl FnOnce(&mut Tree) -> io::Result<T>) -> io::Result<T> {
        let mut state = self.state();
        if state.base.index.is_some() {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "paged edits require paths",
            ));
        }
        let next = state.clone();
        self.edit_projected(&mut state, next, &[], &[], change)
    }

    /// Seeds declared paths, their ancestors, and requested subtrees before editing.
    /// Directory moves require both source and destination subtrees.
    pub fn edit_paths<T>(
        &self,
        paths: &[&str],
        subtrees: &[&str],
        change: impl FnOnce(&mut Tree) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut state = self.state();
        let mut next = state.clone();
        next.seed(paths.iter().copied(), subtrees)?;
        self.edit_projected(&mut state, next, paths, subtrees, change)
    }

    fn edit_projected<T>(
        &self,
        state: &mut State,
        next: State,
        paths: &[&str],
        subtrees: &[&str],
        change: impl FnOnce(&mut Tree) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut local = (*next.local).clone();
        let result = change(&mut local)?;
        if next.base.index.is_some() {
            projection::check_edit(&next, &local, paths, subtrees)?;
        }
        validate_tree(&local).map_err(|error| match error {
            ProjectError::TooManyEntries => io::Error::new(ErrorKind::StorageFull, error),
            error => invalid_input(error),
        })?;
        prefer_stored(&mut local, &next.base.tree, &next.base.parts);
        if local == *next.local {
            self.ensure_state_journaled(state)?;
        } else {
            self.replace(state, next.with_local(local)?)?;
        }
        Ok(result)
    }

    pub fn stage(&self, base: &Tree, desired: &Tree) -> io::Result<Vec<String>> {
        let mut state = self.state();
        let mut next = state.clone();
        let conflicts = self.stage_one(&mut next, base, desired)?;
        if next.generation != state.generation {
            self.replace(&mut state, next)?;
        } else {
            self.ensure_state_journaled(&mut state)?;
        }
        Ok(conflicts)
    }

    fn stage_one(&self, state: &mut State, base: &Tree, desired: &Tree) -> io::Result<Vec<String>> {
        let mut next = state.clone();
        let subtrees: Vec<_> = base
            .iter()
            .filter(|(path, entry)| {
                **entry == Entry::Directory && desired.get(*path) != Some(&Entry::Directory)
            })
            .map(|(path, _)| path.as_str())
            .collect();
        next.seed(
            base.keys().chain(desired.keys()).map(String::as_str),
            &subtrees,
        )?;
        let mut desired = desired.clone();
        prefer_stored(&mut desired, &next.base.tree, &next.base.parts);
        let staged = if next.base.index.is_some() {
            let view = next.view();
            merge_file_with_occupancy(base, &desired, &next.local, &self.author, |name| {
                view.get(name).map(|entry| entry.is_some())
            })
            .map_err(merge_error)?
        } else {
            merge_file(base, &desired, &next.local, &self.author).map_err(invalid_input)?
        };
        if staged.tree != *next.local {
            *state = next.with_local(staged.tree)?;
        }
        Ok(staged.conflicts)
    }

    /// Stages sparse edits in order with one journal transition for the accepted edits.
    /// Each inner result belongs to the corresponding edit. A failed journal transition
    /// is returned as an outer error when every edit passed validation. In a mixed group,
    /// refused edits keep their validation errors and the other edits get the journal error.
    /// An empty group checkpoints any deferred reservations.
    pub fn stage_group(&self, edits: &[(Tree, Tree)]) -> io::Result<Vec<io::Result<Vec<String>>>> {
        let mut state = self.state();
        if state.base.index.is_some() {
            let mut next = state.clone();
            let results = edits
                .iter()
                .map(|(base, desired)| self.stage_one(&mut next, base, desired))
                .collect();
            return self.finish_group(&mut state, next, results);
        }
        let mut local = state.local.clone();
        let mut usage = None;
        let mut generation = state.generation;
        let results: Vec<_> = edits
            .iter()
            .map(|(base, desired)| {
                if base.is_empty() && desired.is_empty() {
                    return Ok(Vec::new());
                }
                let mut desired = desired.clone();
                prefer_stored(&mut desired, &state.base.tree, &state.base.parts);
                if let Some((path, entry)) =
                    sparse_file_update(base, &desired, &local).map_err(invalid_input)?
                {
                    let previous = local.get(path);
                    if previous == Some(entry) {
                        return Ok(Vec::new());
                    }
                    let current = match usage {
                        Some(usage) => usage,
                        None => {
                            let measured = TreeUsage::validate(&local).map_err(invalid_input)?;
                            usage = Some(measured);
                            measured
                        }
                    };
                    if let Ok(updated) = current.replacing(path, previous, entry) {
                        validate_entry_revision(path, entry, state.base.revision)
                            .map_err(invalid_input)?;
                        generation = next_generation(generation)?;
                        Arc::make_mut(&mut local).insert(path.to_owned(), entry.clone());
                        usage = Some(updated);
                        return Ok(Vec::new());
                    }
                }

                let staged =
                    merge_file(base, &desired, &local, &self.author).map_err(invalid_input)?;
                if staged.tree != *local {
                    validate_known_revisions(&staged.tree, state.base.revision)
                        .map_err(invalid_input)?;
                    generation = next_generation(generation)?;
                    local = Arc::new(staged.tree);
                    usage = None;
                }
                Ok(staged.conflicts)
            })
            .collect();

        let next = State {
            changed: local != state.base.tree,
            local,
            generation,
            ..state.clone()
        };
        self.finish_group(&mut state, next, results)
    }

    fn finish_group(
        &self,
        state: &mut State,
        next: State,
        mut results: Vec<io::Result<Vec<String>>>,
    ) -> io::Result<Vec<io::Result<Vec<String>>>> {
        let durable = if next.generation != state.generation {
            self.replace(state, next)
        } else if results.is_empty() || results.iter().any(Result::is_ok) {
            self.ensure_state_journaled(state)
        } else {
            Ok(())
        };
        if let Err(error) = durable {
            if results.iter().all(Result::is_ok) {
                return Err(error);
            }
            let error = Arc::new(error);
            for result in &mut results {
                if result.is_ok() {
                    *result = Err(error.raw_os_error().map_or_else(
                        || io::Error::new(error.kind(), Arc::clone(&error)),
                        io::Error::from_raw_os_error,
                    ));
                }
            }
        }
        Ok(results)
    }

    pub fn dirty(&self) -> bool {
        self.state().dirty()
    }

    pub(super) fn journal_failed(&self) -> bool {
        self.journal_failed.load(Ordering::Relaxed)
    }

    pub fn sync(&self) -> io::Result<u64> {
        self.sync_reporting_conflicts(|_| {})
    }

    pub fn sync_reporting_conflicts(&self, mut report: impl FnMut(&[String])) -> io::Result<u64> {
        let mut polling = self
            .syncing
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let target = self.state().generation;
        let mut publishing = false;
        let mut collisions = 0;
        loop {
            let Some((base, attempt, new)) = self.capture()? else {
                if publishing {
                    return Ok(self.revision());
                }
                let (revision, conflicts) = self.poll(&mut polling)?;
                if !conflicts.is_empty() {
                    report(&conflicts);
                }
                return Ok(revision);
            };
            polling.observed_next = false;
            publishing = true;
            let resolution = self.publish(&base, &attempt, new, HeadLookup::BestEffort)?;
            let committed = matches!(&resolution, Resolution::Committed { .. });
            let (revision, conflicts) = self.adopt(resolution)?;
            if !conflicts.is_empty() {
                report(&conflicts);
            }
            if committed {
                if attempt.generation >= target {
                    return Ok(revision);
                }
            } else {
                collisions += 1;
                if collisions == MAX_PUBLICATION_COLLISIONS {
                    if self.dirty() {
                        return Err(io::Error::new(
                            ErrorKind::WouldBlock,
                            "project publication contention",
                        ));
                    }
                    return Ok(revision);
                }
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn ensure_state_journaled(&self, state: &mut State) -> io::Result<()> {
        if state.deferred {
            self.replace(state, state.clone())?;
        }
        Ok(())
    }

    fn replace(&self, state: &mut State, next: State) -> io::Result<()> {
        self.replace_state(state, next, true)
    }

    fn replace_state(
        &self,
        state: &mut State,
        mut next: State,
        prepare_pins: bool,
    ) -> io::Result<()> {
        next.deferred = false;
        next.compact();
        next.check_projection(&next.local)?;
        let pins = if prepare_pins && next.base.revision != state.base.revision {
            self.pins.prepare(&next.view())?
        } else {
            Vec::new()
        };
        let journaled = if next.dirty() {
            self.journal.save(&Pending {
                base: next.base.snapshot(),
                sparse_base: next.base.index.as_ref().map(|index| index.fingerprint()),
                local: (*next.local).clone(),
                attempt: next
                    .attempt
                    .as_ref()
                    .map(|attempt| (*attempt.snapshot).clone()),
            })
        } else if state.dirty() {
            self.journal.clear()
        } else {
            Ok(())
        };
        if journaled.is_err() {
            self.journal_failed.store(true, Ordering::Relaxed);
        }
        journaled?;
        for pin in pins {
            pin.install();
        }
        *state = next;
        Ok(())
    }

    fn capture(&self) -> io::Result<Option<(Arc<StoredSnapshot>, Attempt, bool)>> {
        let mut state = self.state();
        let new = state.attempt.is_none();
        if new && state.changed {
            let next = State {
                attempt: Some(Attempt {
                    snapshot: Arc::new(Snapshot {
                        revision: next_revision(state.base.revision)?,
                        author: self.author.clone(),
                        tree: (*state.local).clone(),
                    }),
                    generation: state.generation,
                }),
                ..state.clone()
            };
            self.replace(&mut state, next)?;
        } else {
            self.ensure_state_journaled(&mut state)?;
        }
        Ok(state
            .attempt
            .clone()
            .map(|attempt| (state.base.clone(), attempt, new)))
    }

    fn publish(
        &self,
        base: &StoredSnapshot,
        attempt: &Attempt,
        new: bool,
        head_lookup: HeadLookup,
    ) -> io::Result<Resolution> {
        let candidate = &*attempt.snapshot;
        if !new && let Some(observed) = self.find_revision(candidate.revision)? {
            return self.reconcile(base, candidate, observed, head_lookup);
        }
        let publication = match &base.index {
            Some(index) => index.publish(&base.tree, candidate),
            None => self.store.clone().publish_root(candidate),
        };
        match publication {
            Ok(IndexPublish::Created(snapshot)) => {
                let valid = match (&base.index, &snapshot) {
                    (None, ProjectRoot::Flat(snapshot)) => snapshot == candidate,
                    (index, root) => {
                        let len = index.as_ref().map_or(base.tree.len(), |index| index.len());
                        let expected = len
                            .checked_sub(base.tree.len())
                            .and_then(|len| len.checked_add(candidate.tree.len()));
                        let actual = match root {
                            ProjectRoot::Flat(snapshot) => snapshot.tree.len(),
                            ProjectRoot::Paged(index) => index.len(),
                        };
                        Some(actual) == expected
                            && root.revision() == candidate.revision
                            && root.author() == candidate.author
                    }
                };
                if !valid {
                    return Err(invalid_data(
                        "published snapshot differs from attempted revision",
                    ));
                }
                Ok(Resolution::Committed {
                    snapshot,
                    head: None,
                })
            }
            Ok(IndexPublish::Occupied) => {
                let head = latest(&self.store)?;
                if head.revision() == candidate.revision {
                    return resolve(base, candidate, head, None);
                }
                let observed = self.find_revision(candidate.revision)?.ok_or_else(|| {
                    invalid_data("occupied project revision could not be retrieved")
                })?;
                resolve(base, candidate, observed, Some(head))
            }
            Err(error) => match self.find_revision(candidate.revision) {
                Ok(Some(observed)) => self.reconcile(base, candidate, observed, head_lookup),
                Ok(None) | Err(_) => Err(error),
            },
        }
    }

    fn reconcile(
        &self,
        base: &StoredSnapshot,
        candidate: &Snapshot,
        observed: ProjectRoot,
        head_lookup: HeadLookup,
    ) -> io::Result<Resolution> {
        let head = match head_lookup {
            HeadLookup::BestEffort => self.available_head()?,
            HeadLookup::Required => Some(latest(&self.store)?),
        };
        resolve(base, candidate, observed, head)
    }

    fn available_head(&self) -> io::Result<Option<ProjectRoot>> {
        self.store
            .clone()
            .open_index(None)
            .ok()
            .flatten()
            .map(checked_root)
            .transpose()
    }

    fn find_revision(&self, revision: u64) -> io::Result<Option<ProjectRoot>> {
        find_revision(&self.store, revision)
    }

    fn adopt(&self, resolution: Resolution) -> io::Result<(u64, Vec<String>)> {
        let mut state = self.state();
        match resolution {
            Resolution::Collision(head) => self.move_head(&mut state, head),
            Resolution::Committed { snapshot, head } => {
                let attempt = state
                    .attempt
                    .as_ref()
                    .ok_or_else(|| invalid_data("missing attempt"))?;
                let accepted = Arc::new(projection::accept(
                    &state.base,
                    &attempt.snapshot,
                    snapshot,
                )?);
                let target = match head {
                    Some(head) => Arc::new(StoredSnapshot::open(head)?),
                    None => accepted.clone(),
                };
                let (base, local, conflicts) = rebase(
                    &accepted,
                    &attempt.snapshot.tree,
                    &state.local,
                    target,
                    &self.author,
                )?;
                let revision = base.revision;
                let mut next = State::rebased(base, local, state.generation);
                next.accepted = Some(accepted);
                self.replace(&mut state, next)?;
                Ok((revision, conflicts))
            }
        }
    }

    fn poll(&self, polling: &mut PollState) -> io::Result<(u64, Vec<String>)> {
        let catch_up = std::mem::take(&mut polling.observed_next);
        let current = self.revision();
        let Some(next) = current.checked_add(1) else {
            return Ok((current, Vec::new()));
        };
        let Some(observed) = self.find_revision(next)? else {
            return Ok((current, Vec::new()));
        };
        let head = if catch_up {
            match self.available_head()? {
                Some(head) => newest(observed, head),
                None => observed,
            }
        } else {
            observed
        };
        let result = self.move_head(&mut self.state(), head)?;
        polling.observed_next = !catch_up;
        Ok(result)
    }

    fn move_head(&self, state: &mut State, head: ProjectRoot) -> io::Result<(u64, Vec<String>)> {
        let head = Arc::new(StoredSnapshot::open(head)?);
        let revision = head.revision;
        let (base, local, conflicts) = if state.changed {
            rebase(
                &state.base,
                &state.base.tree,
                &state.local,
                head,
                &self.author,
            )?
        } else {
            let local = (*head.tree).clone();
            (head, local, Vec::new())
        };
        let mut next = State::rebased(base, local, state.generation);
        next.accepted = state.accepted.clone();
        self.replace(state, next)?;
        Ok((revision, conflicts))
    }
}

impl State {
    fn clean(base: StoredSnapshot) -> Self {
        let local = (*base.tree).clone();
        Self::rebased(Arc::new(base), local, 0)
    }

    fn recover(store: &Arc<dyn Store>, pending: Pending) -> io::Result<Self> {
        let base = remote_snapshot(pending.base)?;
        let revision = base.revision;
        let stored = match pending.sparse_base {
            Some(fingerprint) => {
                let Some(ProjectRoot::Paged(index)) = find_revision(store, revision)? else {
                    return Err(invalid_data("pending paged root is missing"));
                };
                if index.fingerprint() != fingerprint || index.author() != base.author {
                    return Err(invalid_data("pending paged root identity differs"));
                }
                Arc::new(StoredSnapshot::open(ProjectRoot::Paged(index))?.with_tree(base.tree))
            }
            None => Arc::new(StoredSnapshot::flat(base)),
        };
        validate_tree(&pending.local).map_err(invalid_data)?;
        validate_known_revisions(&pending.local, revision).map_err(invalid_data)?;
        let mut state = Self::rebased(stored, pending.local, 0);
        if let Some(snapshot) = pending.attempt {
            if snapshot.revision != next_revision(revision)? {
                return Err(invalid_data(
                    "pending attempt is not the next project revision",
                ));
            }
            validate_author(&snapshot.author).map_err(invalid_data)?;
            validate_tree(&snapshot.tree).map_err(invalid_data)?;
            validate_known_revisions(&snapshot.tree, revision).map_err(invalid_data)?;
            state.generation = u64::from(snapshot.tree != *state.local);
            state.attempt = Some(Attempt {
                snapshot: Arc::new(snapshot),
                generation: 0,
            });
        }
        projection::check_recovery(&state)?;
        Ok(state)
    }

    fn rebased(base: Arc<StoredSnapshot>, mut local: Tree, generation: u64) -> Self {
        prefer_stored(&mut local, &base.tree, &base.parts);
        Self {
            changed: local != *base.tree,
            base,
            accepted: None,
            local: Arc::new(local),
            attempt: None,
            generation,
            deferred: false,
        }
    }

    fn view(&self) -> ProjectView {
        ProjectView::new(
            self.base.index.clone(),
            self.base.tree.clone(),
            self.local.clone(),
        )
    }

    fn with_local(&self, local: Tree) -> io::Result<Self> {
        validate_known_revisions(&local, self.base.revision).map_err(invalid_input)?;
        self.check_projection(&local)?;
        Ok(Self {
            changed: local != *self.base.tree,
            local: Arc::new(local),
            generation: next_generation(self.generation)?,
            ..self.clone()
        })
    }

    fn dirty(&self) -> bool {
        self.changed || self.attempt.is_some() || self.deferred
    }
}

fn latest(store: &Arc<dyn Store>) -> io::Result<ProjectRoot> {
    let root = store
        .clone()
        .open_index(None)?
        .ok_or_else(|| invalid_data("store returned no latest project root"))?;
    checked_root(root)
}

fn find_revision(store: &Arc<dyn Store>, revision: u64) -> io::Result<Option<ProjectRoot>> {
    store
        .clone()
        .open_index(Some(revision))?
        .map(|root| {
            if root.revision() != revision {
                return Err(invalid_data("store returned a different project revision"));
            }
            checked_root(root)
        })
        .transpose()
}

fn checked_root(root: ProjectRoot) -> io::Result<ProjectRoot> {
    match root {
        ProjectRoot::Flat(snapshot) => remote_snapshot(snapshot).map(ProjectRoot::Flat),
        ProjectRoot::Paged(_) => Ok(root),
    }
}

fn remote_snapshot(snapshot: Snapshot) -> io::Result<Snapshot> {
    if snapshot.revision == 0 {
        if snapshot != Snapshot::empty() {
            return Err(invalid_data("invalid initial project snapshot"));
        }
        return Ok(snapshot);
    }
    validate_author(&snapshot.author).map_err(invalid_data)?;
    validate_tree(&snapshot.tree).map_err(invalid_data)?;
    for entry in snapshot.tree.values() {
        if let Entry::File { blob, .. } = entry
            && blob.parts().iter().any(
                |part| !matches!(part, Blob::Stored(span) if span.revision <= snapshot.revision),
            )
        {
            return Err(invalid_data("invalid stored file in project snapshot"));
        }
    }
    Ok(snapshot)
}

fn validate_known_revisions(tree: &Tree, revision: u64) -> Result<(), ProjectError> {
    for (path, entry) in tree {
        validate_entry_revision(path, entry, revision)?;
    }
    Ok(())
}

fn validate_entry_revision(path: &str, entry: &Entry, revision: u64) -> Result<(), ProjectError> {
    if let Entry::File { blob, .. } = entry
        && blob
            .parts()
            .iter()
            .any(|part| matches!(part, Blob::Stored(span) if span.revision > revision))
    {
        return Err(ProjectError::InvalidSpan(path.to_owned()));
    }
    Ok(())
}

fn next_generation(generation: u64) -> io::Result<u64> {
    generation
        .checked_add(1)
        .ok_or_else(|| io::Error::other("workspace generation exhausted"))
}

fn next_revision(revision: u64) -> io::Result<u64> {
    revision
        .checked_add(1)
        .ok_or_else(|| io::Error::other("project revision exhausted"))
}

fn newest(observed: ProjectRoot, head: ProjectRoot) -> ProjectRoot {
    if head.revision() > observed.revision() {
        head
    } else {
        observed
    }
}

fn resolve(
    base: &StoredSnapshot,
    candidate: &Snapshot,
    observed: ProjectRoot,
    head: Option<ProjectRoot>,
) -> io::Result<Resolution> {
    let matches = match &base.index {
        Some(index) => index.matches(&base.tree, candidate, &observed)?,
        None => matches_flat(candidate, &observed)?,
    };
    if matches {
        Ok(Resolution::Committed {
            snapshot: observed,
            head: head.filter(|head| head.revision() > candidate.revision),
        })
    } else {
        Ok(Resolution::Collision(match head {
            Some(head) => newest(observed, head),
            None => observed,
        }))
    }
}

type StoredParts = HashMap<(usize, u64, [u8; 32]), Span>;

fn prefer_stored(local: &mut Tree, remote: &Tree, indexed: &OnceLock<StoredParts>) {
    for (path, entry) in local {
        if let Entry::File { blob, .. } = entry {
            prefer_stored_parts(blob, path, remote, indexed);
        }
    }
}

fn prefer_stored_parts(
    blob: &mut Blob,
    path: &str,
    remote: &Tree,
    indexed: &OnceLock<StoredParts>,
) -> bool {
    let mut same_path = None;
    reuse_parts(blob, |index, part| {
        let parts = *same_path.get_or_insert_with(|| match remote.get(path) {
            Some(Entry::File { blob, .. }) => blob.parts(),
            _ => &[],
        });
        matching_span(parts, index, part).or_else(|| {
            indexed
                .get_or_init(|| index_stored(remote))
                .get(&(index, part.size(), part.digest()))
                .copied()
        })
    })
}

fn index_stored(remote: &Tree) -> StoredParts {
    let mut indexed = HashMap::new();
    for entry in remote.values() {
        if let Entry::File { blob, .. } = entry {
            for (index, part) in blob.parts().iter().enumerate() {
                if let Blob::Stored(span) = part {
                    indexed
                        .entry((index, span.size, span.digest))
                        .or_insert(*span);
                }
            }
        }
    }
    indexed
}

fn matching_span(parts: &[Blob], index: usize, local: &Blob) -> Option<Span> {
    match parts.get(index) {
        Some(remote @ Blob::Stored(span)) if remote == local => Some(*span),
        _ => None,
    }
}

fn reuse_parts(blob: &mut Blob, mut stored: impl FnMut(usize, &Blob) -> Option<Span>) -> bool {
    match blob {
        Blob::Chunks { parts, .. } => {
            let mut changed = false;
            for index in 0..parts.len() {
                let part = &parts[index];
                if matches!(part, Blob::Local { .. })
                    && let Some(span) = stored(index, part)
                {
                    Arc::make_mut(parts)[index] = Blob::Stored(span);
                    changed = true;
                }
            }
            changed
        }
        Blob::Local { .. } => {
            let Some(span) = stored(0, blob) else {
                return false;
            };
            *blob = Blob::Stored(span);
            true
        }
        Blob::Stored(_) => false,
    }
}

fn invalid_data(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

fn invalid_input(error: ProjectError) -> io::Error {
    io::Error::new(ErrorKind::InvalidInput, error)
}

fn merge_error(error: MergeError<io::Error>) -> io::Error {
    match error {
        MergeError::Domain(error) => invalid_input(error),
        MergeError::Occupancy(error) => error,
    }
}
