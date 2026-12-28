use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use crate::{
    Blob, Entry, Journal, MAX_ENTRIES, Pending, ProjectError, Publish, Snapshot, Span, Store, Tree,
    TreeUsage, local_blob, merge, merge_file, read_range, sparse_file_update, validate_author,
    validate_path, validate_tree,
};

const MAX_PUBLICATION_COLLISIONS: usize = 4;

pub struct Workspace {
    pub(super) store: Arc<dyn Store>,
    journal: Arc<dyn Journal>,
    author: String,
    state: Mutex<State>,
    syncing: Mutex<PollState>,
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
    snapshot: Snapshot,
    parts: OnceLock<StoredParts>,
}

impl StoredSnapshot {
    fn new(snapshot: Snapshot) -> Arc<Self> {
        Arc::new(Self {
            snapshot,
            parts: OnceLock::new(),
        })
    }
}

#[derive(Clone)]
struct Attempt {
    snapshot: Arc<Snapshot>,
    generation: u64,
}

enum Resolution {
    Committed {
        snapshot: Snapshot,
        head: Option<Snapshot>,
    },
    Collision(Snapshot),
}

impl Workspace {
    pub fn open(
        store: Arc<dyn Store>,
        journal: Arc<dyn Journal>,
        author: String,
    ) -> io::Result<Self> {
        validate_author(&author).map_err(invalid_input)?;
        let state = match journal.load()? {
            Some(pending) => State::recover(pending)?,
            None => State::clean(remote_snapshot(store.latest()?)?),
        };
        Ok(Self {
            store,
            journal,
            author,
            state: Mutex::new(state),
            syncing: Mutex::new(PollState::default()),
        })
    }

    pub fn tree(&self) -> Arc<Tree> {
        self.state().local.clone()
    }

    pub fn revision(&self) -> u64 {
        self.state().base.snapshot.revision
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
        let mut changed = prefer_stored_parts(&mut reused, path, &base.snapshot.tree, &base.parts);
        if let Some(accepted) = accepted
            && !Arc::ptr_eq(&base, &accepted)
        {
            changed |=
                prefer_stored_parts(&mut reused, path, &accepted.snapshot.tree, &accepted.parts);
        }
        changed.then_some(reused)
    }

    pub fn reserve_file(&self, path: &str, executable: bool) -> io::Result<()> {
        validate_path(path).map_err(invalid_input)?;
        let mut state = self.state();
        if state.local.contains_key(path) {
            return Err(io::Error::new(
                ErrorKind::AlreadyExists,
                "project entry already exists",
            ));
        }
        if let Some((parent, _)) = path.rsplit_once('/') {
            match state.local.get(parent) {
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
        if state.local.len() >= MAX_ENTRIES {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                ProjectError::TooManyEntries,
            ));
        }
        let mut local = (*state.local).clone();
        local.insert(
            path.into(),
            Entry::File {
                blob: local_blob(Vec::new()),
                executable,
            },
        );
        let mut next = state.with_local(local)?;
        next.deferred = true;
        *state = next;
        Ok(())
    }

    pub fn ensure_journaled(&self) -> io::Result<()> {
        self.ensure_state_journaled(&mut self.state())
    }

    pub fn edit<T>(&self, change: impl FnOnce(&mut Tree) -> io::Result<T>) -> io::Result<T> {
        let mut state = self.state();
        let mut local = (*state.local).clone();
        let result = change(&mut local)?;
        validate_tree(&local).map_err(invalid_input)?;
        prefer_stored(&mut local, &state.base.snapshot.tree, &state.base.parts);
        self.update_local(&mut state, local)?;
        Ok(result)
    }

    pub fn stage(&self, base: &Tree, desired: &Tree) -> io::Result<Vec<String>> {
        let mut state = self.state();
        let mut desired = desired.clone();
        prefer_stored(&mut desired, &state.base.snapshot.tree, &state.base.parts);
        let staged =
            merge_file(base, &desired, &state.local, &self.author).map_err(invalid_input)?;
        self.update_local(&mut state, staged.tree)?;
        Ok(staged.conflicts)
    }

    /// Stages sparse edits in order with one journal transition for the accepted edits.
    /// Each inner result belongs to the corresponding edit. A failed journal transition
    /// is returned as an outer error when every edit passed validation. In a mixed group,
    /// refused edits keep their validation errors and the other edits get the journal error.
    /// An empty group checkpoints any deferred reservations.
    pub fn stage_group(&self, edits: &[(Tree, Tree)]) -> io::Result<Vec<io::Result<Vec<String>>>> {
        let mut state = self.state();
        let mut local = state.local.clone();
        let mut usage = None;
        let mut generation = state.generation;
        let mut results: Vec<_> = edits
            .iter()
            .map(|(base, desired)| {
                if base.is_empty() && desired.is_empty() {
                    return Ok(Vec::new());
                }
                let mut desired = desired.clone();
                prefer_stored(&mut desired, &state.base.snapshot.tree, &state.base.parts);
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
                        validate_entry_revision(path, entry, state.base.snapshot.revision)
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
                    validate_known_revisions(&staged.tree, state.base.snapshot.revision)
                        .map_err(invalid_input)?;
                    generation = next_generation(generation)?;
                    local = Arc::new(staged.tree);
                    usage = None;
                }
                Ok(staged.conflicts)
            })
            .collect();

        let durable = if generation != state.generation {
            let next = State {
                changed: *local != state.base.snapshot.tree,
                local,
                generation,
                ..state.clone()
            };
            self.replace(&mut state, next)
        } else if results.is_empty() || results.iter().any(Result::is_ok) {
            self.ensure_state_journaled(&mut state)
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
            let Some((attempt, new)) = self.capture()? else {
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
            let resolution = self.publish(&attempt, new)?;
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

    fn update_local(&self, state: &mut State, local: Tree) -> io::Result<()> {
        if local == *state.local {
            return self.ensure_state_journaled(state);
        }
        validate_known_revisions(&local, state.base.snapshot.revision).map_err(invalid_input)?;
        let next = state.with_local(local)?;
        self.replace(state, next)
    }

    fn ensure_state_journaled(&self, state: &mut State) -> io::Result<()> {
        if state.deferred {
            self.replace(state, state.clone())?;
        }
        Ok(())
    }

    fn replace(&self, state: &mut State, mut next: State) -> io::Result<()> {
        next.deferred = false;
        if next.dirty() {
            self.journal.save(&Pending {
                base: next.base.snapshot.clone(),
                local: (*next.local).clone(),
                attempt: next
                    .attempt
                    .as_ref()
                    .map(|attempt| (*attempt.snapshot).clone()),
            })?;
        } else if state.dirty() {
            self.journal.clear()?;
        }
        *state = next;
        Ok(())
    }

    fn capture(&self) -> io::Result<Option<(Attempt, bool)>> {
        let mut state = self.state();
        if let Some(attempt) = state.attempt.clone() {
            self.ensure_state_journaled(&mut state)?;
            return Ok(Some((attempt, false)));
        }
        if !state.changed {
            self.ensure_state_journaled(&mut state)?;
            return Ok(None);
        }
        let attempt = Attempt {
            snapshot: Arc::new(Snapshot {
                revision: next_revision(state.base.snapshot.revision)?,
                author: self.author.clone(),
                tree: (*state.local).clone(),
            }),
            generation: state.generation,
        };
        let next = State {
            attempt: Some(attempt.clone()),
            ..state.clone()
        };
        self.replace(&mut state, next)?;
        Ok(Some((attempt, true)))
    }

    fn publish(&self, attempt: &Attempt, new: bool) -> io::Result<Resolution> {
        let candidate = &*attempt.snapshot;
        if !new && let Some(observed) = self.find_revision(candidate.revision)? {
            return self.reconcile(candidate, observed);
        }
        match self.store.publish(candidate) {
            Ok(Publish::Created(snapshot)) => {
                let snapshot = remote_snapshot(snapshot)?;
                if snapshot != *candidate {
                    return Err(invalid_data(
                        "published snapshot differs from attempted revision",
                    ));
                }
                Ok(Resolution::Committed {
                    snapshot,
                    head: None,
                })
            }
            Ok(Publish::Occupied) => {
                let head = remote_snapshot(self.store.latest()?)?;
                if head.revision == candidate.revision {
                    return Ok(resolve(candidate, head, None));
                }
                let observed = self.find_revision(candidate.revision)?.ok_or_else(|| {
                    invalid_data("occupied project revision could not be retrieved")
                })?;
                Ok(resolve(candidate, observed, Some(head)))
            }
            Err(error) => match self.find_revision(candidate.revision) {
                Ok(Some(observed)) => self.reconcile(candidate, observed),
                Ok(None) | Err(_) => Err(error),
            },
        }
    }

    fn reconcile(&self, candidate: &Snapshot, observed: Snapshot) -> io::Result<Resolution> {
        let head = self.store.latest().ok().map(remote_snapshot).transpose()?;
        Ok(resolve(candidate, observed, head))
    }

    fn find_revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        self.store
            .revision(revision)?
            .map(|snapshot| {
                if snapshot.revision != revision {
                    return Err(invalid_data("store returned a different project revision"));
                }
                remote_snapshot(snapshot)
            })
            .transpose()
    }

    fn adopt(&self, resolution: Resolution) -> io::Result<(u64, Vec<String>)> {
        let mut state = self.state();
        match resolution {
            Resolution::Collision(head) => self.move_head(&mut state, head),
            Resolution::Committed { snapshot, head } => {
                let accepted = StoredSnapshot::new(snapshot);
                let mut local = (*state.local).clone();
                let (base, conflicts) = match head {
                    Some(head) => {
                        let published = &accepted.snapshot.tree;
                        prefer_stored(&mut local, published, &accepted.parts);
                        let merged = merge(published, &local, &head.tree, &self.author)
                            .map_err(invalid_input)?;
                        local = merged.tree;
                        (StoredSnapshot::new(head), merged.conflicts)
                    }
                    None => (accepted.clone(), Vec::new()),
                };
                let revision = base.snapshot.revision;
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
            match self.store.latest() {
                Ok(head) => newest(observed, remote_snapshot(head)?),
                Err(_) => observed,
            }
        } else {
            observed
        };
        let result = self.move_head(&mut self.state(), head)?;
        polling.observed_next = !catch_up;
        Ok(result)
    }

    fn move_head(&self, state: &mut State, head: Snapshot) -> io::Result<(u64, Vec<String>)> {
        let revision = head.revision;
        let (local, conflicts) = if state.changed {
            let merged = merge(
                &state.base.snapshot.tree,
                &state.local,
                &head.tree,
                &self.author,
            )
            .map_err(invalid_input)?;
            (merged.tree, merged.conflicts)
        } else {
            (head.tree.clone(), Vec::new())
        };
        let mut next = State::rebased(StoredSnapshot::new(head), local, state.generation);
        next.accepted = state.accepted.clone();
        self.replace(state, next)?;
        Ok((revision, conflicts))
    }
}

impl State {
    fn clean(base: Snapshot) -> Self {
        let local = base.tree.clone();
        Self::rebased(StoredSnapshot::new(base), local, 0)
    }

    fn recover(pending: Pending) -> io::Result<Self> {
        let base = remote_snapshot(pending.base)?;
        validate_tree(&pending.local).map_err(invalid_data)?;
        validate_known_revisions(&pending.local, base.revision).map_err(invalid_data)?;
        let mut state = Self::rebased(StoredSnapshot::new(base), pending.local, 0);
        if let Some(snapshot) = pending.attempt {
            if snapshot.revision != next_revision(state.base.snapshot.revision)? {
                return Err(invalid_data(
                    "pending attempt is not the next project revision",
                ));
            }
            validate_author(&snapshot.author).map_err(invalid_data)?;
            validate_tree(&snapshot.tree).map_err(invalid_data)?;
            validate_known_revisions(&snapshot.tree, state.base.snapshot.revision)
                .map_err(invalid_data)?;
            state.generation = u64::from(snapshot.tree != *state.local);
            state.attempt = Some(Attempt {
                snapshot: Arc::new(snapshot),
                generation: 0,
            });
        }
        Ok(state)
    }

    fn rebased(base: Arc<StoredSnapshot>, mut local: Tree, generation: u64) -> Self {
        prefer_stored(&mut local, &base.snapshot.tree, &base.parts);
        Self {
            changed: local != base.snapshot.tree,
            base,
            accepted: None,
            local: Arc::new(local),
            attempt: None,
            generation,
            deferred: false,
        }
    }

    fn with_local(&self, local: Tree) -> io::Result<Self> {
        Ok(Self {
            changed: local != self.base.snapshot.tree,
            local: Arc::new(local),
            generation: next_generation(self.generation)?,
            ..self.clone()
        })
    }

    fn dirty(&self) -> bool {
        self.changed || self.attempt.is_some() || self.deferred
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

fn newest(observed: Snapshot, head: Snapshot) -> Snapshot {
    if head.revision > observed.revision {
        head
    } else {
        observed
    }
}

fn resolve(candidate: &Snapshot, observed: Snapshot, head: Option<Snapshot>) -> Resolution {
    if observed == *candidate {
        Resolution::Committed {
            snapshot: observed,
            head: head.filter(|head| head.revision > candidate.revision),
        }
    } else {
        Resolution::Collision(match head {
            Some(head) => newest(observed, head),
            None => observed,
        })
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
