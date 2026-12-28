use std::cmp::Ordering;
use std::io;
use std::sync::Arc;

use super::{
    Attempt, HeadLookup, Resolution, State, StoredSnapshot, Workspace, invalid_data, latest,
    projection, resolve,
};

pub(crate) struct ExclusiveAttempt {
    base: Arc<StoredSnapshot>,
    attempt: Attempt,
    new: bool,
}

pub(crate) struct ExclusiveCommit {
    accepted: StoredSnapshot,
    generation: u64,
}

impl ExclusiveAttempt {
    pub(crate) fn generation(&self) -> u64 {
        self.attempt.generation
    }
}

impl Workspace {
    pub(crate) fn has_pending_attempt(&self) -> bool {
        self.state().attempt.is_some()
    }

    pub(crate) fn verify_recovered_attempt(&self) -> io::Result<bool> {
        let (base, attempt) = {
            let state = self.state();
            let Some(attempt) = &state.attempt else {
                return Ok(true);
            };
            (state.base.clone(), attempt.snapshot.clone())
        };
        let head = latest(&self.store)?;
        let observed = match head.revision().cmp(&attempt.revision) {
            Ordering::Less => self.find_revision(attempt.revision)?,
            Ordering::Equal => Some(head),
            Ordering::Greater => return Ok(false),
        };
        let Some(observed) = observed else {
            return Ok(true);
        };
        Ok(matches!(
            resolve(&base, &attempt, observed, None)?,
            Resolution::Committed { .. }
        ))
    }

    pub(crate) fn publication_generation(&self) -> u64 {
        self.state().generation
    }

    pub(crate) fn prepare_exclusive(&self) -> io::Result<Option<ExclusiveAttempt>> {
        self.capture().map(|attempt| {
            attempt.map(|(base, attempt, new)| ExclusiveAttempt { base, attempt, new })
        })
    }

    pub(crate) fn upload_exclusive(
        &self,
        attempt: ExclusiveAttempt,
    ) -> io::Result<Option<ExclusiveCommit>> {
        let ExclusiveAttempt { base, attempt, new } = attempt;
        let Resolution::Committed {
            snapshot,
            head: None,
        } = self.publish(&base, &attempt, new, HeadLookup::Required)?
        else {
            return Ok(None);
        };
        Ok(Some(ExclusiveCommit {
            accepted: projection::accept(&base, &attempt.snapshot, snapshot)?,
            generation: attempt.generation,
        }))
    }

    pub(crate) fn install_exclusive(&self, commit: ExclusiveCommit) -> io::Result<()> {
        let mut state = self.state();
        let ExclusiveCommit {
            mut accepted,
            generation,
        } = commit;
        let attempt = state
            .attempt
            .as_ref()
            .filter(|attempt| {
                attempt.snapshot.revision == accepted.revision && attempt.generation == generation
            })
            .ok_or_else(|| invalid_data("missing matching publication attempt"))?;

        if accepted.index.is_some() {
            let mut projected = (*accepted.tree).clone();
            for (path, entry) in &attempt.snapshot.tree {
                projected
                    .entry(path.clone())
                    .or_insert_with(|| entry.clone());
            }
            accepted = accepted.with_tree(projected);
        }

        let local = projection::apply_changes(
            &attempt.snapshot.tree,
            &state.local,
            (*accepted.tree).clone(),
        );

        let accepted = Arc::new(accepted);
        let mut next = State::rebased(accepted.clone(), local, state.generation);
        next.accepted = Some(accepted);
        self.replace_state(&mut state, next, false)
    }
}
