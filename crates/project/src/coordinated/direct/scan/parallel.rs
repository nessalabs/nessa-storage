#[cfg(test)]
mod tests;

use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, Scope, ScopedJoinHandle};
use std::time::Duration;

use crate::{Blob, ProjectView, Span};

use super::{Candidate, Content, Fault, Output, Search, Verified, emit_match, validate_local};

const WORKERS: usize = 3;
const CHECK_INTERVAL: Duration = Duration::from_millis(50);

pub(super) fn run(
    search: &Search<'_>,
    view: &ProjectView,
    paths: &[String],
    output: &mut dyn Output,
) -> Result<(), Fault> {
    let stop = AtomicBool::default();
    thread::scope(|scope| {
        let mut pool = Pool {
            search,
            scope,
            admitted: None,
            workers: Vec::new(),
            stop: &stop,
        };
        let result = search.paths(view, paths, &mut pool, output);
        result.and(pool.join())
    })
}

pub(super) struct Pool<'scope, 'env: 'scope> {
    search: &'env Search<'env>,
    scope: &'scope Scope<'scope, 'env>,
    admitted: Option<bool>,
    workers: Vec<Worker<'scope>>,
    stop: &'env AtomicBool,
}

struct Worker<'scope> {
    send: Sender<Task>,
    handle: ScopedJoinHandle<'scope, ()>,
}

type Task = (Candidate, Sender<Result<Verified, Fault>>);

impl<'scope> Pool<'scope, '_> {
    pub(super) fn available(&mut self) -> bool {
        *self.admitted.get_or_insert_with(|| {
            self.search
                .cache
                .parallel_scan
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        })
    }

    fn start(&mut self, count: usize) -> bool {
        if count < 2 || !self.available() {
            return false;
        }
        if self.workers.is_empty() {
            for _ in 0..WORKERS {
                match self.spawn() {
                    Ok(worker) => self.workers.push(worker),
                    Err(_) => {
                        let _ = self.join();
                        self.admitted = Some(false);
                        return false;
                    }
                }
            }
        }
        true
    }

    fn spawn(&self) -> std::io::Result<Worker<'scope>> {
        let (send, receive) = mpsc::channel::<Task>();
        let search = self.search;
        let stop = self.stop;
        let handle = thread::Builder::new().spawn_scoped(self.scope, move || {
            while let Ok((candidate, reply)) = receive.recv() {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let result = search.verify(candidate, || {
                    if stop.load(Ordering::Acquire) {
                        Err(Fault::Disconnected)
                    } else {
                        Ok(())
                    }
                });
                if reply.send(result).is_err() {
                    break;
                }
            }
        })?;
        Ok(Worker { send, handle })
    }

    fn dispatch(&self, index: usize, candidate: Candidate) -> Result<Job, Fault> {
        let (reply, receive) = mpsc::channel();
        self.workers[index]
            .send
            .send((candidate, reply))
            .map_err(|_| Fault::Io)?;
        Ok(Job::Running(receive))
    }

    fn join(&mut self) -> Result<(), Fault> {
        self.stop.store(true, Ordering::Release);
        let mut result = Ok(());
        for Worker { send, handle } in self.workers.drain(..) {
            drop(send);
            if handle.join().is_err() {
                result = Err(Fault::Io);
            }
        }
        if self.admitted.take() == Some(true) {
            self.search
                .cache
                .parallel_scan
                .store(false, Ordering::Release);
        }
        result
    }
}

impl Drop for Pool<'_, '_> {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

enum Job {
    Owner(Candidate),
    Running(Receiver<Result<Verified, Fault>>),
    Done(bool),
}

impl Job {
    fn decision(
        &mut self,
        content: Content,
        search: &Search<'_>,
        output: &mut dyn Output,
    ) -> Result<bool, Fault> {
        let result = match mem::replace(self, Self::Done(false)) {
            Self::Owner(candidate) => search.verify(candidate, || output.check())?,
            Self::Running(receive) => loop {
                output.check()?;
                match receive.recv_timeout(CHECK_INTERVAL) {
                    Ok(result) => {
                        let result = result?;
                        output.check()?;
                        break result;
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => return Err(Fault::Io),
                }
            },
            Self::Done(found) => {
                *self = Self::Done(found);
                return Ok(found);
            }
        };
        let found = search.save(content, result);
        *self = Self::Done(found);
        Ok(found)
    }
}

#[derive(Default)]
pub(super) struct Batch<'file> {
    candidates: Vec<Candidate>,
    ordered: Vec<(&'file str, Slot)>,
}

enum Slot {
    Known,
    Candidate(usize),
}

impl<'file> Batch<'file> {
    pub(super) fn decided(
        &mut self,
        path: &'file str,
        found: bool,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        if self.candidates.is_empty() {
            return emit_match(path, found, output);
        }
        if found {
            self.ordered.push((path, Slot::Known));
        }
        Ok(())
    }

    pub(super) fn reuse(
        &mut self,
        path: &'file str,
        blob: &Blob,
        content: Content,
    ) -> Result<bool, Fault> {
        let Some(index) = self
            .candidates
            .iter()
            .position(|job| job.content == content)
        else {
            return Ok(false);
        };
        validate_local(blob)?;
        self.ordered.push((path, Slot::Candidate(index)));
        Ok(true)
    }

    pub(super) fn schedule(
        &mut self,
        path: &'file str,
        candidate: Candidate,
        span: Span,
        pool: &mut Pool<'_, '_>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let store = pool.search.workspace.store.as_ref();
        if self.candidates.iter().any(|previous| {
            let previous = previous.parallel_span().expect("parallel candidate span");
            !store.independent_reads(previous, span)
        }) {
            self.flush(pool, output)?;
        }

        self.ordered
            .push((path, Slot::Candidate(self.candidates.len())));
        self.candidates.push(candidate);
        if self.candidates.len() == WORKERS {
            self.flush(pool, output)?;
        }
        Ok(())
    }

    pub(super) fn flush(
        &mut self,
        pool: &mut Pool<'_, '_>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        if self.candidates.is_empty() {
            return Ok(());
        }
        let ordered = self.ordered.drain(..);
        let candidates = self.candidates.drain(..);
        output.check()?;
        let parallel = pool.start(candidates.len());
        let mut jobs = candidates
            .enumerate()
            .map(|(index, candidate)| {
                let content = candidate.content;
                let job = if parallel {
                    pool.dispatch(index, candidate)?
                } else {
                    Job::Owner(candidate)
                };
                Ok((content, job))
            })
            .collect::<Result<Vec<_>, Fault>>()?;
        for (path, slot) in ordered {
            output.check()?;
            let decision = match slot {
                Slot::Known => true,
                Slot::Candidate(index) => {
                    let (content, job) = &mut jobs[index];
                    job.decision(*content, pool.search, output)?
                }
            };
            emit_match(path, decision, output)?;
        }
        Ok(())
    }
}
