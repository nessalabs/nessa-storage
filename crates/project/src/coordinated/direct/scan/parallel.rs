#[cfg(test)]
mod tests;

use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread::{self, Scope, ScopedJoinHandle};
use std::time::Duration;

use crate::content::read_search_batch;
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

type Bodies = Vec<Arc<[u8]>>;

enum Task {
    Verify(Candidate, Sender<Result<Verified, Fault>>),
    Merge(Vec<Span>, Sender<Result<Bodies, Fault>>),
}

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
            while let Ok(task) = receive.recv() {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let delivered = match task {
                    Task::Verify(candidate, reply) => {
                        let result = search.verify(candidate, || {
                            if stop.load(Ordering::Acquire) {
                                Err(Fault::Disconnected)
                            } else {
                                Ok(())
                            }
                        });
                        reply.send(result).is_ok()
                    }
                    Task::Merge(spans, reply) => reply.send(read_merged(search, &spans)).is_ok(),
                };
                if !delivered {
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
            .send(Task::Verify(candidate, reply))
            .map_err(|_| Fault::Io)?;
        Ok(Job::Running(receive))
    }

    fn dispatch_merge(
        &self,
        index: usize,
        spans: Vec<Span>,
    ) -> Result<Receiver<Result<Bodies, Fault>>, Fault> {
        let (reply, receive) = mpsc::channel();
        self.workers[index]
            .send
            .send(Task::Merge(spans, reply))
            .map_err(|_| Fault::Io)?;
        Ok(receive)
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
    Merged {
        candidate: Candidate,
        group: usize,
        index: usize,
    },
    Done(bool),
}

impl Job {
    fn decision(
        &mut self,
        content: Content,
        search: &Search<'_>,
        merged: &mut [Merge],
        output: &mut dyn Output,
    ) -> Result<bool, Fault> {
        let result = match mem::replace(self, Self::Done(false)) {
            Self::Owner(candidate) => search.verify(candidate, || output.check())?,
            Self::Running(receive) => wait(&receive, output)?,
            Self::Merged {
                candidate,
                group,
                index,
            } => {
                let bytes = merged[group].bytes(index, search, output)?;
                let result = search.verify_stored(candidate, bytes)?;
                output.check()?;
                result
            }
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

fn wait<T>(receive: &Receiver<Result<T, Fault>>, output: &mut dyn Output) -> Result<T, Fault> {
    loop {
        output.check()?;
        match receive.recv_timeout(CHECK_INTERVAL) {
            Ok(result) => {
                let result = result?;
                output.check()?;
                return Ok(result);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Err(Fault::Io),
        }
    }
}

fn read_merged(search: &Search<'_>, spans: &[Span]) -> Result<Bodies, Fault> {
    Ok(read_search_batch(search.workspace.store.as_ref(), spans)?)
}

enum Merge {
    Owner(Vec<Span>),
    Running(Receiver<Result<Bodies, Fault>>),
    Ready(Bodies),
}

impl Merge {
    fn bytes(
        &mut self,
        index: usize,
        search: &Search<'_>,
        output: &mut dyn Output,
    ) -> Result<&[u8], Fault> {
        if !matches!(self, Self::Ready(_)) {
            let bodies = match mem::replace(self, Self::Ready(Vec::new())) {
                Self::Owner(spans) => {
                    let bodies = read_merged(search, &spans)?;
                    output.check()?;
                    bodies
                }
                Self::Running(receive) => wait(&receive, output)?,
                Self::Ready(bodies) => bodies,
            };
            *self = Self::Ready(bodies);
        }
        match self {
            Self::Ready(bodies) => bodies.get(index).map(AsRef::as_ref).ok_or(Fault::Io),
            _ => Err(Fault::Io),
        }
    }
}

struct Demand {
    candidate: Candidate,
    span: Span,
}

#[derive(Default)]
pub(super) struct Batch<'file> {
    demands: Vec<Demand>,
    groups: Vec<usize>,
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
        if self.demands.is_empty() {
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
            .demands
            .iter()
            .position(|demand| demand.candidate.content == content)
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
        let last = self.demands.len() - self.groups.last().copied().unwrap_or(0);
        let previous = &self.demands[last..];
        let merge = candidate.exact
            && !previous.is_empty()
            && previous.iter().all(|demand| demand.candidate.exact)
            && {
                let mut spans = [span; WORKERS];
                for (target, demand) in spans.iter_mut().zip(previous) {
                    *target = demand.span;
                }
                store.can_merge_search(&spans[..=previous.len()])
            };
        let independent = if merge {
            &self.demands[..last]
        } else {
            &self.demands
        };
        let overlaps = independent
            .iter()
            .any(|demand| !store.independent_reads(demand.span, span));
        if overlaps {
            self.flush(pool, output)?;
        }
        if merge && !overlaps {
            *self.groups.last_mut().expect("mergeable group") += 1;
        } else {
            self.groups.push(1);
        }

        self.ordered
            .push((path, Slot::Candidate(self.demands.len())));
        self.demands.push(Demand { candidate, span });
        if self.demands.len() == WORKERS {
            self.flush(pool, output)?;
        }
        Ok(())
    }

    pub(super) fn flush(
        &mut self,
        pool: &mut Pool<'_, '_>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        if self.demands.is_empty() {
            return Ok(());
        }
        output.check()?;
        let parallel = pool.start(self.groups.len());
        let mut demands = self.demands.drain(..);
        let mut jobs = Vec::with_capacity(demands.len());
        let mut merged = Vec::new();
        for (worker, count) in self.groups.drain(..).enumerate() {
            if count == 1 {
                let Demand { candidate, .. } = demands.next().expect("scheduled candidate");
                let content = candidate.content;
                let job = if parallel {
                    pool.dispatch(worker, candidate)?
                } else {
                    Job::Owner(candidate)
                };
                jobs.push((content, job));
                continue;
            }

            let group = merged.len();
            let mut spans = Vec::with_capacity(count);
            for (index, Demand { candidate, span }) in demands.by_ref().take(count).enumerate() {
                spans.push(span);
                jobs.push((
                    candidate.content,
                    Job::Merged {
                        candidate,
                        group,
                        index,
                    },
                ));
            }
            let read = if parallel {
                Merge::Running(pool.dispatch_merge(worker, spans)?)
            } else {
                Merge::Owner(spans)
            };
            merged.push(read);
        }
        for (path, slot) in self.ordered.drain(..) {
            output.check()?;
            let decision = match slot {
                Slot::Known => true,
                Slot::Candidate(index) => {
                    let (content, job) = &mut jobs[index];
                    job.decision(*content, pool.search, &mut merged, output)?
                }
            };
            emit_match(path, decision, output)?;
        }
        Ok(())
    }
}
