use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Condvar, Mutex, mpsc};

use fuser::{FileHandle, INodeNo};

use super::Project;

const MAX_GROUP: usize = 32;

pub(super) type FlushKey = (INodeNo, FileHandle);
pub(super) type FlushResult = Result<(), Arc<io::Error>>;

#[derive(Default)]
pub(super) struct FlushQueue {
    queue: Mutex<Queue>,
    changed: Condvar,
}

#[derive(Default)]
struct Queue {
    pending: VecDeque<Request>,
    active: bool,
    next: u64,
    admit: u64,
}

struct Request {
    ticket: u64,
    key: FlushKey,
    done: mpsc::Sender<FlushResult>,
}

#[cfg(test)]
impl FlushQueue {
    pub(super) fn queued_count(&self) -> u64 {
        self.queue.lock().unwrap().next
    }

    pub(super) fn wait_for_pending(&self, count: usize) {
        let waiting = self.queue.lock().unwrap();
        let (waiting, _) = self
            .changed
            .wait_timeout_while(waiting, std::time::Duration::from_secs(10), |queue| {
                queue.pending.len() < count
            })
            .unwrap();
        assert_eq!(waiting.pending.len(), count);
    }
}

impl Project {
    pub(super) fn flush(&self, ino: INodeNo, id: FileHandle) -> io::Result<()> {
        if self
            .state
            .try_lock()
            .is_ok_and(|state| state.clean_read_only_handle(ino, id))
        {
            return Ok(());
        }
        self.queue_flush(ino, id)
    }

    pub(super) fn queue_flush(&self, ino: INodeNo, id: FileHandle) -> io::Result<()> {
        let (done, result) = mpsc::channel();
        let queue = &self.flushes;
        let mut waiting = queue.queue.lock().unwrap();
        let ticket = waiting.next;
        waiting.next = waiting.next.wrapping_add(1);
        while waiting.admit != ticket || waiting.pending.len() == MAX_GROUP {
            waiting = queue.changed.wait(waiting).unwrap();
        }
        waiting.pending.push_back(Request {
            ticket,
            key: (ino, id),
            done,
        });
        waiting.admit = waiting.admit.wrapping_add(1);
        queue.changed.notify_all();
        loop {
            if let Ok(outcome) = result.try_recv() {
                return outcome.map_err(|error| {
                    error.raw_os_error().map_or_else(
                        || io::Error::new(error.kind(), error),
                        io::Error::from_raw_os_error,
                    )
                });
            }
            if !waiting.active && waiting.pending.front().is_some_and(|r| r.ticket == ticket) {
                waiting.active = true;
                drop(waiting);
                self.drain_flushes();
                waiting = queue.queue.lock().unwrap();
            } else {
                waiting = queue.changed.wait(waiting).unwrap();
            }
        }
    }

    fn drain_flushes(&self) {
        let queue = &self.flushes;
        let mut state = self.state.lock().unwrap();
        let group = std::mem::take(&mut queue.queue.lock().unwrap().pending);
        queue.changed.notify_all();
        let (outcomes, conflicts) =
            state.stage_flushes(&self.workspace, group.iter().map(|request| request.key));
        drop(state);
        let mut waiting = queue.queue.lock().unwrap();
        for (request, outcome) in group.into_iter().zip(outcomes) {
            let _ = request.done.send(outcome);
        }
        waiting.active = false;
        queue.changed.notify_all();
        drop(waiting);
        self.report_conflicts(conflicts);
    }
}
