use std::borrow::Cow;
use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Write};
use std::os::fd::AsFd;
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use nessa_storage_mount::{SyncEvent, SyncEventSink};

const CAPACITY: usize = 16;
const DRAIN_TIMEOUT: Duration = Duration::from_millis(50);

#[derive(Default)]
struct Queue {
    events: VecDeque<SyncEvent>,
    finished: bool,
}

#[derive(Default)]
struct Output {
    queue: Mutex<Queue>,
    ready: Condvar,
}

impl Output {
    fn submit(&self, event: SyncEvent) {
        let mut queue = self.queue.lock().unwrap();
        if queue.finished || event == SyncEvent::Conflict && queue.events.contains(&event) {
            return;
        }
        if queue.events.len() == CAPACITY {
            let keep_attachment = matches!(
                queue.events.front(),
                Some(SyncEvent::Attached | SyncEvent::VolumeAttached(_))
            );
            queue.events.remove(usize::from(keep_attachment));
        }
        queue.events.push_back(event);
        self.ready.notify_one();
    }

    fn next(&self) -> Option<SyncEvent> {
        let queue = self.queue.lock().unwrap();
        let mut queue = self
            .ready
            .wait_while(queue, |queue| queue.events.is_empty() && !queue.finished)
            .unwrap();
        queue.events.pop_front()
    }

    fn finish(&self) {
        self.queue.lock().unwrap().finished = true;
        self.ready.notify_one();
    }
}

pub(super) struct Reporter {
    output: Arc<Output>,
    done: mpsc::Receiver<()>,
}

impl Reporter {
    pub(super) fn stdout() -> io::Result<Self> {
        let file = File::from(io::stdout().as_fd().try_clone_to_owned()?);
        Self::start(file)
    }

    fn start(mut writer: impl Write + Send + 'static) -> io::Result<Self> {
        let output = Arc::new(Output::default());
        let receiver = Arc::clone(&output);
        let (done, finished) = mpsc::channel();
        thread::Builder::new()
            .name("nessa-sync-events".into())
            .spawn(move || {
                while let Some(event) = receiver.next() {
                    if writer
                        .write_all(&line(event))
                        .and_then(|()| writer.flush())
                        .is_err()
                    {
                        break;
                    }
                }
                receiver.finish();
                let _ = done.send(());
            })?;
        Ok(Self {
            output,
            done: finished,
        })
    }

    pub(super) fn sink(&self) -> SyncEventSink {
        let output = Arc::clone(&self.output);
        Arc::new(move |event| output.submit(event))
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        self.output.finish();
        let _ = self.done.recv_timeout(DRAIN_TIMEOUT);
    }
}

fn line(event: SyncEvent) -> Cow<'static, [u8]> {
    let message: &[u8] = match event {
        SyncEvent::Attached => b"{\"sync\":\"attached\"}\n",
        SyncEvent::VolumeAttached([a, b, c, d, e, f, g, h]) => {
            return format!(
                "{{\"sync\":\"attached\",\"volume\":[{a},{b},{c},{d},{e},{f},{g},{h}]}}\n"
            )
            .into_bytes()
            .into();
        }
        SyncEvent::Connected => b"{\"sync\":\"connected\"}\n",
        SyncEvent::Retrying => b"{\"sync\":\"retrying\"}\n",
        SyncEvent::Conflict => b"{\"sync\":\"conflict\"}\n",
    };
    message.into()
}

#[cfg(test)]
mod tests;
