use std::io::{self, Write};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use super::Project;
use crate::{ProjectFinalSyncFailure, ProjectMountSetupFailure, SyncEvent};

const RETRY_CEILING: Duration = Duration::from_secs(5);

impl Project {
    pub(super) fn serve(
        &self,
        poll: Duration,
        serve: impl FnOnce(
            Self,
            Box<dyn FnOnce(Option<[u8; 8]>) -> io::Result<()> + '_>,
        ) -> io::Result<()>,
    ) -> io::Result<()> {
        thread::scope(|scope| {
            let (stop, stopped) = mpsc::channel();
            let poll_project = self.clone();
            let mut worker = None;
            let mut attached = false;
            let mounted = serve(
                self.clone(),
                Box::new(|volume| {
                    attached = true;
                    self.emit(volume.map_or(SyncEvent::Attached, SyncEvent::VolumeAttached));
                    worker = Some(
                        thread::Builder::new()
                            .name("nessa-project-sync".into())
                            .spawn_scoped(scope, move || poll_project.poll(stopped, poll))?,
                    );
                    Ok(())
                }),
            );
            if !attached {
                return mounted.map_err(ProjectMountSetupFailure::wrap);
            }
            let _ = stop.send(());
            let (mut previous, joined) = match worker.map(|worker| worker.join()) {
                Some(Ok(previous)) => (previous, Ok(())),
                Some(Err(_)) => (None, Err(io::Error::other("project sync thread panicked"))),
                None => (None, Ok(())),
            };
            let synced = self.sync(true);
            self.report_outcome(&mut previous, &synced);
            let served = mounted.and(joined);
            match synced {
                Ok(()) => served,
                Err(error) => Err(io::Error::new(
                    error.kind(),
                    ProjectFinalSyncFailure::new(error, served.err()),
                )),
            }
        })
    }

    fn poll(&self, stopped: mpsc::Receiver<()>, interval: Duration) -> Option<SyncEvent> {
        let mut previous = None;
        let mut previous_error = None;
        let mut delay = interval;
        while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(delay) {
            let result = self.sync(false);
            self.report_outcome(&mut previous, &result);
            delay = next_delay(interval, delay, result.is_ok());
            if self.events.is_none() {
                let error = result.err().map(|error| error.to_string());
                if let Some(error) = &error
                    && previous_error.as_ref() != Some(error)
                {
                    let _ = writeln!(io::stderr(), "Project sync failed: {error}");
                }
                previous_error = error;
            }
        }
        previous
    }

    fn report_outcome(&self, previous: &mut Option<SyncEvent>, result: &io::Result<()>) {
        let outcome = if result.is_ok() {
            SyncEvent::Connected
        } else {
            SyncEvent::Retrying
        };
        if *previous != Some(outcome) {
            *previous = Some(outcome);
            self.emit(outcome);
        }
    }

    pub(super) fn emit(&self, event: SyncEvent) {
        if let Some(report) = &self.events {
            report(event);
        }
    }
}

fn next_delay(interval: Duration, delay: Duration, succeeded: bool) -> Duration {
    if succeeded {
        return interval;
    }
    delay.saturating_mul(2).min(RETRY_CEILING.max(interval))
}

#[cfg(test)]
mod tests;
