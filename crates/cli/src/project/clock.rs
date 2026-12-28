use std::{
    thread,
    time::{Duration, Instant},
};

#[cfg(target_os = "linux")]
use nix::time::{ClockId, clock_gettime};

use nessa_storage_project::coordinated::{Fault, LeaseClock};

pub(super) struct ServerClock(Instant);

impl Default for ServerClock {
    fn default() -> Self {
        Self(Instant::now())
    }
}

impl LeaseClock for ServerClock {
    fn now(&self) -> Result<Duration, Fault> {
        Instant::now()
            .checked_duration_since(self.0)
            .ok_or(Fault::Io)
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        thread::sleep(delay);
        Ok(())
    }

    fn wait_for_return(&self, delay: Duration) -> Result<(), Fault> {
        self.wait(delay.min(Duration::from_millis(2)))
    }
}

#[cfg(target_os = "linux")]
pub(super) struct ClientClock;

#[cfg(target_os = "linux")]
impl LeaseClock for ClientClock {
    fn now(&self) -> Result<Duration, Fault> {
        let time = clock_gettime(ClockId::CLOCK_BOOTTIME).map_err(|_| Fault::Io)?;
        let seconds = u64::try_from(time.tv_sec()).map_err(|_| Fault::Io)?;
        let nanos = u32::try_from(time.tv_nsec()).map_err(|_| Fault::Io)?;
        if nanos >= 1_000_000_000 {
            return Err(Fault::Io);
        }
        Ok(Duration::new(seconds, nanos))
    }

    fn wait(&self, _: Duration) -> Result<(), Fault> {
        Err(Fault::Unsupported)
    }
}
