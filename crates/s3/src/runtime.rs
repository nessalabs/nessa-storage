use std::{
    future::Future,
    io::{self, ErrorKind},
    sync::mpsc,
    time::Duration,
};

use tokio::{
    runtime::{Builder, Runtime},
    time::{Instant, timeout_at},
};

pub(super) struct RequestRuntime {
    runtime: Option<Runtime>,
    timeout: Duration,
}

impl RequestRuntime {
    pub fn new(timeout: Duration) -> io::Result<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
            timeout,
        })
    }

    pub fn run<T: Send + 'static>(
        &self,
        request: impl Future<Output = io::Result<T>> + Send + 'static,
    ) -> io::Result<T> {
        let deadline = Instant::now() + self.timeout;
        let (sender, receiver) = mpsc::sync_channel(1);
        self.runtime
            .as_ref()
            .expect("active request runtime")
            .spawn(async move {
                let result = timeout_at(deadline, request).await.unwrap_or_else(|_| {
                    Err(io::Error::new(ErrorKind::TimedOut, "S3 request timed out"))
                });
                let _ = sender.send(result);
            });
        receiver
            .recv()
            .map_err(|_| io::Error::other("S3 request task stopped"))?
    }
}

impl Drop for RequestRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
