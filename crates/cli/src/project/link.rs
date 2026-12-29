use std::{
    io::{self, ErrorKind},
    net::Shutdown,
    os::unix::net::UnixStream,
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use nessa_storage_project::coordinated::{
    Client, Fault, LeaseClock, Request, Response, cache::ReadCache,
};

mod audit;
mod codec;
mod direct;
mod frame;
mod pages;
mod recall;
mod server;
mod socket;
#[cfg(test)]
mod tests;

pub(super) use audit::ServiceScope;
pub(crate) use direct::{DirectSession, run_direct};
#[cfg(target_os = "linux")]
pub(super) use pages::MAX_PAGE_CACHE_MIB;
pub(crate) use pages::page_cache;
pub(super) use server::{serve, serve_scoped};
pub(super) use socket::BoundSocket;

const PROTOCOL_VERSION: &[u8] = b"nessa-storage-coordinator/7";
pub(super) const RECALL: &[u8] = b"recall";
const HEARTBEAT: Duration = Duration::from_secs(3);
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) struct Remote {
    connection: Arc<Mutex<Connection>>,
    control: Arc<UnixStream>,
    heartbeat: Option<(mpsc::SyncSender<()>, JoinHandle<()>)>,
}

impl Remote {
    #[cfg(test)]
    fn connect(path: &Path, clock: Option<Arc<dyn LeaseClock>>) -> io::Result<Self> {
        Self::connect_cached(path, clock, 0)
    }

    pub(super) fn connect_cached(
        path: &Path,
        clock: Option<Arc<dyn LeaseClock>>,
        mib: u32,
    ) -> io::Result<Self> {
        let cache = if mib == 0 {
            ReadCache::new(clock)
        } else {
            ReadCache::with_pages(clock, page_cache(mib)?)
        };
        let deadline = Instant::now() + FRAME_TIMEOUT;
        let stream = socket::connect(path, deadline)?;
        handshake(&stream, deadline)?;
        Self::from_stream_with_cache(stream, HEARTBEAT, FRAME_TIMEOUT, REQUEST_TIMEOUT, cache)
    }

    #[cfg(test)]
    fn from_stream(
        stream: UnixStream,
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        request_timeout: Duration,
        clock: Option<Arc<dyn LeaseClock>>,
    ) -> io::Result<Self> {
        Self::from_stream_with_cache(
            stream,
            heartbeat_interval,
            heartbeat_timeout,
            request_timeout,
            ReadCache::new(clock),
        )
    }

    fn from_stream_with_cache(
        stream: UnixStream,
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        request_timeout: Duration,
        cache: ReadCache,
    ) -> io::Result<Self> {
        let control = Arc::new(stream.try_clone()?);
        let connection = Arc::new(Mutex::new(Connection {
            stream: Some(stream),
            sequence: 1,
            request_timeout,
            cache,
            watch_until: None,
        }));
        let peer = Arc::clone(&connection);
        let socket = Arc::clone(&control);
        let (wake, signals) = mpsc::sync_channel(1);
        let heartbeat = thread::Builder::new()
            .name("nessa-coordinator-heartbeat".into())
            .spawn(move || {
                recall::maintain(
                    &peer,
                    &socket,
                    signals,
                    heartbeat_interval,
                    heartbeat_timeout,
                );
            })?;
        Ok(Self {
            connection,
            control,
            heartbeat: Some((wake, heartbeat)),
        })
    }
}

impl Client for Remote {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let Ok(mut connection) = self.connection.lock() else {
            let _ = self.control.shutdown(Shutdown::Both);
            return Err(Fault::Disconnected);
        };
        let previous_watch = connection.watch_until;
        let result = connection.call(request);
        let granted = connection.watch_until.is_some() && connection.watch_until != previous_watch;
        drop(connection);
        if granted && let Some((wake, _)) = &self.heartbeat {
            let _ = wake.try_send(());
        }
        result
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        if let Some((wake, heartbeat)) = self.heartbeat.take() {
            drop(wake);
            let _ = self.control.shutdown(Shutdown::Both);
            let _ = heartbeat.join();
        }
    }
}

struct Connection {
    stream: Option<UnixStream>,
    sequence: u64,
    request_timeout: Duration,
    cache: ReadCache,
    watch_until: Option<Instant>,
}

impl Connection {
    fn call(&mut self, request: &Request) -> Result<Response, Fault> {
        let Some(stream) = &self.stream else {
            return Err(Fault::Disconnected);
        };
        let deadline = Instant::now() + self.request_timeout;
        let sequence = self.sequence;
        let mut next = Some(sequence);
        let mut watch_until = self.watch_until;
        let response = self.cache.call(request, |wire_request| {
            let body = codec::encode_request(sequence, wire_request).map_err(|_| Fault::Invalid)?;
            let response = Self::exchange(stream, wire_request, &body, sequence, deadline)
                .map_err(|_| Fault::Disconnected)?;
            if matches!(request, Request::HandleBatch(..)) && response.is_err() {
                return Err(Fault::Disconnected);
            }
            next = sequence.checked_add(1);
            watch_until = response
                .as_ref()
                .ok()
                .and_then(Response::protection)
                .map(|window| Instant::now() + window);
            response
        });
        match next {
            Some(next) if response != Err(Fault::Disconnected) => {
                self.sequence = next;
                self.watch_until = watch_until;
            }
            _ => self.fence(),
        }
        response
    }

    fn exchange(
        stream: &UnixStream,
        request: &Request,
        body: &[u8],
        request_sequence: u64,
        deadline: Instant,
    ) -> io::Result<Result<Response, Fault>> {
        frame::write_frame(stream, body, deadline)?;
        let (reply, recalled) = recall::read_reply(stream, deadline)?;
        if recalled && request == &Request::YieldRead {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected coordinator recall while surrendering",
            ));
        }
        let (sequence, response) = codec::decode_response(&reply)?;
        if sequence != request_sequence {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected coordinator reply sequence",
            ));
        }
        if let Ok(response) = &response
            && !request.accepts(response)
        {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected coordinator reply for request",
            ));
        }
        Ok(response)
    }

    fn fence(&mut self) {
        self.cache.clear();
        self.watch_until = None;
        if let Some(stream) = self.stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

fn handshake(stream: &UnixStream, deadline: Instant) -> io::Result<()> {
    frame::write_frame(stream, PROTOCOL_VERSION, deadline)?;
    require_protocol(&frame::read_frame(stream, deadline)?)
}

fn require_protocol(body: &[u8]) -> io::Result<()> {
    if body == PROTOCOL_VERSION {
        Ok(())
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidData,
            "incompatible coordinator protocol",
        ))
    }
}
