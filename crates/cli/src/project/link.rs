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

mod codec;
mod frame;
mod server;
mod socket;
#[cfg(test)]
mod tests;

pub(super) use server::serve;
pub(super) use socket::BoundSocket;

const PROTOCOL_VERSION: &[u8] = b"nessa-storage-coordinator/2";
const HEARTBEAT: Duration = Duration::from_secs(3);
const IDLE_TIMEOUT: Duration = Duration::from_secs(12);
const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

pub(super) struct Remote {
    connection: Arc<Mutex<Connection>>,
    control: UnixStream,
    stop: mpsc::Sender<()>,
    heartbeat: Option<JoinHandle<()>>,
}

impl Remote {
    pub(super) fn connect(path: &Path, clock: Option<Arc<dyn LeaseClock>>) -> io::Result<Self> {
        let deadline = Instant::now() + FRAME_TIMEOUT;
        let stream = socket::connect(path, deadline)?;
        handshake(&stream, deadline)?;
        Self::from_stream(stream, HEARTBEAT, FRAME_TIMEOUT, REQUEST_TIMEOUT, clock)
    }

    fn from_stream(
        stream: UnixStream,
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        request_timeout: Duration,
        clock: Option<Arc<dyn LeaseClock>>,
    ) -> io::Result<Self> {
        let control = stream.try_clone()?;
        let connection = Arc::new(Mutex::new(Connection {
            stream: Some(stream),
            sequence: 1,
            request_timeout,
            cache: ReadCache::new(clock),
        }));
        let peer = Arc::clone(&connection);
        let (stop, stopped) = mpsc::channel();
        let heartbeat = thread::Builder::new()
            .name("nessa-coordinator-heartbeat".into())
            .spawn(move || {
                while let Err(mpsc::RecvTimeoutError::Timeout) =
                    stopped.recv_timeout(heartbeat_interval)
                {
                    let Ok(mut connection) = peer.try_lock() else {
                        continue;
                    };
                    let Some(stream) = &connection.stream else {
                        break;
                    };
                    if heartbeat(stream, Instant::now() + heartbeat_timeout).is_err() {
                        connection.fence();
                        break;
                    }
                }
            })?;
        Ok(Self {
            connection,
            control,
            stop,
            heartbeat: Some(heartbeat),
        })
    }
}

impl Client for Remote {
    fn call(&self, request: &Request) -> Result<Response, Fault> {
        let Ok(mut connection) = self.connection.lock() else {
            let _ = self.control.shutdown(Shutdown::Both);
            return Err(Fault::Disconnected);
        };
        connection.call(request)
    }
}

impl Drop for Remote {
    fn drop(&mut self) {
        let _ = self.stop.send(());
        let _ = self.control.shutdown(Shutdown::Both);
        if let Some(heartbeat) = self.heartbeat.take() {
            let _ = heartbeat.join();
        }
    }
}

struct Connection {
    stream: Option<UnixStream>,
    sequence: u64,
    request_timeout: Duration,
    cache: ReadCache,
}

impl Connection {
    fn call(&mut self, request: &Request) -> Result<Response, Fault> {
        let Some(stream) = &self.stream else {
            return Err(Fault::Disconnected);
        };
        let sequence = self.sequence;
        let mut next = Some(sequence);
        let response = self.cache.call(request, |wire_request| {
            let body = codec::encode_request(sequence, wire_request).map_err(|_| Fault::Invalid)?;
            let result =
                Self::exchange(stream, wire_request, &body, sequence, self.request_timeout);
            match result {
                Ok(response) => {
                    next = sequence.checked_add(1);
                    response
                }
                Err(_) => Err(Fault::Disconnected),
            }
        });
        match next {
            Some(next) if response != Err(Fault::Disconnected) => self.sequence = next,
            _ => self.fence(),
        }
        response
    }

    fn exchange(
        stream: &UnixStream,
        request: &Request,
        body: &[u8],
        request_sequence: u64,
        request_timeout: Duration,
    ) -> io::Result<Result<Response, Fault>> {
        let deadline = Instant::now() + request_timeout;
        frame::write_frame(stream, body, deadline)?;
        let reply = frame::read_frame(stream, deadline)?;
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

fn heartbeat(stream: &UnixStream, deadline: Instant) -> io::Result<()> {
    frame::write_frame(stream, &[], deadline)?;
    if frame::read_frame(stream, deadline)?.is_empty() {
        Ok(())
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidData,
            "unexpected coordinator heartbeat response",
        ))
    }
}
