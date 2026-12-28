use std::{
    io::{self, ErrorKind},
    net::Shutdown,
    os::unix::net::UnixStream,
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use nessa_storage_project::coordinated::{Client, Fault, Request, Response};

mod codec;
mod frame;
mod server;
mod socket;
#[cfg(test)]
mod tests;

pub(super) use server::serve;
pub(super) use socket::BoundSocket;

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
    pub(super) fn connect(path: &Path) -> io::Result<Self> {
        let deadline = Instant::now() + FRAME_TIMEOUT;
        let stream = socket::connect(path, deadline)?;
        heartbeat(&stream, deadline)?;
        Self::from_stream(stream, HEARTBEAT, FRAME_TIMEOUT, REQUEST_TIMEOUT)
    }

    fn from_stream(
        stream: UnixStream,
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        request_timeout: Duration,
    ) -> io::Result<Self> {
        let control = stream.try_clone()?;
        let connection = Arc::new(Mutex::new(Connection {
            stream: Some(stream),
            sequence: 1,
            request_timeout,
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
}

impl Connection {
    fn call(&mut self, request: &Request) -> Result<Response, Fault> {
        let Some(stream) = &self.stream else {
            return Err(Fault::Disconnected);
        };
        let body = codec::encode_request(self.sequence, request).map_err(|_| Fault::Invalid)?;
        let result = self.exchange(stream, request, &body);
        match result {
            Ok(response) if response != Err(Fault::Disconnected) => {
                if let Some(next) = self.sequence.checked_add(1) {
                    self.sequence = next;
                } else {
                    self.fence();
                }
                response
            }
            _ => {
                self.fence();
                Err(Fault::Disconnected)
            }
        }
    }

    fn exchange(
        &self,
        stream: &UnixStream,
        request: &Request,
        body: &[u8],
    ) -> io::Result<Result<Response, Fault>> {
        let deadline = Instant::now() + self.request_timeout;
        frame::write_frame(stream, body, deadline)?;
        let reply = frame::read_frame(stream, deadline)?;
        let (sequence, response) = codec::decode_response(&reply)?;
        if sequence != self.sequence {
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
        if let Some(stream) = self.stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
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
