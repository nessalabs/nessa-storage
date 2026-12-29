use std::{
    io::{self, ErrorKind},
    os::unix::net::UnixStream,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use nessa_storage_core::project::MAX_FILE_BYTES;
use nessa_storage_project::coordinated::{
    Client, Fault, MAX_IO,
    direct::{DirectRequest, Item, Output},
};

use super::{
    FRAME_TIMEOUT, HEARTBEAT, REQUEST_TIMEOUT,
    audit::{self, Protocol},
    codec::{Writer, fault_tag, invalid_frame},
    frame, socket,
};
use protocol::{BYTES, DONE, FAULT, MATCHES, MAX_REPLY, PATH_BATCH, PROGRESS, ROWS, Reply};

mod protocol;
#[cfg(test)]
mod tests;

pub(super) const HELLO: &[u8] = b"nessa-storage-direct/1";
pub(super) const SESSION_HELLO: &[u8] = b"nessa-storage-agent/1";
const PEER_CHECK_INTERVAL: Duration = Duration::from_millis(10);

pub(crate) fn run_direct(
    socket_path: &Path,
    request: &DirectRequest,
    output: &mut dyn Output,
) -> io::Result<()> {
    let body = protocol::encode_request(request)?;
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let stream = socket::connect(socket_path, deadline)?;
    handshake(&stream, deadline, HELLO)?;
    exchange(&stream, &body, request, output, None)
}

pub(crate) struct DirectSession {
    pending: Option<(UnixStream, u64)>,
}

impl DirectSession {
    pub(crate) const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

    pub(crate) fn connect(socket_path: &Path) -> io::Result<Self> {
        let deadline = Instant::now() + FRAME_TIMEOUT;
        let stream = socket::connect(socket_path, deadline)?;
        Self::negotiate(stream, deadline)
    }

    fn negotiate(stream: UnixStream, deadline: Instant) -> io::Result<Self> {
        handshake(&stream, deadline, SESSION_HELLO)?;
        Ok(Self {
            pending: Some((stream, 1)),
        })
    }

    pub(crate) fn request(
        &mut self,
        request: &DirectRequest,
        output: &mut dyn Output,
    ) -> io::Result<()> {
        let (stream, sequence) = self
            .pending
            .take()
            .ok_or_else(|| fault_error(Fault::Disconnected))?;
        let body = protocol::encode_request(request)?;
        exchange(&stream, &body, request, output, Some(sequence))?;
        self.pending = sequence.checked_add(1).map(|next| (stream, next));
        Ok(())
    }
}

fn handshake(stream: &UnixStream, deadline: Instant, hello: &[u8]) -> io::Result<()> {
    frame::write_frame(stream, hello, deadline)?;
    if frame::read_frame_bounded(stream, deadline, hello.len())? != hello {
        return Err(invalid_frame());
    }
    Ok(())
}

fn exchange(
    stream: &UnixStream,
    body: &[u8],
    request: &DirectRequest,
    output: &mut dyn Output,
    sequence: Option<u64>,
) -> io::Result<()> {
    let deadline = Instant::now() + FRAME_TIMEOUT;
    frame::write_frame(stream, body, deadline)?;
    if let DirectRequest::Put { data, .. } = request {
        frame::write_frame(stream, data, deadline).map_err(uncertain_put)?;
    }

    let result = receive(stream, request, output, sequence);
    match (request, result) {
        (DirectRequest::Put { .. }, Err(error)) => Err(uncertain_put(error)),
        (DirectRequest::Put { .. }, Ok(Some(Fault::Disconnected))) => {
            Err(uncertain_put(fault_error(Fault::Disconnected)))
        }
        (_, Err(error)) => Err(error),
        (_, Ok(Some(fault))) => Err(fault_error(fault)),
        (_, Ok(None)) => Ok(()),
    }
}

fn receive(
    stream: &UnixStream,
    request: &DirectRequest,
    output: &mut dyn Output,
    sequence: Option<u64>,
) -> io::Result<Option<Fault>> {
    if let Some(sequence) = sequence {
        let expected = protocol::acknowledgment(sequence);
        let body = frame::read_incoming_bounded(
            stream,
            Instant::now() + REQUEST_TIMEOUT,
            FRAME_TIMEOUT,
            expected.len(),
        )?;
        if body != expected {
            return Err(invalid_frame());
        }
    }
    let (limit, mut remaining) = match request {
        DirectRequest::Cat { offset, length, .. } => {
            let available = (MAX_FILE_BYTES as u64).saturating_sub(*offset);
            (MAX_REPLY, length.unwrap_or(available).min(available))
        }
        DirectRequest::List { .. } | DirectRequest::Search { .. } => (PATH_BATCH, 0),
        DirectRequest::Put { .. } => (2, 0),
    };
    let mut last_path = String::new();
    loop {
        let body = frame::read_incoming_bounded(
            stream,
            Instant::now() + REQUEST_TIMEOUT,
            FRAME_TIMEOUT,
            limit,
        )
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("direct response ended before terminal status ({error})"),
            )
        })?;
        match protocol::read_reply(&body, request, &mut last_path)? {
            Reply::Done => return Ok(None),
            Reply::Progress => {}
            Reply::Fault(fault) => return Ok(Some(fault)),
            Reply::Bytes(bytes) => {
                remaining = remaining
                    .checked_sub(bytes.len() as u64)
                    .ok_or_else(invalid_frame)?;
                output.emit(Item::Bytes(bytes)).map_err(fault_error)?;
            }
            Reply::Items(items) => {
                for item in items {
                    output.emit(item).map_err(fault_error)?;
                }
            }
        }
    }
}

pub(super) fn serve(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    audit: Option<audit::Session<'_>>,
) -> io::Result<()> {
    frame::write_frame(stream, HELLO, Instant::now() + FRAME_TIMEOUT)?;
    serve_command(stream, session, stopped, None, audit).map(|_| ())
}

pub(super) fn serve_session(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    idle_timeout: Duration,
    audit: Option<audit::Session<'_>>,
) -> io::Result<()> {
    frame::write_frame(stream, SESSION_HELLO, Instant::now() + FRAME_TIMEOUT)?;
    for sequence in 1..=u64::MAX {
        if !frame::readable(stream, idle_timeout)? {
            return Err(ErrorKind::TimedOut.into());
        }
        if stopped.load(Ordering::Acquire)
            || serve_command(stream, session, stopped, Some(sequence), audit)?.is_err()
        {
            return Ok(());
        }
    }
    Ok(())
}

fn serve_command(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    sequence: Option<u64>,
    audit: Option<audit::Session<'_>>,
) -> io::Result<Result<(), Fault>> {
    let deadline = Instant::now() + FRAME_TIMEOUT;
    let mut request = protocol::read_header(stream, deadline)?;
    let kind = if sequence.is_some() {
        Protocol::Agent
    } else {
        Protocol::Direct
    };
    let span = audit
        .map(|audit| audit.start(kind, audit::direct_operation(&request)))
        .transpose()?;
    let mut execution = None;
    let delivery = (|| {
        protocol::complete_request(stream, deadline, &mut request)?;
        dispatch_command(stream, session, stopped, sequence, &request, &mut execution)
    })();
    if let Some(span) = span {
        span.finish(execution, delivery.as_ref().map(|_| ()));
    }
    delivery
}

fn dispatch_command(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    sequence: Option<u64>,
    request: &DirectRequest,
    execution: &mut Option<Result<(), Fault>>,
) -> io::Result<Result<(), Fault>> {
    if let Some(sequence) = sequence {
        frame::write_frame(
            stream,
            &protocol::acknowledgment(sequence),
            Instant::now() + FRAME_TIMEOUT,
        )?;
    }
    let tag = match request {
        DirectRequest::List { .. } => ROWS,
        DirectRequest::Search { .. } => MATCHES,
        DirectRequest::Cat { .. } => BYTES,
        DirectRequest::Put { .. } => DONE,
    };
    let mut output = SocketOutput {
        stream,
        stopped,
        tag,
        batch: Writer(Vec::new()),
        failure: None,
        last_write: Instant::now(),
        next_check: Instant::now(),
    };
    let result = output.check().and_then(|()| {
        let result = session.direct(request, &mut output);
        *execution = Some(result);
        result
    });
    if let Some(error) = output.failure {
        return Err(error);
    }
    output.flush()?;
    output.ensure_open()?;
    let terminal = match result {
        Ok(()) => &[DONE][..],
        Err(fault) => &[FAULT, fault_tag(fault)][..],
    };
    frame::write_frame(stream, terminal, Instant::now() + FRAME_TIMEOUT)?;
    Ok(result)
}

struct SocketOutput<'a> {
    stream: &'a UnixStream,
    stopped: &'a AtomicBool,
    tag: u8,
    batch: Writer,
    failure: Option<io::Error>,
    last_write: Instant,
    next_check: Instant,
}

impl SocketOutput<'_> {
    fn ensure_open(&self) -> io::Result<()> {
        if self.stopped.load(Ordering::Acquire) || frame::readable(self.stream, Duration::ZERO)? {
            return Err(io::Error::new(
                ErrorKind::ConnectionAborted,
                "direct connection closed or sent another request",
            ));
        }
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        if !self.batch.0.is_empty() {
            frame::write_frame(self.stream, &self.batch.0, Instant::now() + FRAME_TIMEOUT)?;
            self.batch.0.clear();
            self.last_write = Instant::now();
        }
        Ok(())
    }

    fn progress(&mut self) -> io::Result<()> {
        let now = Instant::now();
        if now < self.next_check {
            return Ok(());
        }
        self.next_check = now + PEER_CHECK_INTERVAL;
        self.ensure_open()?;
        if self.tag != DONE && now.duration_since(self.last_write) >= HEARTBEAT {
            if self.batch.0.is_empty() {
                self.batch.byte(PROGRESS);
            }
            self.flush()?;
        }
        Ok(())
    }

    fn write_item(&mut self, item: Item<'_>) -> io::Result<()> {
        match item {
            Item::Listing { .. } if self.tag == ROWS => {}
            Item::Match(_) if self.tag == MATCHES => {}
            Item::Bytes(bytes)
                if self.tag == BYTES && !bytes.is_empty() && bytes.len() <= MAX_IO =>
            {
                self.batch.byte(BYTES);
                self.batch.0.extend_from_slice(bytes);
                return self.flush();
            }
            _ => return Err(invalid_frame()),
        }

        let previous = self.batch.0.len();
        if previous == 0 {
            self.batch.byte(self.tag);
        }
        protocol::write_item(&mut self.batch, item)?;
        if self.batch.0.len() > PATH_BATCH {
            let item = self.batch.0.split_off(previous);
            self.flush()?;
            self.batch.byte(self.tag);
            self.batch.0.extend_from_slice(&item);
        }
        Ok(())
    }

    fn record(&mut self, result: io::Result<()>) -> Result<(), Fault> {
        result.map_err(|error| {
            self.failure.get_or_insert(error);
            Fault::Disconnected
        })
    }
}

impl Output for SocketOutput<'_> {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        let result = self.write_item(item);
        self.record(result)
    }

    fn check(&mut self) -> Result<(), Fault> {
        let result = self.progress();
        self.record(result)
    }
}

fn uncertain_put(error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("direct put publication is uncertain ({error})"),
    )
}

fn fault_error(fault: Fault) -> io::Error {
    let (kind, message) = match fault {
        Fault::Missing => (ErrorKind::NotFound, "project path does not exist"),
        Fault::Exists => (ErrorKind::AlreadyExists, "entry already exists"),
        Fault::NotDirectory => (ErrorKind::NotADirectory, "project path is not a directory"),
        Fault::IsDirectory => (ErrorKind::IsADirectory, "project path is a directory"),
        Fault::NotEmpty => (
            ErrorKind::DirectoryNotEmpty,
            "project directory is not empty",
        ),
        Fault::Invalid => (ErrorKind::InvalidInput, "invalid direct request"),
        Fault::TooLarge => (
            ErrorKind::InvalidInput,
            "direct request exceeds its size limit",
        ),
        Fault::Denied => (ErrorKind::PermissionDenied, "direct request denied"),
        Fault::Disconnected => (
            ErrorKind::ConnectionAborted,
            "coordinator disconnected or fenced",
        ),
        Fault::Unsupported => (
            ErrorKind::Unsupported,
            "coordinator does not support the direct request",
        ),
        Fault::Full => (ErrorKind::StorageFull, "project storage is full"),
        Fault::Busy => (ErrorKind::ResourceBusy, "project storage is busy"),
        Fault::BadHandle | Fault::Stale | Fault::Io => {
            return io::Error::other(format!("direct command failed ({fault:?})"));
        }
    };
    io::Error::new(kind, message)
}
