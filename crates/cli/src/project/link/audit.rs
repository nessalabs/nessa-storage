use std::{
    fs::File,
    io::{self, ErrorKind, Read},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use nessa_storage_project::coordinated::{Fault, Request, Response, direct::DirectRequest};
use nix::{errno::Errno, unistd::write};
use serde::Serialize;

#[cfg(test)]
mod tests;

const QUEUE_CAPACITY: usize = 1024;

#[derive(Serialize)]
pub(crate) struct ServiceScope {
    pub tenant: String,
    pub project: String,
    pub fork: Option<String>,
    pub base: Option<u64>,
    #[serde(skip)]
    pub trace_mount_reads: bool,
}

pub(super) trait Source: Send + Sync {
    fn nonce(&self) -> io::Result<u128>;
    fn elapsed(&self) -> Duration;
}

pub(super) type Sink = dyn FnMut(&[u8]) -> io::Result<()> + Send;

pub(super) struct SystemSource(Instant);

impl SystemSource {
    pub(super) fn new() -> Self {
        Self(Instant::now())
    }
}

impl Source for SystemSource {
    fn nonce(&self) -> io::Result<u128> {
        let mut bytes = [0; 16];
        File::open("/dev/urandom")?.read_exact(&mut bytes)?;
        Ok(u128::from_be_bytes(bytes))
    }

    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

pub(super) fn stderr(mut bytes: &[u8]) -> io::Result<()> {
    let stderr = io::stderr();
    while !bytes.is_empty() {
        match write(&stderr, bytes) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(written) => bytes = &bytes[written..],
            Err(Errno::EINTR) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn encode(
    scope: &ServiceScope,
    server: &str,
    record: &Record,
    dropped: u64,
) -> io::Result<Vec<u8>> {
    #[derive(Serialize)]
    struct Entry<'a> {
        scope: &'a ServiceScope,
        server: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        request_id: Option<String>,
        dropped_events: u64,
        #[serde(flatten)]
        record: &'a Record,
    }

    let request_id = match record {
        Record::RequestStarted { context } | Record::RequestFinished { context, .. } => {
            Some(format!("{}-{}", server, context.request))
        }
        Record::PublicationFailed { .. } | Record::ServerFailed { .. } => None,
    };

    let mut bytes = Vec::new();
    serde_json::to_writer(
        &mut bytes,
        &Entry {
            scope,
            server,
            request_id,
            dropped_events: dropped,
            record,
        },
    )?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub(super) struct Audit {
    source: Box<dyn Source>,
    trace_mount_reads: bool,
    sessions: AtomicU64,
    requests: AtomicU64,
    records: mpsc::SyncSender<Record>,
    dropped: Arc<AtomicU64>,
}

impl Audit {
    pub(super) fn new(
        scope: ServiceScope,
        source: impl Source + 'static,
        mut sink: Box<Sink>,
    ) -> io::Result<(Self, mpsc::Receiver<()>)> {
        let trace_mount_reads = scope.trace_mount_reads;
        let server = format!("{:032x}", source.nonce()?);
        let (records, pending) = mpsc::sync_channel(QUEUE_CAPACITY);
        let (done, drained) = mpsc::channel();
        let dropped = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&dropped);
        thread::Builder::new()
            .name("nessa-coordinator-audit".into())
            .spawn(move || {
                for record in pending {
                    let lost = observed.swap(0, Ordering::Relaxed);
                    if encode(&scope, &server, &record, lost)
                        .and_then(|bytes| sink(&bytes))
                        .is_err()
                    {
                        count_dropped(&observed, lost.saturating_add(1));
                    }
                }
                let _ = done.send(());
            })?;
        Ok((
            Self {
                source: Box::new(source),
                trace_mount_reads,
                sessions: AtomicU64::new(1),
                requests: AtomicU64::new(1),
                records,
                dropped,
            },
            drained,
        ))
    }

    fn record(&self, record: Record) {
        if self.records.try_send(record).is_err() {
            count_dropped(&self.dropped, 1);
        }
    }

    pub(super) fn publication_failed(&self, fault: Fault, phase: PublicationPhase) {
        self.record(Record::PublicationFailed {
            phase,
            fault: fault_code(fault),
            elapsed_ns: nanoseconds(self.source.elapsed()),
        });
    }

    pub(super) fn server_failed(&self, kind: ErrorKind) {
        self.record(Record::ServerFailed {
            error: error_code(kind),
            elapsed_ns: nanoseconds(self.source.elapsed()),
        });
    }

    pub(super) fn session(&self) -> io::Result<Session<'_>> {
        Ok(Session {
            audit: self,
            id: next(&self.sessions)?,
        })
    }
}

fn next(counter: &AtomicU64) -> io::Result<u64> {
    counter
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| io::Error::other("scoped audit identity exhausted"))
}

fn count_dropped(counter: &AtomicU64, count: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |dropped| {
        Some(dropped.saturating_add(count))
    });
}

#[derive(Clone, Copy)]
pub(super) struct Session<'a> {
    audit: &'a Audit,
    id: u64,
}

impl<'a> Session<'a> {
    pub(super) fn start(self, protocol: Protocol, operation: &'static str) -> io::Result<Span<'a>> {
        self.start_operation(protocol, operation, true)
    }

    pub(super) fn start_mount_request(self, request: &Request) -> io::Result<MountSpans<'a>> {
        let operation = match request {
            Request::Browse(_, inner) => inner,
            request => request,
        };
        match operation {
            Request::HandleBatch(operations) => operations
                .iter()
                .map(|operation| self.start_mount(&operation.request()))
                .collect::<io::Result<_>>()
                .map(MountSpans::Batch),
            _ => self.start_mount(request).map(MountSpans::Single),
        }
    }

    pub(super) fn start_mount(self, request: &Request) -> io::Result<Span<'a>> {
        let operation = match request {
            Request::Browse(_, inner) => inner,
            request => request,
        };
        let routine = operation.browsable()
            || matches!(
                operation,
                Request::Attr { .. }
                    | Request::Forget { .. }
                    | Request::Read { .. }
                    | Request::Stat
                    | Request::YieldRead
            );
        self.start_operation(
            Protocol::Mount,
            mount_operation(operation),
            self.audit.trace_mount_reads || !routine,
        )
    }

    fn start_operation(
        self,
        protocol: Protocol,
        operation: &'static str,
        emit_success: bool,
    ) -> io::Result<Span<'a>> {
        let started = self.audit.source.elapsed();
        let context = Context {
            session: self.id,
            request: next(&self.audit.requests)?,
            protocol,
            operation,
            started_ns: nanoseconds(started),
        };
        if emit_success {
            self.audit.record(Record::RequestStarted { context });
        }
        Ok(Span {
            audit: self.audit,
            context,
            started,
            emit_success,
        })
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Protocol {
    Mount,
    Direct,
    Agent,
}

pub(super) enum MountSpans<'a> {
    Single(Span<'a>),
    Batch(Vec<Span<'a>>),
}

impl MountSpans<'_> {
    pub(super) fn finish(
        self,
        response: Option<&Result<Response, Fault>>,
        delivery: Result<(), &io::Error>,
    ) {
        let execution = response.map(|response| match response {
            Ok(Response::Browsed { reply, .. })
                if matches!(reply.as_ref(), Response::MissingChild) =>
            {
                Err(Fault::Missing)
            }
            Ok(_) => Ok(()),
            Err(fault) => Err(*fault),
        });
        match self {
            Self::Single(span) => span.finish(execution, delivery),
            Self::Batch(spans) => {
                let reply = match response {
                    Some(Ok(Response::Browsed { reply, .. })) => Some(reply.as_ref()),
                    Some(Ok(reply)) => Some(reply),
                    _ => None,
                };
                if let Some(Response::Handles(replies)) = reply
                    && replies.len() == spans.len()
                {
                    for (span, reply) in spans.into_iter().zip(replies) {
                        span.finish(
                            Some(reply.as_ref().map(|_| ()).map_err(|fault| *fault)),
                            delivery,
                        );
                    }
                } else {
                    for span in spans {
                        span.finish(execution, delivery);
                    }
                }
            }
        }
    }
}

pub(super) struct Span<'a> {
    audit: &'a Audit,
    context: Context,
    started: Duration,
    emit_success: bool,
}

impl Span<'_> {
    pub(super) fn finish(
        self,
        execution: Option<Result<(), Fault>>,
        delivery: Result<(), &io::Error>,
    ) {
        if !self.emit_success && execution == Some(Ok(())) && delivery.is_ok() {
            return;
        }
        self.audit.record(Record::RequestFinished {
            context: self.context,
            finish: Finish {
                duration_ns: nanoseconds(self.audit.source.elapsed().saturating_sub(self.started)),
                outcome: match execution {
                    Some(Ok(())) => "succeeded",
                    Some(Err(_)) => "fault",
                    None => "not_run",
                },
                fault: execution.and_then(Result::err).map(fault_code),
                delivery: delivery.map_or_else(|error| error_code(error.kind()), |()| "delivered"),
            },
        });
    }
}

fn error_code(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::InvalidData | ErrorKind::InvalidInput => "invalid",
        ErrorKind::TimedOut => "timed_out",
        ErrorKind::BrokenPipe
        | ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::UnexpectedEof => "disconnected",
        _ => "io",
    }
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum PublicationPhase {
    Background,
    Shutdown,
}

fn nanoseconds(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

#[derive(Serialize)]
#[serde(tag = "event")]
enum Record {
    #[serde(rename = "scoped_request_started")]
    RequestStarted {
        #[serde(flatten)]
        context: Context,
    },
    #[serde(rename = "scoped_request_finished")]
    RequestFinished {
        #[serde(flatten)]
        context: Context,
        #[serde(flatten)]
        finish: Finish,
    },
    #[serde(rename = "scoped_publication_failed")]
    PublicationFailed {
        phase: PublicationPhase,
        fault: &'static str,
        elapsed_ns: u64,
    },
    #[serde(rename = "scoped_server_failed")]
    ServerFailed {
        error: &'static str,
        elapsed_ns: u64,
    },
}

#[derive(Clone, Copy, Serialize)]
struct Context {
    session: u64,
    request: u64,
    protocol: Protocol,
    operation: &'static str,
    started_ns: u64,
}

#[derive(Serialize)]
struct Finish {
    duration_ns: u64,
    outcome: &'static str,
    fault: Option<&'static str>,
    delivery: &'static str,
}

fn mount_operation(request: &Request) -> &'static str {
    use Request::*;
    match request {
        Lookup { .. } => "lookup",
        Forget { .. } => "forget",
        Attr { .. } => "attr",
        Create { .. } => "create",
        Mkdir { .. } => "mkdir",
        Open { .. } => "open",
        Read { .. } => "read",
        Write { .. } => "write",
        SetAttr { .. } => "set_attr",
        Remove { .. } => "remove",
        Rename { .. } => "rename",
        Lock { .. } => "lock",
        Sync { .. } => "sync",
        Close { .. } => "close",
        OpenDir { .. } => "open_dir",
        ReadDir { .. } => "read_dir",
        Stat => "stat",
        YieldRead => "yield_read",
        HandleBatch(_) => "handle_batch",
        Browse(_, request) => mount_operation(request),
    }
}

pub(super) fn direct_operation(request: &DirectRequest) -> &'static str {
    match request {
        DirectRequest::List { .. } => "list",
        DirectRequest::Cat { .. } => "cat",
        DirectRequest::Search { .. } => "search",
        DirectRequest::Put { .. } => "put",
    }
}

fn fault_code(fault: Fault) -> &'static str {
    match fault {
        Fault::Missing => "missing",
        Fault::Exists => "exists",
        Fault::NotDirectory => "not_directory",
        Fault::IsDirectory => "is_directory",
        Fault::NotEmpty => "not_empty",
        Fault::Invalid => "invalid",
        Fault::BadHandle => "bad_handle",
        Fault::Stale => "stale",
        Fault::TooLarge => "too_large",
        Fault::Full => "full",
        Fault::Busy => "busy",
        Fault::Denied => "denied",
        Fault::Unsupported => "unsupported",
        Fault::Io => "io",
        Fault::Disconnected => "disconnected",
    }
}
