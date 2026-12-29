use std::{
    io::{self, ErrorKind},
    net::Shutdown,
    os::unix::net::{UnixListener, UnixStream},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, ScopedJoinHandle},
    time::{Duration, Instant},
};

use nessa_storage_project::coordinated::{Client, Coordinator, Fault, Response};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
    low_level::emulate_default_handler,
};

use crate::project::ScopedServerFailure;

use super::{
    FRAME_TIMEOUT, IDLE_TIMEOUT, PROTOCOL_VERSION, RECALL,
    audit::{self, Audit, PublicationPhase, ServiceScope},
    codec, direct, frame, require_protocol,
    socket::{BoundSocket, check_peer},
};

#[cfg(test)]
mod tests;

const AUDIT_DRAIN_TIMEOUT: Duration = Duration::from_millis(250);
const MAX_CONNECTIONS: usize = 32;
const ACCEPT_INTERVAL: Duration = Duration::from_millis(20);
const PUBLISH_INTERVAL: Duration = Duration::from_millis(500);
const RECALL_INTERVAL: Duration = Duration::from_millis(2);

pub(in crate::project) fn serve(
    socket: BoundSocket,
    coordinator: Arc<Coordinator>,
) -> io::Result<()> {
    serve_with_audit(socket, coordinator, None)
}

pub(in crate::project) fn serve_scoped(
    socket: BoundSocket,
    coordinator: Arc<Coordinator>,
    scope: ServiceScope,
) -> io::Result<()> {
    let (audit, drained) = Audit::new(scope, audit::SystemSource::new(), Box::new(audit::stderr))?;
    let result = serve_with_audit(socket, coordinator, Some(&audit));
    drop(audit);
    let _ = drained.recv_timeout(AUDIT_DRAIN_TIMEOUT);
    result
}

fn serve_with_audit(
    socket: BoundSocket,
    coordinator: Arc<Coordinator>,
    audit: Option<&Audit>,
) -> io::Result<()> {
    let mut signals = Signals::new([SIGINT, SIGTERM])?;
    let close_signals = signals.handle();
    let stopped = AtomicBool::new(false);
    thread::scope(|scope| {
        thread::Builder::new()
            .name("nessa-coordinator-signals".into())
            .spawn_scoped(scope, || {
                let mut signals = signals.forever();
                if signals.next().is_some() {
                    stopped.store(true, Ordering::Release);
                    if let Some(signal) = signals.next() {
                        let _ = emulate_default_handler(signal);
                    }
                }
            })?;
        let result = serve_listener(&socket.listener, &coordinator, &stopped, audit);
        close_signals.close();
        result
    })
}

#[cfg(test)]
pub(super) fn serve_bound(
    listener: &UnixListener,
    coordinator: &Arc<Coordinator>,
    stopped: &AtomicBool,
) -> io::Result<()> {
    serve_listener(listener, coordinator, stopped, None)
}

fn serve_listener(
    listener: &UnixListener,
    coordinator: &Arc<Coordinator>,
    stopped: &AtomicBool,
    audit: Option<&Audit>,
) -> io::Result<()> {
    thread::scope(|scope| {
        let mut workers: Vec<Worker<'_>> = Vec::new();
        let (stop_publication, publication_stopped) = mpsc::channel();
        let publisher = thread::Builder::new()
            .name("nessa-coordinator-publish".into())
            .spawn_scoped(scope, move || {
                publish(coordinator, stopped, publication_stopped, audit)
            })?;

        let result = (|| {
            while !stopped.load(Ordering::Acquire) {
                for worker in workers.extract_if(.., |worker| worker.thread.is_finished()) {
                    worker.join()?;
                }
                match listener.accept() {
                    Ok((stream, _)) if workers.len() < MAX_CONNECTIONS => {
                        if check_peer(&stream).is_err() {
                            continue;
                        }
                        stream.set_nonblocking(false)?;
                        let control = stream.try_clone()?;
                        let thread = thread::Builder::new()
                            .name("nessa-coordinator-session".into())
                            .spawn_scoped(scope, move || {
                                if let Ok(session) = coordinator.connect() {
                                    let _ = (|| {
                                        let audit = audit.map(Audit::session).transpose()?;
                                        serve_session(
                                            &stream,
                                            &session,
                                            stopped,
                                            IDLE_TIMEOUT,
                                            audit,
                                        )
                                    })();
                                    let _ = stream.shutdown(Shutdown::Both);
                                }
                            })?;
                        workers.push(Worker { control, thread });
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        frame::readable(listener, ACCEPT_INTERVAL)?;
                    }
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        })();

        stopped.store(true, Ordering::Release);
        let _ = stop_publication.send(());
        for worker in &workers {
            let _ = worker.control.shutdown(Shutdown::Both);
        }
        let workers_result = workers
            .into_iter()
            .map(Worker::join)
            .fold(Ok(()), Result::and);
        let publisher_result = publisher
            .join()
            .map_err(|_| io::Error::other("coordinator publication thread panicked"))
            .and_then(|result| result);
        let final_publication = coordinator.publish().map_err(|fault| {
            if let Some(audit) = audit {
                audit.publication_failed(fault, PublicationPhase::Shutdown);
            }
            publication_error(fault)
        });
        result
            .and(workers_result)
            .and(publisher_result)
            .and(final_publication)
            .map_err(|error| {
                if let Some(audit) = audit {
                    audit.server_failed(error.kind());
                    io::Error::new(error.kind(), ScopedServerFailure(error))
                } else {
                    error
                }
            })
    })
}

fn publish(
    coordinator: &Coordinator,
    stopped: &AtomicBool,
    publication_stopped: mpsc::Receiver<()>,
    audit: Option<&Audit>,
) -> io::Result<()> {
    let mut previous_fault = None;
    while let Err(mpsc::RecvTimeoutError::Timeout) =
        publication_stopped.recv_timeout(PUBLISH_INTERVAL)
    {
        if stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        let fault = coordinator.publish_pending().err();
        if let Some(fault) = fault
            && previous_fault != Some(fault)
        {
            match audit {
                Some(audit) => audit.publication_failed(fault, PublicationPhase::Background),
                None if fault != Fault::Disconnected => eprintln!("{}", publication_error(fault)),
                None => {}
            }
        }
        if fault == Some(Fault::Disconnected) {
            stopped.store(true, Ordering::Release);
            return Err(publication_error(Fault::Disconnected));
        }
        previous_fault = fault;
    }
    Ok(())
}

fn publication_error(fault: Fault) -> io::Error {
    io::Error::other(format!("Coordinator publication failed: {fault:?}"))
}

struct Worker<'scope> {
    control: UnixStream,
    thread: ScopedJoinHandle<'scope, ()>,
}

impl Worker<'_> {
    fn join(self) -> io::Result<()> {
        self.thread
            .join()
            .map_err(|_| io::Error::other("coordinator session thread panicked"))
    }
}

#[cfg(test)]
pub(super) fn serve_peer(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    idle_timeout: Duration,
) -> io::Result<()> {
    serve_session(stream, session, stopped, idle_timeout, None)
}

pub(super) fn serve_session(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    idle_timeout: Duration,
    audit: Option<audit::Session<'_>>,
) -> io::Result<()> {
    let hello = frame::read_incoming_bounded(
        stream,
        Instant::now() + idle_timeout,
        FRAME_TIMEOUT,
        PROTOCOL_VERSION
            .len()
            .max(direct::HELLO.len())
            .max(direct::SESSION_HELLO.len()),
    )?;
    if stopped.load(Ordering::Acquire) {
        return Ok(());
    }
    if hello == direct::HELLO {
        return direct::serve(stream, session, stopped, audit);
    }
    if hello == direct::SESSION_HELLO {
        return direct::serve_session(
            stream,
            session,
            stopped,
            direct::DirectSession::IDLE_TIMEOUT,
            audit,
        );
    }
    require_protocol(&hello)?;
    frame::write_frame(stream, PROTOCOL_VERSION, Instant::now() + FRAME_TIMEOUT)?;

    let mut expected = 1_u64;
    let mut recall_deadline = None;
    loop {
        let idle_deadline = Instant::now() + idle_timeout;
        if let Some(deadline) = recall_deadline
            && send_pending_recall(stream, session, deadline, idle_deadline)?
        {
            recall_deadline = None;
        }
        let body = frame::read_incoming(stream, idle_deadline, FRAME_TIMEOUT)?;
        if stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        if body.is_empty() {
            frame::write_frame(stream, &[], Instant::now() + FRAME_TIMEOUT)?;
            continue;
        }
        let (sequence, request) = codec::decode_request(&body)?;
        let span = audit.map(|audit| audit.start_mount(&request)).transpose()?;
        if sequence != expected {
            let error = io::Error::new(
                ErrorKind::InvalidData,
                "unexpected coordinator request sequence",
            );
            if let Some(span) = span {
                span.finish(None, Err(&error));
            }
            return Err(error);
        }
        let response = session.call(&request);
        let delivery = codec::encode_response(sequence, &response)
            .and_then(|body| frame::write_frame(stream, &body, Instant::now() + FRAME_TIMEOUT));
        if let Some(span) = span {
            span.finish(
                Some(response.as_ref().map(|_| ()).map_err(|fault| *fault)),
                delivery.as_ref().map(|_| ()),
            );
        }
        delivery?;
        let Some(next) = expected.checked_add(1) else {
            break;
        };
        if response == Err(Fault::Disconnected) {
            break;
        }
        expected = next;
        recall_deadline = response
            .as_ref()
            .ok()
            .and_then(Response::protection)
            .map(|window| Instant::now() + window);
    }
    Ok(())
}

fn send_pending_recall(
    stream: &UnixStream,
    session: &impl Client,
    grant_deadline: Instant,
    idle_deadline: Instant,
) -> io::Result<bool> {
    let deadline = grant_deadline.min(idle_deadline);
    while Instant::now() < deadline {
        let pending = session.recall_pending();
        let Ok(remaining) = frame::remaining(deadline) else {
            break;
        };
        if pending {
            frame::write_frame(
                stream,
                RECALL,
                idle_deadline.min(Instant::now() + FRAME_TIMEOUT),
            )?;
            return Ok(true);
        }
        if frame::readable(stream, remaining.min(RECALL_INTERVAL))? {
            break;
        }
    }
    Ok(false)
}
