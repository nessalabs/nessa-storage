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

use nessa_storage_project::coordinated::{Client, Coordinator, Fault, Response, SERVER_WINDOW};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::Signals,
    low_level::emulate_default_handler,
};

use super::{
    FRAME_TIMEOUT, IDLE_TIMEOUT, PROTOCOL_VERSION, RECALL, codec, direct, frame, require_protocol,
    socket::{BoundSocket, check_peer},
};

const MAX_CONNECTIONS: usize = 32;
const ACCEPT_INTERVAL: Duration = Duration::from_millis(20);
const PUBLISH_INTERVAL: Duration = Duration::from_millis(500);
const RECALL_INTERVAL: Duration = Duration::from_millis(2);

pub(in crate::project) fn serve(
    socket: BoundSocket,
    coordinator: Arc<Coordinator>,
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
        let result = serve_bound(&socket.listener, &coordinator, &stopped);
        close_signals.close();
        result
    })
}

pub(super) fn serve_bound(
    listener: &UnixListener,
    coordinator: &Arc<Coordinator>,
    stopped: &AtomicBool,
) -> io::Result<()> {
    thread::scope(|scope| {
        let mut workers: Vec<Worker<'_>> = Vec::new();
        let (stop_publication, publication_stopped) = mpsc::channel();
        let publisher = thread::Builder::new()
            .name("nessa-coordinator-publish".into())
            .spawn_scoped(scope, move || {
                publish(coordinator, stopped, publication_stopped)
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
                                    let _ = serve_peer(&stream, &session, stopped, IDLE_TIMEOUT);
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
        let final_publication = coordinator.publish().map_err(publication_error);
        result
            .and(workers_result)
            .and(publisher_result)
            .and(final_publication)
    })
}

fn publish(
    coordinator: &Coordinator,
    stopped: &AtomicBool,
    publication_stopped: mpsc::Receiver<()>,
) -> io::Result<()> {
    let mut previous_fault = None;
    while let Err(mpsc::RecvTimeoutError::Timeout) =
        publication_stopped.recv_timeout(PUBLISH_INTERVAL)
    {
        if stopped.load(Ordering::Acquire) {
            return Ok(());
        }
        let fault = coordinator.publish_pending().err();
        if fault == Some(Fault::Disconnected) {
            stopped.store(true, Ordering::Release);
            return Err(publication_error(Fault::Disconnected));
        }
        if let Some(fault) = fault
            && previous_fault != Some(fault)
        {
            eprintln!("{}", publication_error(fault));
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

pub(super) fn serve_peer(
    stream: &UnixStream,
    session: &impl Client,
    stopped: &AtomicBool,
    idle_timeout: Duration,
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
        return direct::serve(stream, session, stopped);
    }
    if hello == direct::SESSION_HELLO {
        return direct::serve_session(
            stream,
            session,
            stopped,
            direct::DirectSession::IDLE_TIMEOUT,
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
        if sequence != expected {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected coordinator request sequence",
            ));
        }
        let response = session.call(&request);
        let body = codec::encode_response(sequence, &response)?;
        frame::write_frame(stream, &body, Instant::now() + FRAME_TIMEOUT)?;
        let Some(next) = expected.checked_add(1) else {
            break;
        };
        if response == Err(Fault::Disconnected) {
            break;
        }
        expected = next;
        recall_deadline = response
            .as_ref()
            .is_ok_and(Response::delegated)
            .then(|| Instant::now() + SERVER_WINDOW);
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
