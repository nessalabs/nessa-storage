use std::{
    io::{self, ErrorKind},
    net::Shutdown,
    os::unix::net::UnixStream,
    sync::{Mutex, TryLockError, mpsc},
    thread,
    time::{Duration, Instant},
};

use nessa_storage_project::coordinated::{MAX_SERVER_WINDOW, Request, Response};

use super::{Connection, RECALL, frame};

const POLL_INTERVAL: Duration = Duration::from_millis(10);

pub(super) fn maintain(
    peer: &Mutex<Connection>,
    socket: &UnixStream,
    signals: mpsc::Receiver<()>,
    heartbeat_interval: Duration,
    timeout: Duration,
) {
    let mut heartbeat_at = Instant::now() + heartbeat_interval;
    let mut watch_until = Instant::now();
    loop {
        let now = Instant::now();
        let wait = heartbeat_at.saturating_duration_since(now);
        let ready = if now < watch_until {
            match signals.try_recv() {
                Ok(()) => watch_until = now + MAX_SERVER_WINDOW,
                Err(mpsc::TryRecvError::Empty) => {}
                Err(mpsc::TryRecvError::Disconnected) => return,
            }
            let remaining = watch_until.saturating_duration_since(now);
            frame::readable(socket, wait.min(remaining).min(POLL_INTERVAL)).unwrap_or(true)
        } else {
            match signals.recv_timeout(wait) {
                Ok(()) => watch_until = Instant::now() + MAX_SERVER_WINDOW,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => return,
            }
            false
        };

        let now = Instant::now();
        let heartbeat_due = now >= heartbeat_at;
        if heartbeat_due {
            heartbeat_at = now + heartbeat_interval;
        }
        let mut connection = match peer.try_lock() {
            Ok(connection) => connection,
            Err(TryLockError::WouldBlock) => {
                if ready {
                    thread::sleep(POLL_INTERVAL);
                }
                continue;
            }
            Err(TryLockError::Poisoned(_)) => {
                let _ = socket.shutdown(Shutdown::Both);
                return;
            }
        };
        let Some(stream) = &connection.stream else {
            return;
        };
        let deadline = now + timeout;
        let recalled = if heartbeat_due {
            heartbeat(stream, deadline)
        } else if ready {
            idle_recall(stream, deadline)
        } else {
            Ok(false)
        };
        let healthy = match recalled {
            Ok(false) => true,
            Ok(true) => connection.call(&Request::YieldRead) == Ok(Response::Done),
            Err(_) => false,
        };
        if !healthy {
            connection.fence();
            return;
        }
        watch_until = connection.watch_until.unwrap_or(now);
    }
}

fn idle_recall(stream: &UnixStream, deadline: Instant) -> io::Result<bool> {
    if !frame::readable(stream, Duration::ZERO)? {
        return Ok(false);
    }
    if frame::read_frame(stream, deadline)? == RECALL {
        Ok(true)
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidData,
            "unexpected coordinator frame between requests",
        ))
    }
}

fn heartbeat(stream: &UnixStream, deadline: Instant) -> io::Result<bool> {
    frame::write_frame(stream, &[], deadline)?;
    let (reply, recalled) = read_reply(stream, deadline)?;
    if reply.is_empty() {
        Ok(recalled)
    } else {
        Err(io::Error::new(
            ErrorKind::InvalidData,
            "unexpected coordinator heartbeat response",
        ))
    }
}

pub(super) fn read_reply(stream: &UnixStream, deadline: Instant) -> io::Result<(Vec<u8>, bool)> {
    let body = frame::read_frame(stream, deadline)?;
    if body == RECALL {
        Ok((frame::read_frame(stream, deadline)?, true))
    } else {
        Ok((body, false))
    }
}
