use std::{
    io::{self, ErrorKind, Read, Write},
    os::{fd::AsFd, unix::net::UnixStream},
    time::{Duration, Instant},
};

use nix::{
    errno::Errno,
    poll::{PollFd, PollFlags, PollTimeout, poll},
};

use super::codec::MAX_FRAME;

pub(super) fn read_frame(stream: &UnixStream, deadline: Instant) -> io::Result<Vec<u8>> {
    read_frame_bounded(stream, deadline, MAX_FRAME)
}

pub(super) fn read_frame_bounded(
    stream: &UnixStream,
    deadline: Instant,
    limit: usize,
) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    read_exact(stream, &mut header, deadline)?;
    read_body(stream, header, deadline, limit)
}

pub(super) fn read_incoming(
    stream: &UnixStream,
    idle_deadline: Instant,
    frame_timeout: Duration,
) -> io::Result<Vec<u8>> {
    read_incoming_bounded(stream, idle_deadline, frame_timeout, MAX_FRAME)
}

pub(super) fn read_incoming_bounded(
    stream: &UnixStream,
    idle_deadline: Instant,
    frame_timeout: Duration,
    limit: usize,
) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    read_exact(stream, &mut header[..1], idle_deadline)?;
    let deadline = Instant::now() + frame_timeout;
    read_exact(stream, &mut header[1..], deadline)?;
    read_body(stream, header, deadline, limit)
}

pub(super) fn readable(source: &impl AsFd, timeout: Duration) -> io::Result<bool> {
    let deadline = Instant::now() + timeout;
    let mut descriptors = [PollFd::new(source.as_fd(), PollFlags::POLLIN)];
    let mut delay = timeout;
    loop {
        let time = if delay.is_zero() {
            PollTimeout::ZERO
        } else {
            PollTimeout::try_from(delay.max(Duration::from_millis(1)))
                .map_err(|_| ErrorKind::InvalidInput)?
        };
        match poll(&mut descriptors, time) {
            Ok(count) => return Ok(count != 0),
            Err(Errno::EINTR) if !timeout.is_zero() => {
                delay = deadline.saturating_duration_since(Instant::now());
                if delay.is_zero() {
                    return Ok(false);
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
}

fn read_body(
    stream: &UnixStream,
    header: [u8; 4],
    deadline: Instant,
    limit: usize,
) -> io::Result<Vec<u8>> {
    let length = u32::from_be_bytes(header) as usize;
    if length > limit.min(MAX_FRAME) {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "oversized coordinator frame",
        ));
    }
    let mut body = vec![0; length];
    read_exact(stream, &mut body, deadline)?;
    Ok(body)
}

fn read_exact(mut stream: &UnixStream, mut data: &mut [u8], deadline: Instant) -> io::Result<()> {
    while !data.is_empty() {
        stream.set_read_timeout(Some(remaining(deadline)?))?;
        match stream.read(data) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(length) => data = &mut data[length..],
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    remaining(deadline).map(|_| ())
}

pub(super) fn write_frame(stream: &UnixStream, data: &[u8], deadline: Instant) -> io::Result<()> {
    if data.len() > MAX_FRAME {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "oversized coordinator frame",
        ));
    }
    let length = u32::try_from(data.len()).map_err(|_| ErrorKind::InvalidInput)?;
    write_all(stream, &length.to_be_bytes(), deadline)?;
    write_all(stream, data, deadline)
}

fn write_all(mut stream: &UnixStream, mut data: &[u8], deadline: Instant) -> io::Result<()> {
    while !data.is_empty() {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        match stream.write(data) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(length) => data = &data[length..],
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(io_error(error)),
        }
    }
    remaining(deadline).map(|_| ())
}

pub(super) fn remaining(deadline: Instant) -> io::Result<Duration> {
    let time = deadline.saturating_duration_since(Instant::now());
    if time.is_zero() {
        Err(ErrorKind::TimedOut.into())
    } else {
        Ok(time)
    }
}

fn io_error(error: io::Error) -> io::Error {
    if error.kind() == ErrorKind::WouldBlock {
        ErrorKind::TimedOut.into()
    } else {
        error
    }
}
