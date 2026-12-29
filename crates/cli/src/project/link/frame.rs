use std::{
    io::{self, ErrorKind, IoSlice, Read, Write},
    os::{fd::AsFd, unix::net::UnixStream},
    time::{Duration, Instant},
};

use nix::{
    errno::Errno,
    poll::{PollFd, PollFlags, PollTimeout, poll},
};

use super::codec::MAX_FRAME;

#[cfg(test)]
mod tests;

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
    let received = read_some(stream, &mut header, idle_deadline)?;
    remaining(idle_deadline)?;
    let deadline = Instant::now() + frame_timeout;
    read_exact(stream, &mut header[received..], deadline)?;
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

fn read_exact(stream: &UnixStream, mut data: &mut [u8], deadline: Instant) -> io::Result<()> {
    while !data.is_empty() {
        let length = read_some(stream, data, deadline)?;
        data = &mut data[length..];
    }
    remaining(deadline).map(|_| ())
}

fn read_some(mut stream: &UnixStream, data: &mut [u8], deadline: Instant) -> io::Result<usize> {
    loop {
        stream.set_read_timeout(Some(remaining(deadline)?))?;
        match stream.read(data) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(length) => return Ok(length),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(io_error(error)),
        }
    }
}

pub(super) fn write_frame(
    mut stream: &UnixStream,
    data: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    if data.len() > MAX_FRAME {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "oversized coordinator frame",
        ));
    }
    let header = u32::try_from(data.len())
        .map_err(|_| ErrorKind::InvalidInput)?
        .to_be_bytes();
    let mut buffers = [IoSlice::new(&header), IoSlice::new(data)];
    let mut pending = &mut buffers[..];
    while !pending.is_empty() {
        stream.set_write_timeout(Some(remaining(deadline)?))?;
        match stream.write_vectored(pending) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(length) => IoSlice::advance_slices(&mut pending, length),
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
