use std::{
    io::{self, ErrorKind, Read, Write},
    os::unix::net::UnixStream,
    time::{Duration, Instant},
};

use super::codec::MAX_FRAME;

pub(super) fn read_frame(stream: &UnixStream, deadline: Instant) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    read_exact(stream, &mut header, deadline)?;
    read_body(stream, header, deadline)
}

pub(super) fn read_incoming(
    stream: &UnixStream,
    idle_timeout: Duration,
    frame_timeout: Duration,
) -> io::Result<Vec<u8>> {
    let mut header = [0; 4];
    read_exact(stream, &mut header[..1], Instant::now() + idle_timeout)?;
    let deadline = Instant::now() + frame_timeout;
    read_exact(stream, &mut header[1..], deadline)?;
    read_body(stream, header, deadline)
}

fn read_body(stream: &UnixStream, header: [u8; 4], deadline: Instant) -> io::Result<Vec<u8>> {
    let length = u32::from_be_bytes(header) as usize;
    if length > MAX_FRAME {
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
