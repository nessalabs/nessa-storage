use std::{io::ErrorKind, os::unix::net::UnixStream, thread};

use super::*;

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn spec_sweep_002_partial() {
    let (mut sender, receiver) = UnixStream::pair().unwrap();
    let body = b"split header and body";
    let header = u32::try_from(body.len()).unwrap().to_be_bytes();
    sender.write_all(&header[..2]).unwrap();
    thread::scope(|scope| {
        scope.spawn(move || {
            thread::sleep(Duration::from_millis(20));
            sender.write_all(&header[2..]).unwrap();
            sender.write_all(&body[..4]).unwrap();
            thread::sleep(Duration::from_millis(20));
            sender.write_all(&body[4..]).unwrap();
        });
        assert_eq!(
            read_incoming(&receiver, Instant::now() + TEST_TIMEOUT, TEST_TIMEOUT).unwrap(),
            body
        );
    });

    let (sender, receiver) = UnixStream::pair().unwrap();
    let body: Vec<_> = (0..1024 * 1024).map(|index| (index % 251) as u8).collect();
    thread::scope(|scope| {
        scope.spawn(|| write_frame(&sender, &body, Instant::now() + TEST_TIMEOUT).unwrap());
        assert_eq!(
            read_frame(&receiver, Instant::now() + TEST_TIMEOUT).unwrap(),
            body
        );
    });
}

#[test]
fn spec_sweep_002_adjacent() {
    let (mut sender, receiver) = UnixStream::pair().unwrap();
    sender
        .write_all(b"\0\0\0\x01a\0\0\0\0\0\0\0\x02bc")
        .unwrap();
    let idle_deadline = Instant::now() + TEST_TIMEOUT;
    for expected in [b"a".as_slice(), b"", b"bc"] {
        assert_eq!(
            read_incoming(&receiver, idle_deadline, TEST_TIMEOUT).unwrap(),
            expected
        );
    }

    write_frame(&sender, b"", Instant::now() + TEST_TIMEOUT).unwrap();
    assert!(
        read_incoming(&receiver, idle_deadline, TEST_TIMEOUT)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn spec_sweep_002_deadline() {
    let (mut sender, receiver) = UnixStream::pair().unwrap();
    let short_timeout = Duration::from_millis(40);
    assert_eq!(
        read_incoming(&receiver, Instant::now() + short_timeout, TEST_TIMEOUT)
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );

    for prefix in [b"\0\0".as_slice(), b"\0\0\0\x02a"] {
        let (mut sender, receiver) = UnixStream::pair().unwrap();
        sender.write_all(prefix).unwrap();
        let started = Instant::now();
        assert_eq!(
            read_incoming(&receiver, started + short_timeout, short_timeout * 3)
                .unwrap_err()
                .kind(),
            ErrorKind::TimedOut
        );
        assert!(started.elapsed() >= short_timeout * 3);
    }

    sender.write_all(b"\0\0\0\0").unwrap();
    assert_eq!(
        read_incoming(&receiver, Instant::now(), TEST_TIMEOUT)
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    assert_eq!(
        read_incoming(&receiver, Instant::now() + TEST_TIMEOUT, Duration::ZERO)
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
}
