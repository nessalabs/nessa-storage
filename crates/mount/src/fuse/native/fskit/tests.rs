use std::collections::VecDeque;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

use super::{Bridge, MAX_MESSAGE, MountChannel, message, send};

#[derive(Default)]
struct State {
    requests: VecDeque<Vec<u8>>,
    replies: Vec<Vec<u8>>,
    detached: bool,
    closed: bool,
}

#[derive(Default)]
struct MockChannel {
    state: Mutex<State>,
    changed: Condvar,
    refuse: bool,
    reject_reply: bool,
}

impl MockChannel {
    fn detach(&self) {
        self.state.lock().unwrap().detached = true;
        self.changed.notify_all();
    }
}

impl MountChannel for MockChannel {
    fn mount(&self, _: &Path) -> io::Result<()> {
        if self.refuse {
            return Err(io::Error::from_raw_os_error(libc::EACCES));
        }
        let mut state = self.state.lock().unwrap();
        state.requests.push_back(b"init".to_vec());
        self.changed.notify_all();
        let (mut state, timeout) = self
            .changed
            .wait_timeout_while(state, Duration::from_secs(5), |state| {
                state.replies.is_empty()
            })
            .unwrap();
        assert!(!timeout.timed_out());
        assert_eq!(state.replies[0], b"ready");
        state.requests.push_back(vec![0x81; MAX_MESSAGE]);
        state.requests.push_back(b"destroy".to_vec());
        self.changed.notify_all();
        Ok(())
    }

    fn receive(&self, message: &mut [u8]) -> io::Result<usize> {
        let state = self.state.lock().unwrap();
        let mut state = self
            .changed
            .wait_while(state, |state| {
                !state.closed && !state.detached && state.requests.is_empty()
            })
            .unwrap();
        match state.requests.pop_front() {
            Some(request) => {
                message[..request.len()].copy_from_slice(&request);
                Ok(request.len())
            }
            None => Ok(0),
        }
    }

    fn send(&self, message: &[u8]) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        assert!(!state.closed);
        if self.reject_reply && !state.replies.is_empty() {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        state.replies.push(message.to_vec());
        self.changed.notify_all();
        Ok(())
    }

    fn close(&self) {
        self.state.lock().unwrap().closed = true;
        self.changed.notify_all();
    }
}

#[test]
fn mount_services_requests_before_returning_and_drains_final_reply() {
    let channel = MockChannel::default();
    let attached = AtomicBool::new(false);
    Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, ready| {
                let mut buffer = vec![0; MAX_MESSAGE + 1];
                let size = socket.recv(&mut buffer)?;
                assert_eq!(&buffer[..size], b"init");
                send(&socket, b"ready")?;
                ready.send(()).unwrap();
                let size = socket.recv(&mut buffer)?;
                assert_eq!(size, MAX_MESSAGE);
                assert!(buffer[..size].iter().all(|byte| *byte == 0x81));
                send(&socket, &buffer[..size])?;
                let size = socket.recv(&mut buffer)?;
                assert_eq!(&buffer[..size], b"destroy");
                send(&socket, b"finished")
            },
            || {},
            || {
                attached.store(true, Ordering::Release);
                Ok(())
            },
            || panic!("unexpected unmount"),
        )
        .unwrap();
    assert!(attached.load(Ordering::Acquire));
    let state = channel.state.lock().unwrap();
    assert_eq!(state.replies.len(), 3);
    assert_eq!(state.replies[1], vec![0x81; MAX_MESSAGE]);
    assert_eq!(state.replies[2], b"finished");
    assert!(state.closed);
}

#[test]
fn native_mount_refusal_is_preserved_and_releases_the_waiting_session() {
    let channel = MockChannel {
        refuse: true,
        ..MockChannel::default()
    };
    let stopped = AtomicBool::new(false);
    let error = Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, _ready| {
                assert_eq!(socket.recv(&mut [0; 16])?, 0);
                stopped.store(true, Ordering::Release);
                Ok(())
            },
            || {},
            || panic!("unexpected attachment"),
            || panic!("unexpected unmount"),
        )
        .unwrap_err();

    assert_eq!(error.raw_os_error(), Some(libc::EACCES));
    assert!(stopped.load(Ordering::Acquire));
    assert!(channel.state.lock().unwrap().closed);
}

#[test]
fn native_detach_wakes_the_session_and_ends_the_relay() {
    let channel = MockChannel::default();
    Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, ready| {
                let mut buffer = vec![0; MAX_MESSAGE + 1];
                assert_eq!(socket.recv(&mut buffer)?, b"init".len());
                send(&socket, b"ready")?;
                ready.send(()).unwrap();
                while socket.recv(&mut buffer)? != 0 {}
                Err(io::Error::new(io::ErrorKind::InvalidData, "mock fuser EOF"))
            },
            || {},
            || {
                channel.detach();
                Ok(())
            },
            || panic!("unexpected unmount"),
        )
        .unwrap();
    assert!(channel.state.lock().unwrap().closed);
}

#[test]
fn packet_size_beyond_the_receive_limit_is_rejected() {
    let buffer = vec![0; MAX_MESSAGE + 1];
    assert_eq!(
        message(&buffer, buffer.len()).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn a_reply_failure_wakes_the_session_and_surfaces_the_driver_error() {
    let channel = MockChannel {
        reject_reply: true,
        ..MockChannel::default()
    };
    let error = Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, ready| {
                let mut buffer = vec![0; MAX_MESSAGE + 1];
                assert_eq!(socket.recv(&mut buffer)?, b"init".len());
                send(&socket, b"ready")?;
                ready.send(()).unwrap();
                let size = socket.recv(&mut buffer)?;
                send(&socket, &buffer[..size])?;
                while socket.recv(&mut buffer)? != 0 {}
                Ok(())
            },
            || {},
            || Ok(()),
            || Ok(()),
        )
        .unwrap_err();

    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    assert!(channel.state.lock().unwrap().closed);
}

#[test]
fn failed_initialization_does_not_mark_the_native_mount_attached() {
    let channel = MockChannel::default();
    let unmounted = AtomicBool::new(false);
    let error = Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, _ready| {
                assert_eq!(socket.recv(&mut [0; 16])?, b"init".len());
                send(&socket, b"ready")?;
                Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "unsupported FUSE version",
                ))
            },
            || {},
            || panic!("unexpected attachment"),
            || {
                unmounted.store(true, Ordering::Release);
                Ok(())
            },
        )
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    assert!(unmounted.load(Ordering::Acquire));
    assert!(channel.state.lock().unwrap().closed);
}

#[test]
fn invalid_data_before_detach_surfaces_the_session_error() {
    let channel = MockChannel::default();
    let unmounted = AtomicBool::new(false);
    let error = Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, ready| {
                assert_eq!(socket.recv(&mut [0; 16])?, b"init".len());
                send(&socket, b"ready")?;
                ready.send(()).unwrap();
                Err(io::Error::new(io::ErrorKind::InvalidData, "mock fuser EOF"))
            },
            || {},
            || Ok(()),
            || {
                assert!(!channel.state.lock().unwrap().closed);
                unmounted.store(true, Ordering::Release);
                Ok(())
            },
        )
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert!(unmounted.load(Ordering::Acquire));
}

#[test]
fn a_delayed_session_failure_after_detach_does_not_unmount_the_path() {
    let channel = MockChannel::default();
    let error = Bridge::new()
        .unwrap()
        .run(
            &channel,
            Path::new("/volume"),
            |socket, ready| {
                let mut buffer = vec![0; MAX_MESSAGE + 1];
                assert_eq!(socket.recv(&mut buffer)?, b"init".len());
                send(&socket, b"ready")?;
                ready.send(()).unwrap();
                while socket.recv(&mut buffer)? != 0 {}
                Err(io::Error::from_raw_os_error(libc::EIO))
            },
            || {},
            || {
                channel.detach();
                Ok(())
            },
            || panic!("unexpected unmount"),
        )
        .unwrap_err();

    assert_eq!(error.raw_os_error(), Some(libc::EIO));
    assert!(channel.state.lock().unwrap().closed);
}
