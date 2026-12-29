use super::{CAPACITY, Duration, Reporter, SyncEvent, Write, io, mpsc, thread};

const DEADLINE: Duration = Duration::from_secs(3);

struct Collector {
    got: mpsc::Sender<Vec<u8>>,
    resume: Option<mpsc::Receiver<()>>,
}

impl Write for Collector {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.got.send(bytes.to_vec()).unwrap();
        if let Some(resume) = self.resume.take() {
            resume.recv_timeout(DEADLINE).unwrap();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn spec_reconnect_001_wire() {
    let (got, lines) = mpsc::channel();
    let reporter = Reporter::start(Collector { got, resume: None }).unwrap();
    let emit = reporter.sink();
    for (event, expected) in [
        (SyncEvent::Attached, &b"{\"sync\":\"attached\"}\n"[..]),
        (
            SyncEvent::VolumeAttached([0, 1, 2, 3, 4, 5, 128, 255]),
            &b"{\"sync\":\"attached\",\"volume\":[0,1,2,3,4,5,128,255]}\n"[..],
        ),
        (SyncEvent::Connected, &b"{\"sync\":\"connected\"}\n"[..]),
        (SyncEvent::Retrying, &b"{\"sync\":\"retrying\"}\n"[..]),
        (SyncEvent::Conflict, &b"{\"sync\":\"conflict\"}\n"[..]),
    ] {
        emit(event);
        assert_eq!(lines.recv_timeout(DEADLINE).unwrap(), expected);
    }
}

#[test]
fn spec_reconnect_004_blocked() {
    let (got, lines) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let reporter = Reporter::start(Collector {
        got,
        resume: Some(proceed),
    })
    .unwrap();
    let emit = reporter.sink();
    emit(SyncEvent::Connected);
    assert_eq!(
        lines.recv_timeout(DEADLINE).unwrap(),
        b"{\"sync\":\"connected\"}\n"
    );

    let (finished, done) = mpsc::channel();
    let shutdown = thread::spawn(move || {
        for _ in 0..(2 * CAPACITY) {
            emit(SyncEvent::Retrying);
            emit(SyncEvent::Connected);
        }
        emit(SyncEvent::Retrying);
        drop(reporter);
        finished.send(()).unwrap();
    });
    done.recv_timeout(DEADLINE).unwrap();
    resume.send(()).unwrap();
    shutdown.join().unwrap();

    let mut queued = Vec::new();
    loop {
        match lines.recv_timeout(DEADLINE) {
            Ok(line) => queued.push(line),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(error) => panic!("{error}"),
        }
    }
    assert_eq!(queued.len(), CAPACITY);
    assert_eq!(queued.last().unwrap(), b"{\"sync\":\"retrying\"}\n");
}

struct Closed(mpsc::Sender<()>);

impl Write for Closed {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        self.0.send(()).unwrap();
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn spec_reconnect_004_closed() {
    let (attempted, seen) = mpsc::channel();
    let reporter = Reporter::start(Closed(attempted)).unwrap();
    let emit = reporter.sink();
    emit(SyncEvent::Connected);
    seen.recv_timeout(DEADLINE).unwrap();
    drop(reporter);
    emit(SyncEvent::Retrying);
    assert_eq!(
        seen.recv_timeout(DEADLINE),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

#[test]
fn spec_reconnect_008_pressure() {
    for attachment in [SyncEvent::Attached, SyncEvent::VolumeAttached([0; 8])] {
        let output = super::Output::default();
        output.submit(attachment);
        for _ in 0..(2 * CAPACITY) {
            output.submit(SyncEvent::Retrying);
            output.submit(SyncEvent::Connected);
        }
        output.finish();

        assert_eq!(output.next(), Some(attachment));
        assert_eq!(
            std::iter::from_fn(|| output.next()).last(),
            Some(SyncEvent::Connected)
        );
    }
}
