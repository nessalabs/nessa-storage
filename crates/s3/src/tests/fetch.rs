use std::{
    collections::HashMap,
    future::Future,
    io::{self, ErrorKind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    task::{Context, Poll},
    thread,
    time::Duration,
};

use aws_smithy_runtime_api::client::{
    http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector},
    orchestrator::{HttpRequest, HttpResponse},
};
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use http_body::{Body, Frame};
use nessa_storage_project::{Blob, CHUNK_BYTES, Store, chunks_blob, local_blob, read_range};
use tokio::sync::oneshot;

use super::{
    ETAG, ProjectGet, assert_project_revision_key, chunked_file, chunked_record, project_requests,
    record_get, suffix_get, transport,
};
use crate::S3Project;

const GATE_TIMEOUT: Duration = Duration::from_secs(10);
const INDEPENDENT: [usize; 5] = [0, 2, 4, 6, 8];

#[derive(Debug)]
enum Event {
    Started(usize, oneshot::Sender<()>),
    Finished(usize),
    Read(io::Result<Vec<u8>>),
}

#[derive(Debug)]
struct GatedGets {
    origin: Mutex<Option<HttpResponse>>,
    reads: Mutex<HashMap<String, (usize, HttpResponse)>>,
    events: Sender<Event>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

impl HttpConnector for GatedGets {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        assert_eq!(request.method(), "GET");
        assert_project_revision_key(&request, 1);
        let range = request.headers().get("range").unwrap();
        if range == "bytes=-65536" {
            assert_eq!(request.headers().get("if-match"), None);
            return HttpConnectorFuture::ready(Ok(self.origin.lock().unwrap().take().unwrap()));
        }
        assert_eq!(request.headers().get("if-match"), Some(ETAG));
        let (index, mut reply) = self.reads.lock().unwrap().remove(range).unwrap();
        let (release, ready) = oneshot::channel();
        let bytes = Bytes::copy_from_slice(reply.body().bytes().unwrap());
        *reply.body_mut() = SdkBody::from_body_1_x(HeldBody {
            index,
            events: self.events.clone(),
            active: self.active.clone(),
            peak: self.peak.clone(),
            release: Some(release),
            ready,
            bytes: Some(bytes),
            finished: false,
        });
        HttpConnectorFuture::ready(Ok(reply))
    }
}

struct HeldBody {
    index: usize,
    events: Sender<Event>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    release: Option<oneshot::Sender<()>>,
    ready: oneshot::Receiver<()>,
    bytes: Option<Bytes>,
    finished: bool,
}

impl Body for HeldBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(release) = self.release.take() {
            self.peak.fetch_max(
                self.active.fetch_add(1, Ordering::SeqCst) + 1,
                Ordering::SeqCst,
            );
            self.events
                .send(Event::Started(self.index, release))
                .unwrap();
        }
        if self.bytes.is_none() {
            if !self.finished {
                self.active.fetch_sub(1, Ordering::SeqCst);
                self.events.send(Event::Finished(self.index)).unwrap();
                self.finished = true;
            }
            return Poll::Ready(None);
        }
        std::task::ready!(Pin::new(&mut self.ready).poll(context)).unwrap();
        Poll::Ready(self.bytes.take().map(Frame::data).map(Ok))
    }
}

struct GatedProject {
    project: S3Project,
    events: Sender<Event>,
    incoming: Receiver<Event>,
    peak: Arc<AtomicUsize>,
}

fn gated_project(record: &[u8], indices: &[usize], corrupt: bool) -> GatedProject {
    let reads = indices
        .iter()
        .map(|&index| {
            let start = index * CHUNK_BYTES;
            let mut bytes = record[start..start + CHUNK_BYTES].to_vec();
            if corrupt && index == 0 {
                bytes[0] ^= 1;
            }
            let ProjectGet { range, reply, .. } = record_get(record.len(), start, &bytes);
            (range, (index, reply))
        })
        .collect();
    let (events, incoming) = mpsc::channel();
    let peak = Arc::new(AtomicUsize::new(0));
    let connector = GatedGets {
        origin: Mutex::new(Some(suffix_get(record).reply)),
        reads: Mutex::new(reads),
        events: events.clone(),
        active: Arc::new(AtomicUsize::new(0)),
        peak: peak.clone(),
    };
    let location = "s3://test-bucket/test-key".parse().unwrap();
    let project = S3Project::with_transport(
        &location,
        transport(SharedHttpConnector::new(connector), GATE_TIMEOUT),
    );
    GatedProject {
        project,
        events,
        incoming,
        peak,
    }
}

fn gated_read(corrupt: bool, read: impl FnOnce(Receiver<Event>, Arc<AtomicUsize>)) {
    let (record, stored) = chunked_record(11, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let blob = chunks_blob(
        INDEPENDENT
            .iter()
            .rev()
            .map(|&index| parts[index].clone())
            .collect(),
    )
    .unwrap();
    let GatedProject {
        project,
        events,
        incoming,
        peak,
    } = gated_project(&record, &INDEPENDENT, corrupt);
    thread::scope(|scope| {
        scope.spawn(|| {
            let result = read_range(&project, &blob, 0, usize::MAX);
            events.send(Event::Read(result)).unwrap();
        });
        read(incoming, peak);
    });
}

fn next_event(events: &Receiver<Event>) -> Event {
    events.recv_timeout(GATE_TIMEOUT).unwrap()
}

fn first_wave(events: &Receiver<Event>, expected: &[usize]) -> HashMap<usize, oneshot::Sender<()>> {
    let releases: HashMap<_, _> = expected
        .iter()
        .map(|_| match next_event(events) {
            Event::Started(index, release) => (index, release),
            event => panic!("expected an overlapping range GET, got {event:?}"),
        })
        .collect();
    assert!(expected.iter().all(|index| releases.contains_key(index)));
    releases
}

fn finish(events: &Receiver<Event>, index: usize, release: oneshot::Sender<()>) {
    release.send(()).unwrap();
    assert!(matches!(next_event(events), Event::Finished(actual) if actual == index));
}

#[test]
fn spec_fetch_001_overlap() {
    gated_read(false, |events, peak| {
        let mut releases = first_wave(&events, &INDEPENDENT[..4]);
        for &index in INDEPENDENT[..4].iter().rev() {
            finish(&events, index, releases.remove(&index).unwrap());
        }
        let Event::Started(last, release) = next_event(&events) else {
            panic!("expected a second wave");
        };
        assert_eq!(last, INDEPENDENT[4]);
        finish(&events, last, release);
        let Event::Read(bytes) = next_event(&events) else {
            panic!("expected the complete read");
        };
        let expected = INDEPENDENT
            .iter()
            .rev()
            .flat_map(|&index| std::iter::repeat_n(index as u8, CHUNK_BYTES))
            .collect::<Vec<_>>();
        assert_eq!(bytes.unwrap(), expected);
        assert_eq!(peak.load(Ordering::SeqCst), 4);
    });
}

#[test]
fn spec_fetch_001_failure() {
    gated_read(true, |events, _| {
        let mut releases = first_wave(&events, &INDEPENDENT[..4]);
        for &index in &INDEPENDENT[..4] {
            finish(&events, index, releases.remove(&index).unwrap());
        }
        let Event::Read(bytes) = next_event(&events) else {
            panic!("expected a failed read after the first wave drained");
        };
        let error = bytes.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "invalid project file span digest");
    });
}

#[test]
fn spec_fetch_001_order() {
    let (record, stored) = chunked_record(4, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let blob = chunks_blob(vec![parts[1].clone(), parts[0].clone(), parts[1].clone()]).unwrap();
    let (project, calls) = project_requests([
        suffix_get(&record),
        record_get(record.len(), 0, &record[..2 * CHUNK_BYTES]),
    ]);
    let expected = [
        vec![1; CHUNK_BYTES],
        vec![0; CHUNK_BYTES],
        vec![1; CHUNK_BYTES],
    ]
    .concat();
    for _ in 0..2 {
        assert_eq!(
            read_range(&project, &blob, 0, usize::MAX).unwrap(),
            expected
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }
}

#[test]
fn spec_fetch_001_mixed() {
    let (record, stored) = chunked_record(5, 16);
    let parts = chunked_file(&stored).parts();
    let blob = chunks_blob(vec![
        parts[0].clone(),
        local_blob(vec![21; CHUNK_BYTES]),
        parts[1].clone(),
        parts[4].clone(),
    ])
    .unwrap();
    let Blob::Stored(first) = parts[0] else {
        panic!("expected a span")
    };
    let (project, calls) = project_requests([
        suffix_get(&record),
        record_get(record.len(), 0, &record[..CHUNK_BYTES]),
        record_get(
            record.len(),
            CHUNK_BYTES,
            &record[CHUNK_BYTES..2 * CHUNK_BYTES],
        ),
    ]);
    assert_eq!(
        &*project.read_verified(first).unwrap(),
        vec![0; CHUNK_BYTES]
    );
    let expected = [
        &[0; 2][..],
        &vec![21; CHUNK_BYTES],
        &vec![1; CHUNK_BYTES],
        &[4; 16],
    ]
    .concat();
    assert_eq!(
        read_range(&project, &blob, (CHUNK_BYTES - 2) as u64, usize::MAX).unwrap(),
        expected
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_fetch_001_concurrent() {
    let groups = [[0, 2, 4, 6], [8, 10, 12, 14]];
    let indices = groups.concat();
    let (record, stored) = chunked_record(17, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let blobs = groups.map(|indices| {
        chunks_blob(indices.iter().map(|&index| parts[index].clone()).collect()).unwrap()
    });
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_project(&record, &indices, false);
    thread::scope(|scope| {
        let first = scope.spawn(|| read_range(&project, &blobs[0], 0, usize::MAX));
        let mut releases = first_wave(&incoming, &groups[0]);
        let (started, starting) = mpsc::channel();
        let project = &project;
        let blob = &blobs[1];
        let second = scope.spawn(move || {
            started.send(()).unwrap();
            read_range(project, blob, 0, usize::MAX)
        });
        starting.recv_timeout(GATE_TIMEOUT).unwrap();
        assert!(matches!(
            incoming.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        for &index in &groups[0] {
            finish(&incoming, index, releases.remove(&index).unwrap());
        }
        let mut releases = first_wave(&incoming, &groups[1]);
        for &index in &groups[1] {
            finish(&incoming, index, releases.remove(&index).unwrap());
        }
        for (worker, indices) in [first, second].into_iter().zip(groups) {
            let expected = indices
                .map(|index| &record[index * CHUNK_BYTES..(index + 1) * CHUNK_BYTES])
                .concat();
            assert_eq!(worker.join().unwrap().unwrap(), expected);
        }
    });
    assert_eq!(peak.load(Ordering::SeqCst), 4);
}

#[test]
fn spec_fetch_001_sequential() {
    let (record, stored) = chunked_record(128, CHUNK_BYTES);
    let size = 128 * CHUNK_BYTES;
    let demand = 2 * CHUNK_BYTES;
    let window = 1024 * 1024;
    let requests = [
        suffix_get(&record),
        record_get(record.len(), 0, &record[..demand]),
    ]
    .into_iter()
    .chain((demand..size).step_by(window).map(|start| {
        record_get(
            record.len(),
            start,
            &record[start..(start + window).min(size)],
        )
    }));
    let (project, calls) = project_requests(requests);
    for start in (0..size).step_by(demand) {
        assert_eq!(
            read_range(&project, chunked_file(&stored), start as u64, demand).unwrap(),
            &record[start..start + demand]
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 10);
}

#[test]
fn sequential_read_ahead_checks_identity_and_each_new_leaf() {
    let (record, stored) = chunked_record(18, CHUNK_BYTES);
    let blob = chunked_file(&stored);
    let demand = 2 * CHUNK_BYTES;
    let window_end = 18 * CHUNK_BYTES;
    let mut changed = record_get(record.len(), demand, &record[demand..window_end]);
    changed.reply.headers_mut().insert("etag", r#""changed""#);
    let mut corrupt = record[demand..window_end].to_vec();
    corrupt[demand] ^= 1;
    let corrupt = record_get(record.len(), demand, &corrupt);
    for (reply, expected_demand_error) in [(changed, true), (corrupt, false)] {
        let (project, calls) = project_requests([
            suffix_get(&record),
            record_get(record.len(), 0, &record[..demand]),
            reply,
        ]);
        assert_eq!(
            read_range(&project, blob, 0, demand).unwrap(),
            &record[..demand]
        );
        let second = read_range(&project, blob, demand as u64, demand);
        let error = if expected_demand_error {
            second.unwrap_err()
        } else {
            assert_eq!(second.unwrap(), &record[demand..2 * demand]);
            read_range(&project, blob, (2 * demand) as u64, demand).unwrap_err()
        };
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }
}
