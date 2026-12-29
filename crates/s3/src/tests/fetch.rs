use std::{
    collections::{HashMap, VecDeque},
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
use nessa_storage_project::{Blob, CHUNK_BYTES, Span, Store, chunks_blob, local_blob, read_range};
use tokio::sync::oneshot;

use super::{
    ProjectGet, assert_project_revision_key, chunked_file, chunked_record, project_requests,
    record_get, suffix_get, transport,
};
use crate::S3Project;

const GATE_TIMEOUT: Duration = Duration::from_secs(10);
const INDEPENDENT: [usize; 5] = [0, 2, 4, 6, 8];

#[derive(Debug)]
pub(super) enum Event {
    Started(usize, oneshot::Sender<io::Result<()>>),
    Finished(usize),
    Read(io::Result<Vec<u8>>),
}

#[derive(Debug)]
struct GatedGets {
    origin: Mutex<Option<HttpResponse>>,
    reads: Mutex<HashMap<String, VecDeque<GatedReply>>>,
    events: Sender<Event>,
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
}

#[derive(Debug)]
struct GatedReply {
    index: usize,
    etag: Option<&'static str>,
    reply: HttpResponse,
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
        let GatedReply {
            index,
            etag,
            mut reply,
        } = self
            .reads
            .lock()
            .unwrap()
            .get_mut(range)
            .unwrap()
            .pop_front()
            .unwrap();
        assert_eq!(request.headers().get("if-match"), etag);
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
    release: Option<oneshot::Sender<io::Result<()>>>,
    ready: oneshot::Receiver<io::Result<()>>,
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
        if self.bytes.is_some() {
            let release = std::task::ready!(Pin::new(&mut self.ready).poll(context))
                .unwrap_or_else(|_| Err(io::Error::other("held S3 response canceled")));
            match release {
                Ok(()) => return Poll::Ready(self.bytes.take().map(Frame::data).map(Ok)),
                Err(error) => {
                    self.bytes = None;
                    self.finish();
                    return Poll::Ready(Some(Err(error)));
                }
            }
        }
        self.finish();
        Poll::Ready(None)
    }
}

impl HeldBody {
    fn finish(&mut self) {
        if !self.finished {
            self.active.fetch_sub(1, Ordering::SeqCst);
            self.events.send(Event::Finished(self.index)).unwrap();
            self.finished = true;
        }
    }
}

pub(super) struct GatedProject {
    pub(super) project: S3Project,
    events: Sender<Event>,
    pub(super) incoming: Receiver<Event>,
    pub(super) peak: Arc<AtomicUsize>,
}

fn gated_project(record: &[u8], indices: &[usize], corrupt: bool) -> GatedProject {
    let reads = indices.iter().map(|&index| {
        let start = index * CHUNK_BYTES;
        let mut bytes = record[start..start + CHUNK_BYTES].to_vec();
        if corrupt && index == 0 {
            bytes[0] ^= 1;
        }
        (index, record_get(record.len(), start, &bytes))
    });
    gated_responses(suffix_get(record), reads)
}

pub(super) fn gated_responses(
    suffix: ProjectGet,
    payloads: impl IntoIterator<Item = (usize, ProjectGet)>,
) -> GatedProject {
    let mut reads: HashMap<_, VecDeque<_>> = HashMap::new();
    for (
        index,
        ProjectGet {
            range,
            reply,
            if_match,
            ..
        },
    ) in payloads
    {
        reads.entry(range).or_default().push_back(GatedReply {
            index,
            etag: if_match,
            reply,
        });
    }
    let (events, incoming) = mpsc::channel();
    let peak = Arc::new(AtomicUsize::new(0));
    let connector = GatedGets {
        origin: Mutex::new(Some(suffix.reply)),
        reads: Mutex::new(reads),
        events: events.clone(),
        active: Arc::new(AtomicUsize::new(0)),
        peak: peak.clone(),
    };
    let location = "s3://test-bucket/test-key".parse().unwrap();
    let project = S3Project::with_transport(
        &location,
        transport(SharedHttpConnector::new(connector), GATE_TIMEOUT),
        crate::ProjectCacheBudget::default(),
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

pub(super) fn next_event(events: &Receiver<Event>) -> Event {
    events.recv_timeout(GATE_TIMEOUT).unwrap()
}

pub(super) fn first_wave(
    events: &Receiver<Event>,
    expected: &[usize],
) -> HashMap<usize, oneshot::Sender<io::Result<()>>> {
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

pub(super) fn finish(
    events: &Receiver<Event>,
    index: usize,
    release: oneshot::Sender<io::Result<()>>,
) {
    complete(events, index, release, Ok(()));
}

pub(super) fn complete(
    events: &Receiver<Event>,
    index: usize,
    release: oneshot::Sender<io::Result<()>>,
    body: io::Result<()>,
) {
    release.send(body).unwrap();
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
        let mut first_releases = first_wave(&incoming, &groups[0]);
        let second = scope.spawn(|| read_range(&project, &blobs[1], 0, usize::MAX));
        let [released, remaining @ ..] = groups[0];
        finish(
            &incoming,
            released,
            first_releases.remove(&released).unwrap(),
        );
        for index in groups[1] {
            let mut releases = first_wave(&incoming, &[index]);
            finish(&incoming, index, releases.remove(&index).unwrap());
        }
        for index in remaining {
            finish(&incoming, index, first_releases.remove(&index).unwrap());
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
fn spec_parallel_003_bound() {
    let first_indices = [0, 2, 4];
    let single = 6;
    let second_indices = [8, 10, 12, 14];
    let indices = [
        first_indices.as_slice(),
        &[single],
        second_indices.as_slice(),
    ]
    .concat();
    let (record, stored) = chunked_record(17, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let first_blob = chunks_blob(first_indices.map(|index| parts[index].clone()).to_vec()).unwrap();
    let second_blob =
        chunks_blob(second_indices.map(|index| parts[index].clone()).to_vec()).unwrap();
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_project(&record, &indices, false);
    let expected = |indices: &[usize]| {
        indices
            .iter()
            .flat_map(|&index| &record[index * CHUNK_BYTES..(index + 1) * CHUNK_BYTES])
            .copied()
            .collect::<Vec<_>>()
    };
    thread::scope(|scope| {
        let first = scope.spawn(|| read_range(&project, &first_blob, 0, usize::MAX));
        let mut first_releases = first_wave(&incoming, &first_indices);
        let one = scope.spawn(|| read_range(&project, &parts[single], 0, usize::MAX));
        let mut single_release = first_wave(&incoming, &[single]);
        let second = scope.spawn(|| read_range(&project, &second_blob, 0, usize::MAX));

        finish(&incoming, single, single_release.remove(&single).unwrap());
        for index in second_indices {
            let mut releases = first_wave(&incoming, &[index]);
            finish(&incoming, index, releases.remove(&index).unwrap());
        }
        assert_eq!(second.join().unwrap().unwrap(), expected(&second_indices));
        assert_eq!(one.join().unwrap().unwrap(), expected(&[single]));
        for index in first_indices {
            finish(&incoming, index, first_releases.remove(&index).unwrap());
        }
        assert_eq!(first.join().unwrap().unwrap(), expected(&first_indices));
    });
    assert_eq!(peak.load(Ordering::SeqCst), 4);
}

#[test]
fn spec_parallel_003_distinct() {
    let groups = [[0, 2], [4, 6]];
    let (record, stored) = chunked_record(9, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let blobs = groups
        .map(|indices| chunks_blob(indices.map(|index| parts[index].clone()).to_vec()).unwrap());
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_project(&record, &groups.concat(), false);
    thread::scope(|scope| {
        let first = scope.spawn(|| read_range(&project, &blobs[0], 0, usize::MAX));
        let mut releases = first_wave(&incoming, &groups[0]);
        let second = scope.spawn(|| read_range(&project, &blobs[1], 0, usize::MAX));
        releases.extend(first_wave(&incoming, &groups[1]));

        for (worker, indices) in [second, first].into_iter().zip(groups.into_iter().rev()) {
            for index in indices {
                finish(&incoming, index, releases.remove(&index).unwrap());
            }
            let expected = indices
                .map(|index| &record[index * CHUNK_BYTES..(index + 1) * CHUNK_BYTES])
                .concat();
            assert_eq!(worker.join().unwrap().unwrap(), expected);
        }
    });
    assert_eq!(peak.load(Ordering::SeqCst), 4);
}

#[test]
fn spec_locality_004_duplicate() {
    let window = 1024 * 1024;
    let distinct_start = 2 + window / CHUNK_BYTES;
    let (record, stored) = chunked_record(distinct_start + 5, CHUNK_BYTES);
    let parts = chunked_file(&stored).parts();
    let first = chunks_blob(parts[1..3].to_vec()).unwrap();
    let overlap =
        chunks_blob([&parts[1..3], &parts[distinct_start..distinct_start + 2]].concat()).unwrap();
    let warm = &record[..CHUNK_BYTES];
    let shared = &record[CHUNK_BYTES..3 * CHUNK_BYTES];
    let prefetched = &record[CHUNK_BYTES..CHUNK_BYTES + window / 4];
    let distinct = &record[distinct_start * CHUNK_BYTES..(distinct_start + 2) * CHUNK_BYTES];
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_responses(
        suffix_get(&record),
        [
            (0, record_get(record.len(), 0, warm)),
            (1, record_get(record.len(), CHUNK_BYTES, prefetched)),
            (
                2,
                record_get(record.len(), distinct_start * CHUNK_BYTES, distinct),
            ),
        ],
    );

    thread::scope(|scope| {
        let warmup = scope.spawn(|| read_range(&project, &parts[0], 0, usize::MAX));
        let mut initial = first_wave(&incoming, &[0]);
        finish(&incoming, 0, initial.remove(&0).unwrap());
        assert_eq!(warmup.join().unwrap().unwrap(), warm);

        let leader = scope.spawn(|| read_range(&project, &first, 0, usize::MAX));
        let mut common = first_wave(&incoming, &[1]);
        let duplicate = scope.spawn(|| read_range(&project, &first, 0, usize::MAX));
        let follower = scope.spawn(|| read_range(&project, &overlap, 0, usize::MAX));
        let mut unrelated = first_wave(&incoming, &[2]);
        finish(&incoming, 2, unrelated.remove(&2).unwrap());
        finish(&incoming, 1, common.remove(&1).unwrap());

        assert_eq!(leader.join().unwrap().unwrap(), shared);
        assert_eq!(duplicate.join().unwrap().unwrap(), shared);
        assert_eq!(
            follower.join().unwrap().unwrap(),
            [shared, distinct].concat()
        );
    });
    assert!(matches!(
        incoming.try_recv(),
        Err(mpsc::TryRecvError::Empty)
    ));
    assert_eq!(peak.load(Ordering::SeqCst), 2);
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
        record_get(record.len(), demand, &record[demand..demand + window / 2]),
    ]
    .into_iter()
    .chain((demand + window / 2..size).step_by(window).map(|start| {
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
    assert_eq!(calls.load(Ordering::Relaxed), 11);
}

#[test]
fn sequential_read_ahead_checks_identity_and_each_new_leaf() {
    let (record, stored) = chunked_record(18, CHUNK_BYTES);
    let blob = chunked_file(&stored);
    let demand = 2 * CHUNK_BYTES;
    let window_end = demand + 8 * CHUNK_BYTES;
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

#[test]
fn scan_independence_preserves_small_windows_and_chunk_read_ahead() {
    let (store, requests) = project_requests([]);
    let small_limit = 16 * 1024;
    let boundary = 256 * 1024;
    let span = |offset, size| Span {
        revision: 1,
        offset,
        size,
        digest: [0; 32],
    };
    let small = span(0, small_limit);
    let same_window = span(small_limit, small_limit + 1);
    let overlapping = span(boundary - small_limit, small_limit + 1);
    let next_window = span(boundary, small_limit);
    assert!(!store.independent_reads(small, same_window));
    assert!(!store.independent_reads(same_window, small));
    assert!(!store.independent_reads(small, overlapping));
    assert!(!store.independent_reads(next_window, overlapping));
    assert!(store.independent_reads(small, next_window));
    assert!(store.independent_reads(same_window, overlapping));
    assert!(store.independent_reads(
        small,
        Span {
            revision: 2,
            ..same_window
        }
    ));

    let chunk = Span {
        revision: 2,
        ..span(0, CHUNK_BYTES as u64)
    };
    assert!(!store.independent_reads(chunk, small));
    assert!(!store.independent_reads(small, chunk));
    assert_eq!(requests.load(Ordering::Relaxed), 0);
}
