use nessa_storage_reader::{RangeSource, Reader, Stats};
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct RecordingSource {
    calls: Mutex<Vec<(u64, u64)>>,
}

impl RangeSource for RecordingSource {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        self.calls.lock().unwrap().push((start, end));
        Ok(sample(start, end))
    }
}

fn sample(start: u64, end: u64) -> Vec<u8> {
    (start..end)
        .map(|position| (position % 251) as u8)
        .collect()
}

#[test]
fn aligns_and_batches_misses_without_speculative_reads() {
    let source = Arc::new(RecordingSource::default());
    let reader = Reader::new(source.clone(), 40, 4, 40).unwrap();

    assert_eq!(reader.read_at(8, 1).unwrap(), sample(8, 9));
    assert_eq!(reader.read_at(2, 12).unwrap(), sample(2, 14));
    assert_eq!(*source.calls.lock().unwrap(), [(8, 12), (0, 8), (12, 16)]);
    assert_eq!(
        reader.stats(),
        Stats {
            hits: 1,
            misses: 4,
            fetches: 3,
            fetched_bytes: 16,
            resident_bytes: 16,
            evictions: 0,
        }
    );
}

#[test]
fn spec_read_002_zero_budget() {
    let source = Arc::new(RecordingSource::default());
    let block_size = 256 * 1024;
    let reader = Reader::new(source.clone(), 5 * block_size, block_size as usize, 0).unwrap();

    let end = 5 * block_size - 1;
    assert_eq!(
        reader.read_at(1, (end - 1) as usize).unwrap(),
        sample(1, end)
    );
    assert_eq!(reader.read_at(1, 1).unwrap(), sample(1, 2));
    assert_eq!(
        *source.calls.lock().unwrap(),
        [
            (0, 4 * block_size),
            (4 * block_size, 5 * block_size),
            (0, block_size)
        ]
    );
    assert_eq!(reader.stats().resident_bytes, 0);
    assert_eq!(reader.stats().hits, 0);
}

#[test]
fn spec_read_002_eviction() {
    let source = Arc::new(RecordingSource::default());
    let reader = Reader::new(source.clone(), 14, 4, 8).unwrap();

    for offset in [0, 4, 1, 8, 2, 12, 9, 3] {
        assert_eq!(
            reader.read_at(offset, 1).unwrap(),
            sample(offset, offset + 1)
        );
        assert!(reader.stats().resident_bytes <= 8);
    }
    assert_eq!(
        *source.calls.lock().unwrap(),
        [(0, 4), (4, 8), (8, 12), (12, 14), (8, 12), (0, 4)]
    );
    assert_eq!(reader.stats().evictions, 4);
    assert_eq!(reader.stats().resident_bytes, 8);
}

#[test]
fn handles_eof_even_when_offset_plus_length_overflows() {
    let source = Arc::new(RecordingSource::default());
    let reader = Reader::new(source.clone(), u64::MAX, 8, 4).unwrap();

    assert_eq!(reader.size(), u64::MAX);
    assert!(reader.read_at(u64::MAX, usize::MAX).unwrap().is_empty());
    assert!(reader.read_at(0, 0).unwrap().is_empty());
    assert_eq!(reader.stats(), Stats::default());
    assert_eq!(
        reader.read_at(u64::MAX - 9, 64).unwrap(),
        sample(u64::MAX - 9, u64::MAX)
    );
    assert_eq!(*source.calls.lock().unwrap(), [(u64::MAX - 15, u64::MAX)]);
    assert_eq!(reader.stats().resident_bytes, 0);

    let empty = Reader::new(source.clone(), 0, 8, 4).unwrap();
    assert!(empty.read_at(0, 1).unwrap().is_empty());
    assert_eq!(empty.stats(), Stats::default());
    assert_eq!(
        Reader::new(source, 1, 0, 4).err().unwrap().kind(),
        io::ErrorKind::InvalidInput
    );
}

struct InvalidResponses {
    calls: AtomicUsize,
}

impl RangeSource for InvalidResponses {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        let mut bytes = sample(start, end);
        match self.calls.fetch_add(1, Ordering::Relaxed) {
            0 => {
                bytes.pop();
            }
            1 => bytes.push(0),
            2 => return Err(io::ErrorKind::TimedOut.into()),
            _ => {}
        }
        Ok(bytes)
    }
}

#[test]
fn rejects_invalid_responses_and_retries_the_whole_batch() {
    let source = Arc::new(InvalidResponses {
        calls: AtomicUsize::new(0),
    });
    let reader = Reader::new(source, 8, 4, 8).unwrap();

    for kind in [
        io::ErrorKind::UnexpectedEof,
        io::ErrorKind::InvalidData,
        io::ErrorKind::TimedOut,
    ] {
        assert_eq!(reader.read_at(0, 8).unwrap_err().kind(), kind);
        assert_eq!(reader.stats().resident_bytes, 0);
    }

    assert_eq!(reader.read_at(0, 8).unwrap(), sample(0, 8));
    assert_eq!(reader.read_at(0, 8).unwrap(), sample(0, 8));
    assert_eq!(
        reader.stats(),
        Stats {
            hits: 2,
            misses: 8,
            fetches: 4,
            fetched_bytes: 24,
            resident_bytes: 8,
            evictions: 0,
        }
    );
}

enum FirstFetch {
    Success,
    Failure,
    Panic,
}

struct BlockingSource {
    calls: Sender<(u64, u64)>,
    release: Mutex<Receiver<()>>,
    first: AtomicUsize,
    first_fetch: FirstFetch,
}

impl RangeSource for BlockingSource {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        let first = self.first.fetch_add(1, Ordering::Relaxed) == 0;
        self.calls.send((start, end)).unwrap();
        if first {
            self.release.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
            match self.first_fetch {
                FirstFetch::Success => {}
                FirstFetch::Failure => return Err(io::ErrorKind::ConnectionReset.into()),
                FirstFetch::Panic => panic!("test source panic"),
            }
        }
        Ok(sample(start, end))
    }
}

fn blocked_reader(
    first_fetch: FirstFetch,
    cache_bytes: usize,
) -> (Arc<Reader>, Receiver<(u64, u64)>, Sender<()>) {
    let (calls_send, calls_receive) = channel();
    let (release_send, release_receive) = channel();
    let source = Arc::new(BlockingSource {
        calls: calls_send,
        release: Mutex::new(release_receive),
        first: AtomicUsize::new(0),
        first_fetch,
    });
    let reader = Arc::new(Reader::new(source, 32, 4, cache_bytes).unwrap());
    (reader, calls_receive, release_send)
}

fn wait_for_misses(reader: &Reader, expected: u64) {
    let deadline = Instant::now() + TIMEOUT;
    while reader.stats().misses != expected {
        assert!(
            Instant::now() < deadline,
            "overlapping read did not join the batch"
        );
        thread::yield_now();
    }
}

fn concurrent_reads(first_fetch: FirstFetch) {
    let fail = matches!(first_fetch, FirstFetch::Failure);
    let (reader, calls_receive, release_send) = blocked_reader(first_fetch, 0);
    let lead = reader.clone();
    let lead = thread::spawn(move || lead.read_at(2, 8));
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (0, 12));

    let overlap = reader.clone();
    let overlap = thread::spawn(move || overlap.read_at(5, 4));
    wait_for_misses(&reader, 5);
    assert_eq!(reader.stats().fetches, 1);
    release_send.send(()).unwrap();

    let lead = lead.join().unwrap();
    let overlap = overlap.join().unwrap();
    if fail {
        assert_eq!(lead.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(overlap.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(reader.read_at(5, 4).unwrap(), sample(5, 9));
        assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (4, 12));
    } else {
        assert_eq!(lead.unwrap(), sample(2, 10));
        assert_eq!(overlap.unwrap(), sample(5, 9));
        assert_eq!(reader.stats().fetched_bytes, 12);
    }
    assert_eq!(reader.stats().resident_bytes, 0);
    assert!(calls_receive.try_recv().is_err());
}

#[test]
fn spec_read_002_shared_miss() {
    concurrent_reads(FirstFetch::Success);
}

#[test]
fn spec_read_002_failed_retry() {
    concurrent_reads(FirstFetch::Failure);
}

#[test]
fn spec_read_002_source_panic() {
    let (reader, calls_receive, release_send) = blocked_reader(FirstFetch::Panic, 16);
    let (leader_done, leader_result) = channel();
    let lead = reader.clone();
    thread::spawn(move || {
        let result = catch_unwind(AssertUnwindSafe(|| lead.read_at(2, 8)));
        leader_done.send(result).unwrap();
    });
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (0, 12));

    let (waiter_done, waiter_result) = channel();
    let waiter = reader.clone();
    thread::spawn(move || {
        waiter_done.send(waiter.read_at(5, 4)).unwrap();
    });
    wait_for_misses(&reader, 5);
    assert_eq!(reader.stats().fetches, 1);
    release_send.send(()).unwrap();

    let panic = leader_result.recv_timeout(TIMEOUT).unwrap().unwrap_err();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"test source panic"));
    let error = waiter_result.recv_timeout(TIMEOUT).unwrap().unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    assert_eq!(error.to_string(), "range source panicked");
    assert_eq!(reader.stats().resident_bytes, 0);
    assert_eq!(reader.stats().fetched_bytes, 0);

    let (retry_done, retry_result) = channel();
    let retry = reader.clone();
    thread::spawn(move || {
        retry_done.send(retry.read_at(5, 4)).unwrap();
    });
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (4, 12));
    assert_eq!(
        retry_result.recv_timeout(TIMEOUT).unwrap().unwrap(),
        sample(5, 9)
    );
    assert_eq!(reader.stats().fetches, 2);
    assert_eq!(reader.stats().resident_bytes, 8);
}

#[test]
fn spec_read_002_disjoint_progress() {
    let (reader, calls_receive, release_send) = blocked_reader(FirstFetch::Success, 0);
    let lead = reader.clone();
    let lead = thread::spawn(move || lead.read_at(2, 8));
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (0, 12));

    let disjoint = reader.clone();
    let disjoint = thread::spawn(move || disjoint.read_at(17, 1));
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), (16, 20));
    assert_eq!(disjoint.join().unwrap().unwrap(), sample(17, 18));

    release_send.send(()).unwrap();
    assert_eq!(lead.join().unwrap().unwrap(), sample(2, 10));
    assert_eq!(reader.stats().fetches, 2);
}

#[test]
fn checks_maximum_vector_size_and_allocates_output_as_bytes_arrive() {
    struct FailingSource;

    impl RangeSource for FailingSource {
        fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
            assert_eq!((start, end), (0, 256));
            Err(io::ErrorKind::TimedOut.into())
        }
    }

    let source = Arc::new(FailingSource);
    assert_eq!(
        Reader::new(source.clone(), u64::MAX, usize::MAX, 0)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidInput
    );

    let reader = Reader::new(source, u64::MAX, 1, 0).unwrap();
    assert_eq!(
        reader.read_at(0, usize::MAX).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(reader.stats(), Stats::default());
    assert_eq!(
        reader.read_at(0, isize::MAX as usize).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(reader.stats().fetches, 1);
}

struct GatedSource {
    calls: Sender<u64>,
    available: Condvar,
    permits: Mutex<usize>,
}

impl GatedSource {
    fn release(&self, permits: usize) {
        *self.permits.lock().unwrap() += permits;
        self.available.notify_all();
    }
}

impl RangeSource for GatedSource {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        self.calls.send(start).unwrap();
        let permits = self.permits.lock().unwrap();
        let (mut permits, _) = self
            .available
            .wait_timeout_while(permits, TIMEOUT, |permits| *permits == 0)
            .unwrap();
        assert!(*permits > 0, "test did not release the fetch");
        *permits -= 1;
        Ok(sample(start, end))
    }
}

#[test]
fn caps_disjoint_fetches_without_blocking_shared_or_cached_reads() {
    let (calls_send, calls_receive) = channel();
    let source = Arc::new(GatedSource {
        calls: calls_send,
        available: Condvar::new(),
        permits: Mutex::new(1),
    });
    let reader = Arc::new(Reader::new(source.clone(), 16, 1, 16).unwrap());
    let lookup = |offset| {
        let reader = reader.clone();
        thread::spawn(move || reader.read_at(offset, 1).unwrap())
    };

    assert_eq!(reader.read_at(0, 1).unwrap(), [0]);
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), 0);
    let simultaneous: Vec<_> = (1..=8).map(lookup).collect();
    let mut first_calls: Vec<_> = (1..=8)
        .map(|_| calls_receive.recv_timeout(TIMEOUT).unwrap())
        .collect();
    first_calls.sort_unstable();
    assert_eq!(first_calls, (1..=8).collect::<Vec<_>>());

    let overflow = lookup(9);
    let shared = lookup(1);
    let cached = lookup(0);
    assert_eq!(cached.join().unwrap(), [0]);
    let deadline = Instant::now() + TIMEOUT;
    while reader.stats().misses < 10 {
        assert!(
            Instant::now() < deadline,
            "overlapping read did not join the saturated batch"
        );
        thread::yield_now();
    }
    assert_eq!(reader.stats().misses, 10);
    assert_eq!(reader.stats().fetches, 9);
    assert!(matches!(
        calls_receive.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    source.release(1);
    assert_eq!(calls_receive.recv_timeout(TIMEOUT).unwrap(), 9);
    source.release(8);
    for (index, read) in simultaneous.into_iter().enumerate() {
        assert_eq!(read.join().unwrap(), [(index + 1) as u8]);
    }
    assert_eq!(overflow.join().unwrap(), [9]);
    assert_eq!(shared.join().unwrap(), [1]);
    assert_eq!(reader.stats().fetches, 10);
}
