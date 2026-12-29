use std::{
    io::{self, ErrorKind},
    ops::Range,
    sync::{Barrier, atomic::Ordering},
    thread,
};

use nessa_storage_project::{CHUNK_BYTES, ReadMode, Snapshot, Span, Store, Tree, digest};
use nessa_storage_records::encode;

use super::{
    ProjectGet,
    fetch::{GatedProject, complete, finish, first_wave, gated_responses},
    local_file, paged_get, project_requests, project_requests_with_cache_budget, record_get,
    suffix_get,
};
use crate::S3Project;

const WINDOW: usize = 256 * 1024;
const FILE: usize = 4096;

struct Record {
    revision: u64,
    bytes: Vec<u8>,
    payload: usize,
}

impl Record {
    fn new(revision: u64, payload: usize) -> Self {
        let data = (0..payload)
            .map(|index| (index / FILE + revision as usize) as u8)
            .collect();
        let (bytes, _) = encode(&Snapshot {
            revision,
            author: "alice".into(),
            tree: Tree::from([("payload.bin".into(), local_file(data))]),
        })
        .unwrap();
        Self {
            revision,
            bytes,
            payload,
        }
    }

    fn suffix(&self) -> ProjectGet {
        paged_get(self.revision, suffix_get(&self.bytes))
    }

    fn get(&self, range: Range<usize>) -> ProjectGet {
        paged_get(
            self.revision,
            record_get(self.bytes.len(), range.start, &self.bytes[range]),
        )
    }

    fn window(&self, index: usize) -> ProjectGet {
        self.get(index * WINDOW..((index + 1) * WINDOW).min(self.payload))
    }

    fn span(&self, offset: usize, size: usize) -> Span {
        Span {
            revision: self.revision,
            offset: offset as u64,
            size: size as u64,
            digest: digest(&self.bytes[offset..offset + size]),
        }
    }

    fn assert_read(&self, project: &S3Project, offset: usize, size: usize) {
        let result = project.read_verified(self.span(offset, size)).unwrap();
        assert_eq!(&*result, &self.bytes[offset..offset + size]);
    }
}

#[test]
fn spec_budget_004_oversized() {
    let size = 1024 * 1024;
    let record = Record::new(1, size + WINDOW);
    let (project, calls) = project_requests_with_cache_budget(
        [record.suffix(), record.get(0..size), record.get(0..size)],
        "1".parse().unwrap(),
    );

    for requests in [2, 3] {
        record.assert_read(&project, 0, size);
        assert_eq!(calls.load(Ordering::Relaxed), requests);
    }
}

#[test]
fn spec_budget_006_mixed_reads() {
    let small = Record::new(1, 2 * WINDOW + 160 * 1024);
    let chunks = Record::new(2, 2 * WINDOW);
    let chunk = CHUNK_BYTES;
    let (project, calls) = project_requests_with_cache_budget(
        [
            small.suffix(),
            small.window(0),
            small.window(1),
            small.window(2),
            chunks.suffix(),
            chunks.get(0..chunk),
            chunks.get(chunk..2 * chunk),
            chunks.get(2 * chunk..3 * chunk),
        ],
        "1".parse().unwrap(),
    );

    for index in 0..3 {
        small.assert_read(&project, index * WINDOW, FILE);
    }
    for index in 0..3 {
        chunks.assert_read(&project, index * chunk, chunk);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 8);
}

#[test]
fn spec_budget_007_unadmittable_window() {
    let chunks = Record::new(1, 4 * WINDOW);
    let small = Record::new(2, 2 * WINDOW);
    let chunk = CHUNK_BYTES;
    let (project, calls) = project_requests_with_cache_budget(
        [
            chunks.suffix(),
            chunks.get(0..8 * chunk),
            small.suffix(),
            small.get(FILE..2 * FILE),
            small.get(2 * FILE..3 * FILE),
        ],
        "1".parse().unwrap(),
    );

    let spans = [0, 1, 2, 3].map(|index| chunks.span(index * chunk, chunk));
    let loaded = project
        .read_verified_batch(&spans, ReadMode::Adaptive)
        .unwrap();
    for (index, bytes) in loaded.iter().enumerate() {
        assert_eq!(&**bytes, &chunks.bytes[index * chunk..(index + 1) * chunk]);
    }
    for offset in [FILE, 2 * FILE, FILE] {
        small.assert_read(&project, offset, FILE);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn spec_budget_005_retry() {
    let record = Record::new(1, WINDOW);
    let span = record.span(FILE, FILE);
    let required = FILE..2 * FILE;
    let mut corrupt = record.bytes[required.clone()].to_vec();
    corrupt[0] ^= 1;
    let bad = paged_get(1, record_get(record.bytes.len(), FILE, &corrupt));
    let (project, calls) = project_requests_with_cache_budget(
        [
            record.suffix(),
            bad,
            record.get(required.clone()),
            record.get(required),
        ],
        "0".parse().unwrap(),
    );

    let error = project.read_verified(span).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    for requests in [3, 4] {
        record.assert_read(&project, FILE, FILE);
        assert_eq!(calls.load(Ordering::Relaxed), requests);
    }
}

#[test]
fn spec_fetch_002_alternating() {
    let first = Record::new(1, 3 * WINDOW);
    let second = Record::new(2, WINDOW);
    let (project, calls) = project_requests([
        first.suffix(),
        first.window(0),
        first.window(2),
        second.suffix(),
        second.window(0),
    ]);

    first.assert_read(&project, WINDOW - FILE, FILE);
    first.assert_read(&project, 2 * WINDOW + 9 * FILE, FILE);
    second.assert_read(&project, WINDOW - FILE, FILE);
    first.assert_read(&project, WINDOW - 2 * FILE, FILE);
    second.assert_read(&project, WINDOW - 2 * FILE, FILE);
    first.assert_read(&project, 2 * WINDOW + 8 * FILE, FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn spec_fetch_002_boundary() {
    let record = Record::new(1, WINDOW + 3 * FILE);
    let crossing = WINDOW - FILE..WINDOW + FILE;
    let corrupt = WINDOW + FILE;
    let mut window = record.bytes[WINDOW..record.payload].to_vec();
    window[corrupt - WINDOW] ^= 1;
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(crossing.clone()),
        paged_get(1, record_get(record.bytes.len(), WINDOW, &window)),
    ]);

    record.assert_read(&project, crossing.start, crossing.len());
    record.assert_read(&project, WINDOW + 2 * FILE, FILE);
    let error = project
        .read_verified(record.span(corrupt, FILE))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    record.assert_read(&project, crossing.start, crossing.len());
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_fetch_002_reuse() {
    const LARGE: usize = 64 * 1024;
    let record = Record::new(1, 2 * WINDOW);
    let crossing = WINDOW - LARGE / 2..WINDOW + LARGE / 2;
    let corrupt = 2 * LARGE;
    let mut window = record.bytes[..WINDOW].to_vec();
    window[corrupt + LARGE - 1] ^= 1;
    let (project, calls) = project_requests([
        record.suffix(),
        paged_get(1, record_get(record.bytes.len(), 0, &window)),
        record.window(1),
        record.get(crossing.start..WINDOW),
    ]);

    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + FILE, FILE);
    record.assert_read(&project, LARGE, LARGE);

    let demands = [
        record.span(3 * LARGE, LARGE),
        record.span(WINDOW + LARGE, LARGE),
    ];
    let files = project
        .read_verified_batch(&demands, ReadMode::Adaptive)
        .unwrap();
    for (span, bytes) in demands.iter().zip(files) {
        let offset = span.offset as usize;
        assert_eq!(&*bytes, &record.bytes[offset..offset + LARGE]);
    }

    let error = project
        .read_verified(record.span(corrupt, LARGE))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    record.assert_read(&project, crossing.start, crossing.len());
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_fetch_002_eviction() {
    let record = Record::new(1, 9 * WINDOW);
    let requests = std::iter::once(record.suffix())
        .chain((0..9).map(|index| record.window(index)))
        .chain(std::iter::once(record.window(0)));
    let (project, calls) = project_requests(requests);

    for index in 0..9 {
        record.assert_read(&project, index * WINDOW + 2 * FILE, FILE);
    }
    record.assert_read(&project, 2 * FILE, FILE);
    record.assert_read(&project, 8 * WINDOW + FILE, FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 10);
    record.assert_read(&project, FILE, FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 11);
}

#[test]
fn spec_parallel_003_shared() {
    let record = Record::new(1, 3 * WINDOW);
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_responses(
        record.suffix(),
        [(0, record.window(0)), (1, record.window(1))],
    );
    let entering = Barrier::new(2);
    thread::scope(|scope| {
        let first = scope.spawn(|| record.assert_read(&project, FILE, 2 * FILE));
        let mut releases = first_wave(&incoming, &[0]);
        let peer = scope.spawn(|| {
            entering.wait();
            record.assert_read(&project, 2 * FILE, 2 * FILE);
        });
        entering.wait();
        let independent = scope.spawn(|| record.assert_read(&project, WINDOW + FILE, FILE));
        releases.extend(first_wave(&incoming, &[1]));
        finish(&incoming, 1, releases.remove(&1).unwrap());
        independent.join().unwrap();
        finish(&incoming, 0, releases.remove(&0).unwrap());
        first.join().unwrap();
        peer.join().unwrap();
    });
    assert_eq!(peak.load(Ordering::SeqCst), 2);
}

#[test]
fn spec_parallel_003_retry() {
    let record = Record::new(1, 2 * WINDOW);
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_responses(
        record.suffix(),
        [(0, record.window(0)), (1, record.window(0))],
    );
    let entering = Barrier::new(2);
    thread::scope(|scope| {
        let first = scope.spawn(|| project.read_verified(record.span(FILE, 2 * FILE)));
        let mut failed = first_wave(&incoming, &[0]);
        let peer = scope.spawn(|| {
            entering.wait();
            record.assert_read(&project, 2 * FILE, 2 * FILE);
        });
        entering.wait();
        complete(
            &incoming,
            0,
            failed.remove(&0).unwrap(),
            Err(io::Error::other("failed fixture body")),
        );
        let mut retry = first_wave(&incoming, &[1]);
        finish(&incoming, 1, retry.remove(&1).unwrap());
        let error = first.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "S3 response body ended with an error");
        peer.join().unwrap();
    });
    record.assert_read(&project, FILE, 2 * FILE);
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

#[test]
fn spec_locality_003_crossing() {
    let record = Record::new(1, 3 * WINDOW);
    let other = Record::new(2, 3 * WINDOW);
    let crossing = WINDOW - FILE..WINDOW + FILE;

    let (project, calls) = project_requests([record.suffix(), record.window(0), record.window(1)]);
    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + 2 * FILE, FILE);
    record.assert_read(&project, crossing.start, crossing.len());
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    for wrong_revision in [false, true] {
        let mut requests = vec![record.suffix(), record.window(0)];
        if wrong_revision {
            requests.extend([other.suffix(), other.window(1)]);
        }
        requests.push(record.get(WINDOW..crossing.end));
        let (project, calls) = project_requests(requests);
        record.assert_read(&project, FILE, FILE);
        if wrong_revision {
            other.assert_read(&project, WINDOW + 2 * FILE, FILE);
        }
        record.assert_read(&project, crossing.start, crossing.len());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            if wrong_revision { 5 } else { 3 }
        );
    }
}

#[test]
fn spec_locality_003_corrupt() {
    let record = Record::new(1, 3 * WINDOW);
    let crossing = WINDOW - FILE..WINDOW + FILE;
    let mut right = record.bytes[WINDOW..2 * WINDOW].to_vec();
    right[FILE - 1] ^= 1;
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(0),
        paged_get(1, record_get(record.bytes.len(), WINDOW, &right)),
        record.get(crossing.clone()),
    ]);

    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + 2 * FILE, FILE);
    let error = project
        .read_verified(record.span(crossing.start, crossing.len()))
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    record.assert_read(&project, crossing.start, crossing.len());
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_plan_001_sparse() {
    let record = Record::new(1, 3 * WINDOW);
    let offset = WINDOW + 3 * FILE;
    let span = record.span(offset, FILE);
    let (project, calls) = project_requests([record.suffix(), record.get(offset..offset + FILE)]);

    let files = project
        .read_verified_batch(&[span], ReadMode::Exact)
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(&*files[0], &record.bytes[offset..offset + FILE]);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn spec_plan_001_dense() {
    let record = Record::new(1, 4 * WINDOW);
    let isolated = 3 * WINDOW + FILE;
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(0..2 * CHUNK_BYTES),
        record.get(isolated..isolated + FILE),
        record.get(2 * CHUNK_BYTES..4 * CHUNK_BYTES),
        record.get(4 * CHUNK_BYTES..record.payload),
    ]);

    let prefix = [
        record.span(0, CHUNK_BYTES),
        record.span(CHUNK_BYTES, CHUNK_BYTES),
    ];
    let files = project
        .read_verified_batch(&prefix, ReadMode::Adaptive)
        .unwrap();
    assert_eq!(
        [&*files[0], &*files[1]].concat(),
        &record.bytes[..2 * CHUNK_BYTES]
    );

    let exact = project
        .read_verified_batch(&[record.span(isolated, FILE)], ReadMode::Exact)
        .unwrap();
    assert_eq!(&*exact[0], &record.bytes[isolated..isolated + FILE]);
    let middle = [
        record.span(2 * CHUNK_BYTES, CHUNK_BYTES),
        record.span(3 * CHUNK_BYTES, CHUNK_BYTES),
    ];
    let files = project
        .read_verified_batch(&middle, ReadMode::Exact)
        .unwrap();
    assert_eq!(
        [&*files[0], &*files[1]].concat(),
        &record.bytes[2 * CHUNK_BYTES..4 * CHUNK_BYTES]
    );

    for chunk in 2..6 {
        record.assert_read(&project, chunk * CHUNK_BYTES, CHUNK_BYTES);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 5);
}

#[test]
fn spec_plan_001_cached() {
    let record = Record::new(1, 3 * WINDOW);
    let (project, calls) = project_requests([record.suffix(), record.window(0), record.window(1)]);
    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + FILE, FILE);

    let crossing = record.span(WINDOW - FILE, 2 * FILE);
    let neighbor = record.span(WINDOW + 2 * FILE, FILE);
    let files = project
        .read_verified_batch(&[crossing, neighbor], ReadMode::Exact)
        .unwrap();
    assert_eq!(&*files[0], &record.bytes[WINDOW - FILE..WINDOW + FILE]);
    assert_eq!(
        &*files[1],
        &record.bytes[WINDOW + 2 * FILE..WINDOW + 3 * FILE]
    );

    let mut wrong = crossing;
    wrong.digest[0] ^= 1;
    let error = project
        .read_verified_batch(&[wrong], ReadMode::Exact)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid project file span digest");
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_plan_001_invalid() {
    let record = Record::new(1, 2 * WINDOW);
    let offset = FILE;
    let span = record.span(offset, FILE);
    let mut damaged = record.bytes[offset..offset + FILE].to_vec();
    damaged[0] ^= 1;
    let mut changed = record.get(offset..offset + FILE);
    changed.reply.headers_mut().insert("etag", r#""changed""#);
    let (project, calls) = project_requests([
        record.suffix(),
        changed,
        paged_get(1, record_get(record.bytes.len(), offset, &damaged)),
        record.get(offset..offset + FILE),
    ]);

    let invalid = Span {
        offset: u64::MAX,
        ..span
    };
    let error = project
        .read_verified_batch(&[span, invalid], ReadMode::Exact)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let error = project
        .read_verified_batch(&[span], ReadMode::Exact)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    let error = project
        .read_verified_batch(&[span], ReadMode::Exact)
        .unwrap_err();
    assert_eq!(error.to_string(), "invalid project file span digest");

    let files = project
        .read_verified_batch(&[span], ReadMode::Exact)
        .unwrap();
    assert_eq!(&*files[0], &record.bytes[offset..offset + FILE]);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_merge_001_nearby() {
    let record = Record::new(1, 3 * WINDOW);
    let left = record.span(FILE, FILE);
    let right = record.span(2 * FILE + 1024, FILE);
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(FILE..3 * FILE + 1024),
        record.get(2 * FILE..2 * FILE + 1024),
    ]);
    assert!(project.can_merge_search(&[right, left]));
    assert!(project.can_merge_search(&[left, record.span(2 * FILE, FILE)]));
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let files = project.read_search_batch(&[right, left]).unwrap();
    assert_eq!(&*files[0], &record.bytes[2 * FILE + 1024..3 * FILE + 1024]);
    assert_eq!(&*files[1], &record.bytes[FILE..2 * FILE]);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(project.read_search_batch(&[right, left]).unwrap(), files);
    let gap = record.span(2 * FILE, 1024);
    assert_eq!(
        &*project
            .read_verified_batch(&[gap], ReadMode::Exact)
            .unwrap()[0],
        &record.bytes[2 * FILE..2 * FILE + 1024]
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_merge_001_distant() {
    let record = Record::new(1, 6 * WINDOW);
    let long = record.span(0, 1024 * 1024);
    let tail = record.span(1024 * 1024, FILE);
    let large_gap_left = 0..4 * FILE;
    let large_gap_right = 5 * FILE + 1..9 * FILE + 1;
    let low_demand_left = 0..FILE;
    let low_demand_right = 2 * FILE..3 * FILE;
    for (left, right) in [
        (large_gap_left, large_gap_right),
        (low_demand_left, low_demand_right),
    ] {
        let demands = [
            record.span(left.start, left.len()),
            record.span(right.start, right.len()),
        ];
        let GatedProject {
            project, incoming, ..
        } = gated_responses(
            record.suffix(),
            [
                (0, record.get(left.clone())),
                (1, record.get(right.clone())),
            ],
        );
        assert!(!project.can_merge_search(&[long, tail]));
        assert!(!project.can_merge_search(&demands));
        assert!(!project.can_merge_search(&[demands[0], demands[0], demands[1]]));
        thread::scope(|scope| {
            let worker = scope.spawn(|| project.read_search_batch(&demands));
            let mut releases = first_wave(&incoming, &[0, 1]);
            finish(&incoming, 0, releases.remove(&0).unwrap());
            finish(&incoming, 1, releases.remove(&1).unwrap());
            let files = worker.join().unwrap().unwrap();
            assert_eq!(&*files[0], &record.bytes[left]);
            assert_eq!(&*files[1], &record.bytes[right]);
        });
    }
}

#[test]
fn spec_merge_001_isolation() {
    let first = Record::new(1, 3 * WINDOW);
    let second = Record::new(2, 3 * WINDOW);
    let left = first.span(0, FILE);
    let right = second.span(FILE + 1024, FILE);
    let (project, calls) = project_requests([
        first.suffix(),
        first.get(0..FILE),
        second.suffix(),
        second.get(FILE + 1024..2 * FILE + 1024),
    ]);
    assert!(!project.can_merge_search(&[left, right]));
    project
        .read_verified_batch(&[left], ReadMode::Exact)
        .unwrap();
    let files = project.read_search_batch(&[right, left]).unwrap();
    assert_eq!(&*files[0], &second.bytes[FILE + 1024..2 * FILE + 1024]);
    assert_eq!(&*files[1], &first.bytes[..FILE]);
    assert_eq!(calls.load(Ordering::Relaxed), 4);

    let middle = first.span(FILE + 1024, 2 * FILE);
    let right = first.span(3 * FILE + 2048, FILE);
    let GatedProject {
        project, incoming, ..
    } = gated_responses(
        first.suffix(),
        [
            (0, first.get(FILE + 1024..3 * FILE + 1024)),
            (1, first.get(0..FILE)),
            (2, first.get(3 * FILE + 2048..4 * FILE + 2048)),
        ],
    );
    assert!(project.can_merge_search(&[left, middle, right]));
    thread::scope(|scope| {
        let worker = scope.spawn(|| project.read_verified_batch(&[middle], ReadMode::Exact));
        let mut releases = first_wave(&incoming, &[0]);
        finish(&incoming, 0, releases.remove(&0).unwrap());
        worker.join().unwrap().unwrap();

        let worker = scope.spawn(|| project.read_search_batch(&[left, middle, right]));
        let mut releases = first_wave(&incoming, &[1, 2]);
        finish(&incoming, 1, releases.remove(&1).unwrap());
        finish(&incoming, 2, releases.remove(&2).unwrap());
        let files = worker.join().unwrap().unwrap();
        assert_eq!(&*files[0], &first.bytes[..FILE]);
        assert_eq!(&*files[1], &first.bytes[FILE + 1024..3 * FILE + 1024]);
        assert_eq!(&*files[2], &first.bytes[3 * FILE + 2048..4 * FILE + 2048]);
    });
}

#[test]
fn spec_merge_001_invalid() {
    let record = Record::new(1, 3 * WINDOW);
    let left = record.span(FILE, FILE);
    let right = record.span(2 * FILE + 1024, FILE);
    let range = FILE..3 * FILE + 1024;
    let mut changed = record.get(range.clone());
    changed.reply.headers_mut().insert("etag", r#""changed""#);
    let mut contents = record.bytes[range.clone()].to_vec();
    contents[FILE + 1024] ^= 1;
    let corrupt = paged_get(1, record_get(record.bytes.len(), range.start, &contents));
    let outside = record.span(record.payload, 1);
    let (project, calls) = project_requests([record.suffix(), changed, corrupt, record.get(range)]);

    let overflow = Span {
        offset: u64::MAX,
        ..right
    };
    assert!(!project.can_merge_search(&[left, overflow]));
    let error = project.read_search_batch(&[left, overflow]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    let error = project.read_search_batch(&[left, outside]).unwrap_err();
    assert_eq!(error.to_string(), "S3 project span extends into the index");
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let error = project.read_search_batch(&[left, right]).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    let error = project.read_search_batch(&[left, right]).unwrap_err();
    assert_eq!(error.to_string(), "invalid project file span digest");
    let files = project.read_search_batch(&[left, right]).unwrap();
    assert_eq!(&*files[1], &record.bytes[2 * FILE + 1024..3 * FILE + 1024]);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_cost_001_sparse() {
    let record = Record::new(1, 3 * WINDOW);
    let offset = WINDOW + 3 * FILE;
    let span = record.span(offset, FILE);
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(0..FILE),
        record.get(offset..offset + FILE),
    ]);
    prime_origin(&record, &project);
    let mode = project.estimate_search_read(span, &[], true).unwrap();
    assert!(mode == ReadMode::Exact);
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    let files = project.read_verified_batch(&[span], mode).unwrap();
    assert_eq!(&*files[0], &record.bytes[offset..offset + FILE]);
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    let (adaptive, calls) =
        project_requests([record.suffix(), record.get(0..FILE), record.window(1)]);
    prime_origin(&record, &adaptive);
    assert_eq!(adaptive.read_verified(span).unwrap(), files[0]);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_cost_001_dense() {
    let record = Record::new(1, 3 * WINDOW);
    let demands: Vec<_> = (0..8)
        .map(|index| record.span(WINDOW + index * 8 * FILE, 4 * FILE))
        .collect();
    let (project, calls) =
        project_requests([record.suffix(), record.get(0..FILE), record.window(1)]);
    prime_origin(&record, &project);
    let [first, following @ ..] = demands.as_slice() else {
        unreachable!();
    };
    let mode = project
        .estimate_search_read(*first, following, true)
        .unwrap();
    assert!(mode == ReadMode::Adaptive);
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let (exact, exact_calls) =
        project_requests([record.suffix(), record.get(0..FILE)].into_iter().chain(
            demands.iter().map(|span| {
                let offset = span.offset as usize;
                record.get(offset..offset + span.size as usize)
            }),
        ));
    prime_origin(&record, &exact);
    for demand in demands {
        let files = project.read_verified_batch(&[demand], mode).unwrap();
        assert_eq!(
            files,
            exact
                .read_verified_batch(&[demand], ReadMode::Exact)
                .unwrap()
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    assert_eq!(exact_calls.load(Ordering::Relaxed), 10);
}

#[test]
fn spec_cost_001_bounds() {
    let record = Record::new(1, WINDOW + 10 * FILE);
    let first = record.span(WINDOW, 2 * FILE);
    let near = record.span(WINDOW + 3 * FILE, 2 * FILE);
    let far = record.span(WINDOW + 6 * FILE, 2 * FILE);
    let (project, calls) =
        project_requests([record.suffix(), record.get(0..FILE), record.window(1)]);
    prime_origin(&record, &project);
    assert!(project.can_merge_search(&[first, near]));
    assert!(project.estimate_search_read(first, &[near], true).is_none());
    assert!(project.estimate_search_read(first, &[far], false).is_none());

    let mode = project.estimate_search_read(first, &[far], true).unwrap();
    assert!(mode == ReadMode::Adaptive);
    let first_bytes = project.read_verified_batch(&[first], mode).unwrap();
    assert_eq!(&*first_bytes[0], &record.bytes[WINDOW..WINDOW + 2 * FILE]);
    record.assert_read(&project, WINDOW + 6 * FILE, 2 * FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_cost_001_fallback() {
    let record = Record::new(1, 3 * WINDOW);
    let span = record.span(FILE, FILE);
    let crossing = record.span(WINDOW - FILE, 2 * FILE);
    let fence = record.span(WINDOW + FILE, FILE);
    let (project, calls) = project_requests([record.suffix(), record.get(0..FILE)]);
    assert!(project.estimate_search_read(span, &[], true).is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    prime_origin(&record, &project);
    let foreign = Span {
        revision: 2,
        ..fence
    };
    let overflow = Span {
        offset: u64::MAX,
        ..fence
    };
    for unsupported in [crossing, foreign, overflow, span] {
        assert!(
            project
                .estimate_search_read(span, &[unsupported], true)
                .is_none()
        );
    }
    assert!(project.estimate_search_read(crossing, &[], true).is_none());
    assert!(project.estimate_search_read(span, &[fence], false) == Some(ReadMode::Exact));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn close_demands_share_the_fallback_window() {
    let record = Record::new(1, 3 * WINDOW);
    let first = record.span(WINDOW, 1024);
    let next = record.span(WINDOW + FILE, 1024);
    let (project, calls) =
        project_requests([record.suffix(), record.get(0..FILE), record.window(1)]);
    prime_origin(&record, &project);
    assert!(project.estimate_search_read(first, &[next], true).is_none());
    record.assert_read(&project, WINDOW, 1024);
    record.assert_read(&project, WINDOW + FILE, 1024);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

fn prime_origin(record: &Record, project: &S3Project) {
    project
        .read_verified_batch(&[record.span(0, FILE)], ReadMode::Exact)
        .unwrap();
}

#[test]
fn spec_range_001_edges() {
    let record = Record::new(1, 3 * WINDOW);
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(1),
        record.get(WINDOW - FILE..WINDOW),
        record.get(2 * WINDOW..2 * WINDOW + FILE),
    ]);
    record.assert_read(&project, WINDOW + FILE, FILE);
    record.assert_read(&project, WINDOW - FILE, 2 * FILE);
    record.assert_read(&project, 2 * WINDOW - FILE, 2 * FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_001_crossing() {
    let record = Record::new(1, 4 * WINDOW);
    let size = WINDOW + 2 * FILE;
    let start = WINDOW - FILE;
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(0),
        record.window(2),
        record.get(WINDOW..2 * WINDOW),
    ]);
    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, 2 * WINDOW + FILE, FILE);
    record.assert_read(&project, start, size);
    record.assert_read(&project, start, size);
    assert_eq!(calls.load(Ordering::Relaxed), 4);

    let (project, calls) = project_requests([record.suffix(), record.window(0), record.window(1)]);
    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + FILE, FILE);
    record.assert_read(&project, WINDOW - CHUNK_BYTES, 2 * CHUNK_BYTES);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_range_001_split() {
    let record = Record::new(1, 4 * WINDOW);
    let start = WINDOW - FILE;
    let end = 2 * WINDOW + FILE;
    let (project, calls) =
        project_requests([record.suffix(), record.window(1), record.get(start..end)]);
    record.assert_read(&project, WINDOW + FILE, FILE);
    record.assert_read(&project, start, end - start);
    assert_eq!(calls.load(Ordering::Relaxed), 3);
}

#[test]
fn spec_range_002_changed() {
    let record = Record::new(1, 3 * WINDOW);
    let mut response = record.get(WINDOW..WINDOW + FILE);
    response.reply.headers_mut().insert("etag", r#""changed""#);
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(0),
        response,
        record.get(WINDOW..WINDOW + FILE),
    ]);
    record.assert_read(&project, FILE, FILE);
    let span = record.span(WINDOW - FILE, 2 * FILE);
    let error = project.read_verified(span).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    record.assert_read(&project, WINDOW - FILE, 2 * FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_002_corrupt() {
    let record = Record::new(1, 3 * WINDOW);
    let mut contents = record.bytes[..WINDOW].to_vec();
    contents[WINDOW - 1] ^= 1;
    let corrupt = paged_get(1, record_get(record.bytes.len(), 0, &contents));
    let (project, calls) = project_requests([
        record.suffix(),
        corrupt,
        record.get(WINDOW..WINDOW + FILE),
        record.get(WINDOW - FILE..WINDOW + FILE),
    ]);
    record.assert_read(&project, FILE, FILE);
    let span = record.span(WINDOW - FILE, 2 * FILE);
    let error = project.read_verified(span).unwrap_err();
    assert_eq!(error.to_string(), "invalid project file span digest");
    record.assert_read(&project, WINDOW - FILE, 2 * FILE);
    assert_eq!(calls.load(Ordering::Relaxed), 4);

    let start = WINDOW - CHUNK_BYTES;
    let end = WINDOW + CHUNK_BYTES;
    let mut contents = record.bytes[..WINDOW].to_vec();
    contents[WINDOW - 1] ^= 1;
    let corrupt = paged_get(1, record_get(record.bytes.len(), 0, &contents));
    let (project, calls) = project_requests([
        record.suffix(),
        corrupt,
        record.window(1),
        record.get(start..end),
    ]);
    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + FILE, FILE);
    let error = project
        .read_verified(record.span(start, end - start))
        .unwrap_err();
    assert_eq!(error.to_string(), "invalid project file span digest");
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    record.assert_read(&project, start, end - start);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_002_isolation() {
    let record = Record::new(1, 3 * WINDOW);
    let other = Record::new(2, 3 * WINDOW);
    let start = WINDOW - FILE;
    let end = WINDOW + FILE;
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(0),
        other.suffix(),
        other.get(start..end),
    ]);
    record.assert_read(&project, FILE, FILE);
    other.assert_read(&project, start, end - start);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_003_growth() {
    let record = Record::new(1, 7 * WINDOW);
    let step = CHUNK_BYTES;
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(0..step),
        record.get(step..2 * step),
        record.get(2 * step..6 * step),
        record.get(6 * step..22 * step),
        record.get(22 * step..record.payload),
    ]);
    for offset in (0..record.payload).step_by(step) {
        record.assert_read(&project, offset, step);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 6);
}

#[test]
fn spec_range_003_seek() {
    let record = Record::new(1, 7 * WINDOW);
    let step = CHUNK_BYTES;
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(0..2 * step),
        record.get(2 * step..10 * step),
        record.get(12 * step..14 * step),
    ]);
    for offset in [0, 2 * step, 12 * step] {
        let spans = [record.span(offset, step), record.span(offset + step, step)];
        let chunks = project
            .read_verified_batch(&spans, ReadMode::Adaptive)
            .unwrap();
        assert_eq!(
            [&*chunks[0], &*chunks[1]].concat(),
            record.bytes[offset..offset + 2 * step]
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_003_covered() {
    let record = Record::new(1, 7 * WINDOW);
    let step = CHUNK_BYTES;
    let (project, calls) = project_requests([
        record.suffix(),
        record.window(1),
        record.get(0..2 * step),
        record.get(2 * step..4 * step),
    ]);
    record.assert_read(&project, WINDOW + FILE, FILE);
    for offset in [0, 2 * step, 4 * step, 6 * step] {
        let spans = [record.span(offset, step), record.span(offset + step, step)];
        let chunks = project
            .read_verified_batch(&spans, ReadMode::Adaptive)
            .unwrap();
        assert_eq!(
            [&*chunks[0], &*chunks[1]].concat(),
            record.bytes[offset..offset + 2 * step]
        );
    }
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn spec_range_003_shared() {
    let record = Record::new(1, 3 * WINDOW);
    let step = CHUNK_BYTES;
    let GatedProject {
        project,
        incoming,
        peak,
        ..
    } = gated_responses(
        record.suffix(),
        [
            (0, record.get(0..step)),
            (1, record.get(step..2 * step)),
            (2, record.get(2 * step..6 * step)),
        ],
    );
    let entering = Barrier::new(2);
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            for offset in [0, step, 2 * step] {
                record.assert_read(&project, offset, step);
            }
        });
        for index in [0, 1] {
            let mut releases = first_wave(&incoming, &[index]);
            finish(&incoming, index, releases.remove(&index).unwrap());
        }
        let mut releases = first_wave(&incoming, &[2]);
        let entering_scan = &entering;
        let record = &record;
        let project = &project;
        let peer = scope.spawn(move || {
            entering_scan.wait();
            record.assert_read(project, 2 * step, step);
        });
        entering.wait();
        finish(&incoming, 2, releases.remove(&2).unwrap());
        scan.join().unwrap();
        peer.join().unwrap();
    });
    assert_eq!(peak.load(Ordering::SeqCst), 1);
}

#[test]
fn spec_range_003_preserved() {
    let step = CHUNK_BYTES;
    let record = Record::new(1, 7 * WINDOW);
    let (project, calls) = project_requests([
        record.suffix(),
        record.get(8 * step..24 * step),
        record.get(0..2 * step),
        record.get(2 * step..6 * step),
    ]);
    for chunks in [8..13, 0..2, 2..6] {
        let spans: Vec<_> = chunks
            .clone()
            .map(|chunk| record.span(chunk * step, step))
            .collect();
        let bytes = project
            .read_verified_batch(&spans, ReadMode::Adaptive)
            .unwrap();
        let bytes: Vec<_> = bytes
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect();
        assert_eq!(bytes, record.bytes[chunks.start * step..chunks.end * step]);
    }
    let span = record.span(13 * step, step);
    let bytes = project
        .read_verified_batch(&[span], ReadMode::Exact)
        .unwrap();
    assert_eq!(&*bytes[0], &record.bytes[13 * step..14 * step]);
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}
