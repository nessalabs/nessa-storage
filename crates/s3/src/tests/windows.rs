use std::{io::ErrorKind, ops::Range, sync::atomic::Ordering};

use nessa_storage_project::{Snapshot, Span, Store, Tree, digest};
use nessa_storage_records::encode;

use super::{ProjectGet, local_file, paged_get, project_requests, record_get, suffix_get};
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
        record.get(crossing.clone()),
    ]);

    record.assert_read(&project, FILE, FILE);
    record.assert_read(&project, WINDOW + FILE, FILE);
    record.assert_read(&project, LARGE, LARGE);

    let demands = [
        record.span(3 * LARGE, LARGE),
        record.span(WINDOW + LARGE, LARGE),
    ];
    let files = project.read_verified_batch(&demands).unwrap();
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
