use std::sync::atomic::Ordering;

use crate::{Blob, CHUNK_BYTES, MAX_FILE_BYTES, Span, chunks_blob, local_blob};

use super::{
    BUILD_BYTES, Built, ENTRY_BYTES, Fault, FilterBuilder, Index, Key, Leaf, MAX_NEEDLE_BYTES,
    Matcher, OVERLAP, Planned, Probes, Reservation, SUMMARY_BYTES,
};

fn filler() -> Vec<u8> {
    vec![b' '; CHUNK_BYTES]
}

fn marked(at: usize, text: &[u8]) -> Vec<u8> {
    let mut bytes = filler();
    bytes[at..at + text.len()].copy_from_slice(text);
    bytes
}

struct File {
    blob: Blob,
    bytes: Vec<u8>,
}

impl File {
    fn new(parts: &[Vec<u8>]) -> Self {
        Self {
            blob: chunks_blob(parts.iter().cloned().map(local_blob).collect()).unwrap(),
            bytes: parts.concat(),
        }
    }

    fn index(&self) -> Index {
        let index = Index::default();
        let mut builder = index.builder(&self.blob).unwrap();
        for portion in self.bytes.chunks(CHUNK_BYTES - 3) {
            builder.extend(portion);
        }
        index.insert(builder.finish());
        index
    }

    fn verify(&self, index: &Index, needle: &[u8]) -> (Option<bool>, Vec<(usize, usize)>) {
        let mut reads = Vec::new();
        let result = index
            .verify(
                &self.blob,
                &Matcher::new(needle),
                &Probes::new(needle),
                |offset, length| {
                    let offset = offset as usize;
                    reads.push((offset, length));
                    Ok(self.bytes[offset..offset + length].to_vec())
                },
            )
            .unwrap();
        (result, reads)
    }
}

#[test]
fn spec_leaves_001_interior() {
    let needle = b"needle";
    let file = File::new(&[
        filler(),
        marked(2 * OVERLAP, needle),
        marked(2 * OVERLAP, needle),
        filler(),
        filler(),
    ]);
    let index = file.index();
    assert_eq!(
        file.verify(&index, needle),
        (
            Some(true),
            vec![(CHUNK_BYTES, 2 * CHUNK_BYTES + needle.len() - 1)]
        )
    );
    assert_eq!(file.verify(&index, b"z"), (Some(false), vec![]));
    assert_eq!(file.verify(&Index::default(), needle), (None, vec![]));
}

#[test]
fn spec_leaves_001_crossing() {
    let mut needle = vec![0xff; MAX_NEEDLE_BYTES];
    needle[0] = 0;
    let file = File::new(&[
        filler(),
        marked(CHUNK_BYTES - 1, &needle[..1]),
        marked(0, &needle[1..]),
    ]);
    let index = file.index();
    assert_eq!(
        file.verify(&index, &needle),
        (Some(true), vec![(CHUNK_BYTES, CHUNK_BYTES + OVERLAP)])
    );
    needle.push(0xff);
    assert_eq!(file.verify(&index, &needle), (None, vec![]));
}

#[test]
fn spec_leaves_001_replacement() {
    let left = marked(CHUNK_BYTES - 4, b"need");
    let original = File::new(&[filler(), left.clone(), b"xx".to_vec()]);
    let replaced = File::new(&[filler(), left.clone(), b"le".to_vec()]);
    let index = original.index();
    assert_eq!(original.verify(&index, b"needle"), (Some(false), vec![]));
    assert_eq!(
        replaced.verify(&index, b"needle"),
        (Some(true), vec![(CHUNK_BYTES, CHUNK_BYTES + 2)])
    );

    let at_eof = File::new(&[filler(), left]);
    let index = at_eof.index();
    assert_eq!(at_eof.verify(&index, b"needle"), (Some(false), vec![]));
    assert_eq!(
        replaced.verify(&index, b"needle"),
        (Some(true), vec![(CHUNK_BYTES, CHUNK_BYTES + 2)])
    );
}

#[test]
fn spec_leaves_001_corruption() {
    let needle = b"needle";
    let hit = marked(2 * OVERLAP, needle);
    let file = File::new(&[hit.clone(), filler(), filler(), hit]);
    let index = file.index();
    let matcher = Matcher::new(needle);
    let probes = Probes::new(needle);
    for failed in [0, 3 * CHUNK_BYTES] {
        let result = index.verify(&file.blob, &matcher, &probes, |offset, length| {
            let offset = offset as usize;
            if offset == failed {
                return Err(Fault::Io);
            }
            Ok(file.bytes[offset..offset + length].to_vec())
        });
        assert_eq!(result, Err(Fault::Io));
    }
    assert_eq!(
        index.verify(&file.blob, &matcher, &probes, |_, length| Ok(vec![
            0;
            length
                - 1
        ])),
        Err(Fault::Io)
    );
}

#[test]
fn spec_leaves_001_budget() {
    let file = File::new(&[filler(), marked(2 * OVERLAP, b"yes"), filler()]);
    let index = Index::default();
    let mut incomplete = index.builder(&file.blob).unwrap();
    incomplete.extend(&file.bytes[..CHUNK_BYTES + OVERLAP]);
    assert_eq!(incomplete.next, 1);
    index.insert(incomplete.finish());
    assert_eq!(file.verify(&index, b"yes"), (None, vec![]));

    let large = chunks_blob(
        (0..MAX_FILE_BYTES / CHUNK_BYTES)
            .map(|serial| {
                let mut digest = [0; 32];
                digest[..size_of::<usize>()].copy_from_slice(&serial.to_le_bytes());
                Blob::Stored(Span {
                    digest,
                    revision: 1,
                    offset: 0,
                    size: CHUNK_BYTES as u64,
                })
            })
            .collect(),
    )
    .unwrap();
    let first = index.builder(&large).unwrap();
    assert!(index.building.load(Ordering::Relaxed) <= BUILD_BYTES);
    assert!(index.builder(&large).is_none());
    drop(first);
    assert_eq!(index.building.load(Ordering::Relaxed), 0);

    let mut complete = index.builder(&file.blob).unwrap();
    complete.extend(&file.bytes);
    let built = complete.finish();
    assert_ne!(index.building.load(Ordering::Relaxed), 0);
    index.insert(built);
    assert_eq!(index.building.load(Ordering::Relaxed), 0);
    assert!(index.builder(&file.blob).is_none());
}

#[test]
fn builder_skips_retained_leaves_between_new_ranges() {
    let original = File::new(&vec![filler(); 8]);
    let index = original.index();
    let mut parts = vec![filler(); 8];
    parts[2] = marked(2 * OVERLAP, b"first");
    parts[6] = marked(2 * OVERLAP, b"second");
    let updated = File::new(&parts);
    let mut builder = index.builder(&updated.blob).unwrap();
    let starts: Vec<_> = builder.planned.iter().map(|leaf| leaf.start).collect();
    assert_eq!(starts, [1, 2, 5, 6].map(|index| index * CHUNK_BYTES));
    for bytes in updated.bytes.chunks(CHUNK_BYTES - 3) {
        builder.extend(bytes);
    }
    index.insert(builder.finish());

    assert!(index.builder(&updated.blob).is_none());
    let (found, ranges) = updated.verify(&index, b"second");
    assert_eq!(found, Some(true));
    assert_eq!(ranges, vec![(6 * CHUNK_BYTES, CHUNK_BYTES + 5)]);
}

#[test]
fn retained_budget_evicts_oldest_leaf() {
    fn leaf_key(serial: usize) -> Key {
        let mut digest = [0; 32];
        digest[..size_of::<usize>()].copy_from_slice(&serial.to_le_bytes());
        Key {
            leaf: Leaf {
                length: CHUNK_BYTES,
                digest,
            },
            next: None,
        }
    }

    let index = Index::default();
    let bytes_per_leaf = FilterBuilder::bytes_for(CHUNK_BYTES as u64) + ENTRY_BYTES;
    let capacity = SUMMARY_BYTES / bytes_per_leaf;
    for serial in 0..=capacity {
        let summary = FilterBuilder::new(CHUNK_BYTES as u64).finish();
        index.insert(Built {
            planned: vec![Planned {
                key: leaf_key(serial),
                start: 0,
                summary: Some(summary),
            }],
            _reservation: Reservation {
                building: index.building.clone(),
                bytes: 0,
            },
        });
    }

    let retained = index.retained.lock().unwrap();
    assert_eq!(retained.filters.len(), capacity);
    assert_eq!(retained.bytes, capacity * bytes_per_leaf);
    assert!(!retained.filters.contains_key(&leaf_key(0)));
    assert!(retained.filters.contains_key(&leaf_key(capacity)));
}
