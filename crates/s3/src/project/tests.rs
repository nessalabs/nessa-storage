use std::sync::Arc;

use nessa_storage_project::{CHUNK_BYTES, Entry, Snapshot, Span};
use nessa_storage_records::encode_revision;

use super::{
    BYTES_PER_MIB, CHUNK_BATCH_BYTES, CacheHit, Origin, ProjectCache, ProjectCacheBudget,
    ReadBatch, SMALL_FILE_BYTES, SMALL_WINDOW_BYTES, SMALL_WINDOWS, cached_page_bytes,
};

const DEFAULT_PAYLOAD_BYTES: usize = 32 * BYTES_PER_MIB;

#[test]
fn prop_budget_003() {
    for mib in 0..=1024 {
        let budget: ProjectCacheBudget = mib.to_string().parse().unwrap();
        let (pages, payload) = budget.partition_bytes();
        let total = mib * BYTES_PER_MIB;
        assert_eq!(pages, total / 3);
        assert_eq!(pages + payload, total);
    }
    assert_eq!(
        ProjectCacheBudget::default().partition_bytes(),
        (16 * BYTES_PER_MIB, DEFAULT_PAYLOAD_BYTES)
    );
}

#[test]
fn spec_budget_004_pages() {
    let mut cache = ProjectCache::new("1".parse().unwrap());
    let tree = (0..3000)
        .map(|index| (format!("{index:04}{}", "a".repeat(200)), Entry::Directory))
        .collect();
    let snapshot = Snapshot {
        revision: 1,
        author: "alice".into(),
        tree,
    };
    let (record, _, root) = encode_revision(&snapshot, None).unwrap();
    let root = root.unwrap();
    let origin = Arc::new(Origin {
        size: record.len() as u64,
        payload_size: root.payload_size(),
        etag: Arc::from(r#""fixture""#),
    });

    for descriptor in root.pages() {
        let start = descriptor.offset() as usize;
        let end = start + descriptor.size() as usize;
        let page = root.decode_page(descriptor, &record[start..end]).unwrap();
        cache.insert_page(page, &origin);
        let retained: usize = cache
            .pages
            .iter()
            .map(|(descriptor, page)| cached_page_bytes(page, descriptor, &origin))
            .sum();
        assert_eq!(cache.page_bytes, retained);
        assert!(retained <= BYTES_PER_MIB / 3);
    }
    assert!(!cache.pages.contains(&root.pages()[0]));
    assert!(cache.pages.contains(root.pages().last().unwrap()));
}

#[test]
fn spec_budget_004_payload() {
    let mut cache = ProjectCache::new("1".parse().unwrap());
    let total = BYTES_PER_MIB - BYTES_PER_MIB / 3;
    let origin = Arc::new(Origin {
        size: 4 * CHUNK_BATCH_BYTES,
        payload_size: 4 * CHUNK_BATCH_BYTES,
        etag: Arc::from(r#""fixture""#),
    });
    let batch = |offset, size| ReadBatch {
        revision: 1,
        offset,
        max_span_size: CHUNK_BYTES as u64,
        bytes: vec![7; size].into(),
    };
    let window = SMALL_WINDOW_BYTES as usize;
    cache
        .set_small_window(batch(0, window), origin.clone())
        .unwrap();
    cache
        .set_chunk_batch(batch(2 * SMALL_WINDOW_BYTES, window), origin.clone())
        .unwrap();
    cache
        .set_small_window(batch(SMALL_WINDOW_BYTES, window), origin.clone())
        .unwrap();
    assert_eq!(cache.small_windows.len(), 1);
    assert!(!cache.small_windows.contains(&(1, 0)));
    assert!(cache.small_windows.contains(&(1, SMALL_WINDOW_BYTES)));

    let span = Span {
        revision: 1,
        offset: CHUNK_BATCH_BYTES,
        size: (total - 2 * window) as u64,
        digest: [1; 32],
    };
    cache.insert(span, vec![1; span.size as usize].into());
    assert!(cache.spans.contains(&span));
    assert_eq!(
        cache.span_bytes
            + cache.window_bytes
            + ProjectCache::batch_bytes(cache.chunk_batch.as_ref()),
        total
    );

    cache
        .set_chunk_batch(batch(2 * SMALL_WINDOW_BYTES, window + 1), origin.clone())
        .unwrap();
    assert!(!cache.spans.contains(&span));
    assert_eq!(cache.window_bytes, window);
    assert_eq!(
        ProjectCache::batch_bytes(cache.chunk_batch.as_ref()),
        window + 1
    );

    cache.set_small_window(batch(0, total), origin).unwrap();
    assert_eq!(cache.window_bytes, window);
    cache.insert(span, vec![1; span.size as usize].into());
    assert!(!cache.spans.contains(&span));
    assert!(
        cache.span_bytes
            + cache.window_bytes
            + ProjectCache::batch_bytes(cache.chunk_batch.as_ref())
            < total
    );
}

#[test]
fn payload_budget_charges_both_read_ahead_buffers_and_verified_copies() {
    let mut cache = ProjectCache::new(ProjectCacheBudget::default());
    let origin = Arc::new(Origin {
        size: DEFAULT_PAYLOAD_BYTES as u64 + 512,
        payload_size: DEFAULT_PAYLOAD_BYTES as u64,
        etag: Arc::from(r#""fixture""#),
    });
    for index in 0..SMALL_WINDOWS {
        cache
            .set_small_window(
                ReadBatch {
                    revision: 1,
                    offset: index as u64 * SMALL_WINDOW_BYTES,
                    max_span_size: SMALL_FILE_BYTES,
                    bytes: vec![7; SMALL_WINDOW_BYTES as usize].into(),
                },
                origin.clone(),
            )
            .unwrap();
    }
    let small_bytes = SMALL_WINDOWS as u64 * SMALL_WINDOW_BYTES;
    cache
        .set_chunk_batch(
            ReadBatch {
                revision: 1,
                offset: small_bytes,
                max_span_size: CHUNK_BYTES as u64,
                bytes: vec![11; CHUNK_BATCH_BYTES as usize].into(),
            },
            origin,
        )
        .unwrap();

    let buffered = small_bytes + CHUNK_BATCH_BYTES;
    let size = (DEFAULT_PAYLOAD_BYTES as u64 - buffered) / 2;
    let first = Span {
        revision: 1,
        offset: buffered,
        size,
        digest: [1; 32],
    };
    let second = Span {
        offset: first.offset + size,
        digest: [2; 32],
        ..first
    };
    cache.insert(first, vec![1; size as usize].into());
    cache.insert(second, vec![2; size as usize].into());
    assert_eq!(
        cache.span_bytes as u64 + buffered,
        DEFAULT_PAYLOAD_BYTES as u64
    );
    assert!(cache.spans.contains(&first));

    let small = Span {
        revision: 1,
        offset: 0,
        size: 4096,
        digest: [7; 32],
    };
    let Some(CacheHit::Batch { bytes, range }) = cache.get(small) else {
        panic!("expected the small-file window");
    };
    cache.insert(small, Arc::from(&bytes[range]));
    assert!(cache.get(first).is_none());
    assert!(matches!(cache.get(second), Some(CacheHit::Verified(_))));
    assert!(matches!(cache.get(small), Some(CacheHit::Verified(_))));
    assert_eq!(cache.small_windows.len(), SMALL_WINDOWS);
    assert!(cache.chunk_batch.is_some());
}

#[test]
fn invalidating_old_payload_buffers_preserves_replacements_and_charges() {
    let mut cache = ProjectCache::new(ProjectCacheBudget::default());
    let origin = Arc::new(Origin {
        size: 2 * SMALL_WINDOW_BYTES,
        payload_size: 2 * SMALL_WINDOW_BYTES,
        etag: Arc::from(r#""fixture""#),
    });
    let stale: Arc<[u8]> = vec![0; 16].into();
    let current: Arc<[u8]> = vec![1; 16].into();
    for bytes in [&stale, &current] {
        cache
            .set_small_window(
                ReadBatch {
                    revision: 1,
                    offset: 0,
                    max_span_size: SMALL_FILE_BYTES,
                    bytes: bytes.clone(),
                },
                origin.clone(),
            )
            .unwrap();
        cache
            .set_chunk_batch(
                ReadBatch {
                    revision: 1,
                    offset: SMALL_WINDOW_BYTES,
                    max_span_size: CHUNK_BYTES as u64,
                    bytes: bytes.clone(),
                },
                origin.clone(),
            )
            .unwrap();
    }

    cache.invalidate_batches(std::iter::once(&stale));
    assert_eq!(cache.small_windows.len(), 1);
    assert_eq!(cache.window_bytes, current.len());
    assert!(cache.chunk_batch.is_some());

    cache.invalidate_batches(std::iter::once(&current));
    assert!(cache.small_windows.is_empty());
    assert_eq!(cache.window_bytes, 0);
    assert!(cache.chunk_batch.is_none());
}
