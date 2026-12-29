use std::sync::Arc;

use nessa_storage_project::{CHUNK_BYTES, Span};

use super::{
    CACHE_BYTES, CHUNK_BATCH_BYTES, CacheHit, Origin, ProjectCache, ReadBatch, SMALL_FILE_BYTES,
    SMALL_WINDOW_BYTES, SMALL_WINDOWS,
};

#[test]
fn payload_budget_charges_both_read_ahead_buffers_and_verified_copies() {
    let mut cache = ProjectCache::new();
    let origin = Arc::new(Origin {
        size: CACHE_BYTES as u64 + 512,
        payload_size: CACHE_BYTES as u64,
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
    let size = (CACHE_BYTES as u64 - buffered) / 2;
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
    assert_eq!(cache.span_bytes as u64 + buffered, CACHE_BYTES as u64);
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
    let mut cache = ProjectCache::new();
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
