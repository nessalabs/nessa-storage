use nessa_storage_project::coordinated::{Request, Response, cache::ReadCache};

use super::*;

#[test]
fn spec_reuse_001_hot_scan() {
    let mut cache = MemfdPages::new(FakeFile::new(128), 128);
    for ino in 0..4 {
        let bytes = [ino as u8; 8];
        cache.insert(ino, 0, 8, &page(1, 8, &bytes));
        assert_eq!(cache.get(ino, 0, 8).unwrap().bytes, bytes);
        cache.confirm();
    }

    for sweep in 0..4 {
        for ino in 4..516 {
            let bytes = [(ino % 251) as u8; 8];
            if let Some(hit) = cache.get(ino, 0, 8) {
                assert_eq!(hit.bytes, bytes);
                cache.confirm();
            } else {
                cache.insert(ino, 0, 8, &page(1, 8, &bytes));
            }
        }
        for ino in 0..4 {
            assert_eq!(
                cache
                    .get(ino, 0, 8)
                    .unwrap_or_else(|| panic!("lost hot range {ino} in sweep {sweep}"))
                    .bytes,
                [ino as u8; 8]
            );
            cache.confirm();
        }
    }
}

#[test]
fn spec_reuse_001_forward() {
    let mut cache = MemfdPages::new(FakeFile::new(128), 128);
    cache.insert(1, 0, 16, &page(1, 16, b"ABCDEFGHIJKLMNOP"));
    for (offset, bytes) in [(4, b"EFGH"), (8, b"IJKL"), (12, b"MNOP")] {
        assert_eq!(cache.get(1, offset, 4).unwrap().bytes, *bytes);
        cache.confirm();
    }
    assert!(cache.protected.is_empty());
    assert_eq!(cache.get(1, 4, 4).unwrap().bytes, b"EFGH");
    cache.confirm();
    assert_eq!(cache.protected_bytes, 16);
}

#[test]
fn spec_reuse_002_fitting() {
    let mut cache = MemfdPages::new(FakeFile::new(64), 64);
    for (ino, len) in [(1, 1), (2, 17), (3, 9), (4, 29), (5, 8)] {
        let bytes = vec![ino as u8; len];
        cache.insert(ino, 0, len as u32, &page(1, len as u64, &bytes));
        assert_eq!(cache.get(ino, 0, len as u32).unwrap().bytes, bytes);
    }
    assert!(cache.free.ranges().next().is_none());

    for (ino, len) in [(1, 1), (2, 17), (3, 9), (4, 29), (5, 8)] {
        assert_eq!(
            cache.get(ino, 0, len as u32).unwrap().bytes,
            vec![ino as u8; len]
        );
    }
}

#[test]
fn spec_reuse_002_turnover() {
    let capacity = MAX_EVICTIONS * 8;
    let mut cache = MemfdPages::new(FakeFile::new(capacity), capacity as u64);
    for ino in 0..capacity as u64 {
        cache.insert(ino, 0, 1, &page(1, 1, &data(1, 1)));
    }
    let len = MAX_EVICTIONS * 3 + 1;
    let ino = capacity as u64;
    let large = page(2, len as u64, &data(2, len));
    for attempt in 1..=3 {
        cache.insert(ino, 0, len as u32, &large);
        assert!(cache.get(ino, 0, len as u32).is_none());
        assert_eq!(cache.entries.len(), capacity - MAX_EVICTIONS * attempt);
        assert_eq!(cache.get((capacity - 1) as u64, 0, 1).unwrap().bytes, [1]);
    }
    cache.insert(ino, 0, len as u32, &large);
    assert_eq!(cache.get(ino, 0, len as u32).unwrap().bytes, large.bytes);
    check_allocations(&cache);
}

#[test]
fn spec_reuse_002_bounds() {
    let mut cache = MemfdPages::new(FakeFile::new(127), 127);
    for turn in 0..2048 {
        let ino = turn % 19;
        let len = (turn * 5 % 27 + 1) as usize;
        let bytes = data(turn, len);
        cache.insert(ino, 0, len as u32, &page(turn, len as u64, &bytes));
        if let Some(hit) = cache.get(ino, 0, len as u32) {
            assert_eq!(hit.bytes, data(hit.generation, hit.bytes.len()));
        }
        check_allocations(&cache);
    }
}

#[test]
fn spec_reuse_003_write() {
    let mut cache = MemfdPages::new(FakeFile::new(32), 32);
    cache.insert(1, 0, 4, &page(1, 4, b"ABCD"));
    cache.insert(2, 0, 4, &page(1, 4, b"EFGH"));
    assert_eq!(cache.get(1, 0, 4).unwrap().bytes, b"ABCD");
    assert_eq!(cache.protected_bytes, 0);
    cache.confirm();
    assert_eq!(cache.protected_bytes, 4);

    cache.file.fail_writes = true;
    cache.insert(1, 0, 4, &page(2, 4, b"IJKL"));
    assert_eq!(&cache.file.bytes[..4], b"IBCD");
    assert!(cache.get(1, 0, 4).is_none());
    assert_eq!(cache.protected_bytes, 0);
    assert_eq!(cache.get(2, 0, 4).unwrap().bytes, b"EFGH");

    cache.file.fail_writes = false;
    cache.insert(1, 0, 4, &page(3, 4, b"MNOP"));
    let hit = cache.get(1, 0, 4).unwrap();
    assert_eq!(hit.generation, 3);
    assert_eq!(hit.bytes, b"MNOP");
}

#[test]
fn spec_reuse_003_read() {
    let mut cache = MemfdPages::new(FakeFile::new(32), 32);
    cache.insert(1, 0, 4, &page(1, 8, b"ABCD"));
    cache.insert(1, 4, 4, &page(1, 8, b"EFGH"));
    cache.file.fail_read_at = Some(4);

    assert!(cache.get(1, 0, 8).is_none());
    assert!(cache.protected.is_empty());
    cache.file.fail_read_at = None;
    cache.insert(2, 0, 4, &page(1, 4, b"IJKL"));
    assert!(cache.get(1, 0, 8).is_none());
    assert_eq!(cache.get(1, 0, 4).unwrap().bytes, b"ABCD");
    assert_eq!(cache.get(2, 0, 4).unwrap().bytes, b"IJKL");
}

#[test]
fn spec_reuse_003_clear() {
    let mut cache = MemfdPages::new_memfd(1);
    cache.insert(1, 0, 4, &page(1, 4, b"ABCD"));
    assert_eq!(cache.get(1, 0, 4).unwrap().bytes, b"ABCD");
    assert_eq!(cache.protected_bytes, 0);
    cache.confirm();
    assert_eq!(cache.protected_bytes, 4);

    cache.clear();
    assert!(cache.file.file.is_none());
    assert!(cache.get(1, 0, 4).is_none());
    assert!(cache.protected.is_empty());
    assert!(cache.ordinary.is_empty());
    assert_eq!(cache.free.ranges().collect::<Vec<_>>(), [(0, MIB)]);

    cache.insert(1, 0, 4, &page(1, 4, b"EFGH"));
    assert_eq!(cache.get(1, 0, 4).unwrap().bytes, b"EFGH");
}

fn check_allocations(cache: &MemfdPages<FakeFile>) {
    let mut allocations: Vec<_> = cache.free.ranges().collect();
    assert!(allocations.len() <= cache.entries.len() + 1);
    for (&key, &entry) in &cache.entries {
        assert_eq!(
            &cache.file.bytes[entry.start as usize..][..entry.len],
            data(entry.generation, entry.len)
        );
        let queue = if entry.protected {
            &cache.protected
        } else {
            &cache.ordinary
        };
        assert!(queue.contains(&(entry.ticket, key)));
        allocations.push((entry.start, entry.len as u64));
    }
    assert_eq!(
        cache.entries.len(),
        cache.ordinary.len() + cache.protected.len()
    );
    allocations.sort_unstable();
    let mut end = 0;
    for (start, len) in allocations {
        assert_eq!(start, end);
        assert_ne!(len, 0);
        end += len;
    }
    assert_eq!(end, cache.capacity);
}

fn data(generation: u64, len: usize) -> Vec<u8> {
    (0..len)
        .map(|offset| ((generation + 103 * offset as u64) % 251) as u8)
        .collect()
}

#[test]
fn spec_reuse_002_demotion_limit() {
    for len in [MAX_EVICTIONS, MAX_EVICTIONS + 1] {
        let capacity = 320;
        let mut cache = MemfdPages::new(FakeFile::new(capacity), capacity as u64);
        for ino in 0..80 {
            cache.insert(ino, 0, 1, &page(1, 1, b"A"));
            assert!(cache.get(ino, 0, 1).is_some());
            cache.confirm();
        }
        assert_eq!(cache.protected_bytes, 80);
        cache.insert(80, 0, len as u32, &page(1, len as u64, &vec![2; len]));
        assert!(cache.get(80, 0, len as u32).is_some());
        cache.confirm();

        assert_eq!(
            cache.protected_bytes,
            if len == MAX_EVICTIONS { 80 } else { 16 }
        );
        assert_eq!(
            cache.entries[&Key {
                ino: 80,
                offset: 0,
                size: len as u32
            }]
                .protected,
            len == MAX_EVICTIONS
        );
    }
}

#[test]
fn spec_reuse_003_superseded() {
    let capacity = 512 * 1024;
    let wide = 64 * 1024;
    let narrow = 4 * 1024;
    let mut cache = ReadCache::with_pages(
        None,
        Box::new(MemfdPages::new(FakeFile::new(capacity), capacity as u64)),
    );
    let read = |ino, handle, offset, size| Request::Read {
        ino,
        handle,
        offset,
        size,
        known: None,
        delegate: false,
    };
    let reply = |generation, size, value| Response::Data {
        generation,
        file_size: wide as u64,
        bytes: Some(vec![value; size as usize]),
        delegated: false,
    };
    let data = read_and_close(&mut cache, read(1, 1, 0, wide), None, reply(1, wide, 1));
    assert_eq!(data, reply(1, wide, 1));
    let data = read_and_close(
        &mut cache,
        read(1, 2, 0, wide),
        Some(1),
        Response::Data {
            generation: 1,
            file_size: wide as u64,
            bytes: None,
            delegated: false,
        },
    );
    assert_eq!(data, reply(1, wide, 1));

    let data = read_and_close(
        &mut cache,
        read(1, 3, 0, narrow),
        Some(1),
        reply(2, narrow, 2),
    );
    assert_eq!(data, reply(2, narrow, 2));

    let data = read_and_close(
        &mut cache,
        read(1, 4, u64::from(narrow), narrow),
        None,
        reply(2, narrow, 2),
    );
    assert_eq!(data, reply(2, narrow, 2));

    for ino in 2..30 {
        read_and_close(
            &mut cache,
            read(ino, ino + 4, 0, wide),
            None,
            reply(1, wide, 3),
        );
    }
    let data = read_and_close(
        &mut cache,
        read(1, 34, 2 * u64::from(narrow), narrow),
        None,
        reply(2, narrow, 2),
    );
    assert_eq!(data, reply(2, narrow, 2));
}

fn read_and_close(
    cache: &mut ReadCache,
    request: Request,
    known: Option<u64>,
    response: Response,
) -> Response {
    let Request::Read { ino, handle, .. } = request else {
        panic!("expected a read");
    };
    let data = cache
        .call(&request, |actual| {
            assert!(
                matches!(actual, Request::Read { known: generation, .. } if *generation == known)
            );
            Ok(response)
        })
        .unwrap();
    assert_eq!(
        cache.call(&Request::Close { ino, handle }, |_| Ok(Response::Done)),
        Ok(Response::Done)
    );
    data
}
