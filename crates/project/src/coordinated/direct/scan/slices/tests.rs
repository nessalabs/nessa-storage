use std::thread;

use crate::local_blob;

use super::*;

fn content(bytes: &[u8]) -> Content {
    Content::new(&local_blob(bytes.to_vec())).unwrap()
}

fn signature(parts: &[&[u8]]) -> Signature {
    let mut builder = Builder::default();
    for part in parts {
        builder.extend(part);
    }
    builder.finish()
}

fn insert(index: &Index, bytes: &[u8]) -> Content {
    let key = content(bytes);
    index.insert(key, signature(&[bytes]));
    key
}

fn excludes(index: &Index, key: Content, needle: &[u8]) -> bool {
    index.excludes(&index.query(needle), key)
}

#[test]
fn spec_slice_001_sparse() {
    let index = Index::default();
    let hit = insert(&index, b"prefix rare-token suffix");
    let miss = insert(&index, b"prefix common token suffix");
    let other = content(b"contents never indexed");
    let query = index.query(b"rare-token");
    assert!(!index.excludes(&query, hit));
    assert!(index.excludes(&query, miss));
    assert!(!index.excludes(&query, other));
    assert!(index.builder(hit).is_none());
    assert!(index.builder(other).is_some());
    assert!(index.builder(content(b"ra")).is_none());
    index.insert(other, signature(&[b"contents never"]));
    assert!(index.builder(other).is_some());
    assert!(!excludes(&index, other, b"indexed"));
    assert!(!excludes(&index, miss, b"ra"));

    let other_index = Index::default();
    insert(&other_index, b"prefix common token suffix");
    assert!(!other_index.excludes(&query, miss));
}

#[test]
fn spec_slice_001_dense() {
    let index = Index::new(SPARSE_SLOTS + 1);
    let needle = b"bulk";
    let ids: Vec<_> = (0..=SPARSE_SLOTS as u8)
        .map(|id| insert(&index, &[needle.as_slice(), &[id]].concat()))
        .collect();
    let row = row(0x62_75_6c);
    assert!(matches!(
        index.state.lock().unwrap().rows[row],
        Row::Dense { .. }
    ));
    assert!(ids.iter().all(|&id| !excludes(&index, id, needle)));

    let replacement = insert(&index, b"no matching grams here");
    assert!(excludes(&index, replacement, needle));
    assert!(!excludes(&index, ids[0], needle));
    assert!(ids[1..].iter().all(|&id| !excludes(&index, id, needle)));

    let mut seed = 123_u32;
    let noisy: Vec<_> = (0..16 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    let dense_signature = signature(&[&noisy]);
    assert!(dense_signature.words.is_none());
    let dense_id = content(&noisy);
    index.insert(dense_id, dense_signature);
    assert!(!excludes(&index, dense_id, b"unseen"));
}

#[test]
fn spec_slice_001_binary() {
    let index = Index::default();
    let bytes = b"\x00\xff\x80\x10\x80\x99\x00";
    let key = content(bytes);
    index.insert(
        key,
        signature(&[&bytes[..1], &[], &bytes[1..4], &bytes[4..]]),
    );
    for width in GRAM_BYTES..=bytes.len() {
        for needle in bytes.windows(width) {
            assert!(!excludes(&index, key, needle));
        }
    }
    assert!(excludes(&index, key, b"\x00\xff\x80\x11"));
}

#[test]
fn spec_slice_001_eviction() {
    let index = Index::new(2);
    let first = insert(&index, b"first slot");
    let second = insert(&index, b"second slot");
    let pending = index.query(b"replace");
    assert!(index.excludes(&pending, first));
    assert!(index.excludes(&pending, second));

    let replacement =
        thread::scope(|scope| scope.spawn(|| insert(&index, b"replace")).join().unwrap());
    assert!(!index.excludes(&pending, replacement));
    assert!(!index.excludes(&pending, first));
    assert!(index.excludes(&pending, second));
    assert!(!excludes(&index, replacement, b"replace"));

    let index = Index::default();
    insert(&index, b"initial");
    let pending = index.query(b"late addition");
    for id in 0..u64::BITS {
        insert(&index, &id.to_le_bytes());
    }
    let late = insert(&index, b"late addition");
    assert!(!index.excludes(&pending, late));
}

#[test]
fn spec_slice_001_collision() {
    let mut seen = [None; ROWS];
    let (needle, different) = (0..=ROWS as u32)
        .find_map(|gram| {
            let prior = seen[row(gram)].replace(gram);
            prior.map(|prior| (prior.to_be_bytes(), gram.to_be_bytes()))
        })
        .unwrap();
    let needle = &needle[1..];
    let different = &different[1..];
    let index = Index::default();
    let collision = insert(&index, different);
    assert_ne!(needle, different);
    assert!(!excludes(&index, collision, needle));
    assert!(excludes(&index, collision, b"unrelated gram"));
}

#[test]
fn saturated_signatures_require_complete_reads_and_age_out() {
    let index = Index::default();
    let mut seed = 123_u32;
    let noisy: Vec<_> = (0..16 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    let first = content(&noisy);
    let mut partial = index.builder(first).unwrap();
    partial.extend(&noisy[..8 * 1024]);
    let partial = partial.finish();
    assert!(partial.words.is_none());
    index.insert(first, partial);
    assert!(index.builder(first).is_some());

    index.insert(first, signature(&[&noisy]));
    assert!(index.builder(first).is_none());
    let mut next = noisy;
    for id in 0..MAX_SATURATED {
        next.extend_from_slice(&id.to_le_bytes());
        let current = content(&next);
        index.insert(current, signature(&[&next]));
        assert!(index.builder(current).is_none());
        next.truncate(next.len() - size_of::<usize>());
    }
    assert!(index.builder(first).is_some());
}
