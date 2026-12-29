use crate::local_blob;

use super::*;

#[test]
fn spec_filter_001_hot() {
    let mut queries = Queries::default();
    let matching = content(b"\x00\xff");
    let missing = content(b"\xff\x00");
    let hot = queries.query(b"\x00\xff");
    queries.insert(&hot, matching, true);
    queries.insert(&hot, missing, false);

    assert!(Arc::ptr_eq(&hot, &queries.query(b"\x00\xff")));
    for term in 0..16u8 {
        let unrelated = queries.query(&[term, b'!']);
        assert_eq!(queries.get(&unrelated, &matching), None);
        queries.insert(&unrelated, matching, false);
    }

    assert!(Arc::ptr_eq(&hot, &queries.query(b"\x00\xff")));
    assert_eq!(queries.get(&hot, &matching), Some(true));
    assert_eq!(queries.get(&hot, &missing), Some(false));
    assert_eq!(queries.get(&hot, &content(b"\xff\xff")), None);
}

#[test]
fn spec_filter_001_eviction() {
    let mut queries = Queries::default();
    let file = content(b"file");
    let stale = queries.query(b"cold");

    let first = queries.query(b"first");
    assert!(Arc::ptr_eq(&first, &queries.query(b"first")));
    queries.insert(&first, file, true);

    let second = queries.query(b"second");
    assert!(Arc::ptr_eq(&second, &queries.query(b"second")));
    queries.insert(&second, file, true);
    assert!(Arc::ptr_eq(&first, &queries.query(b"first")));

    let latest = queries.query(b"latest");
    assert!(Arc::ptr_eq(&latest, &queries.query(b"latest")));
    assert_eq!(queries.get(&first, &file), Some(true));
    assert_eq!(queries.get(&second, &file), None);

    let replacement = queries.query(b"second");
    assert!(!Arc::ptr_eq(&second, &replacement));
    queries.insert(&second, file, true);
    assert_eq!(queries.get(&replacement, &file), None);

    queries.query(b"one");
    queries.query(b"two");
    assert!(!Arc::ptr_eq(&stale, &queries.query(b"cold")));
    assert_eq!(queries.recent.len(), RECENT_QUERIES);
    assert_eq!(queries.protected.len(), PROTECTED_QUERIES);
}

fn content(bytes: &[u8]) -> Content {
    Content::new(&local_blob(bytes.to_vec())).unwrap()
}
