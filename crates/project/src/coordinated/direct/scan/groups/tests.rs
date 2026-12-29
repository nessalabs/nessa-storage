use super::*;

#[test]
fn prop_rollup_003() {
    let index = Index::default();
    let slices = slices::Index::default();
    let query = slices.query(b"needle");
    let view = ProjectView::new(None, Arc::default(), Arc::default());
    let bodies = [
        b"abcdefghijkl".as_slice(),
        b"abc\x00\xffef\x08xyz",
        b"ababa",
    ];
    for split in 0..=bodies[0].len() {
        let training = index.train(1024 * 1024).unwrap();
        for bytes in bodies {
            let content = Content::new(&crate::local_blob(bytes.to_vec())).unwrap();
            let mut file = training.file(content).unwrap().builder(content);
            let (left, right) = bytes.split_at(split.min(bytes.len()));
            file.extend(left);
            file.extend(right);
            file.finish();
        }
        let start = split.to_string();
        training.publish(&view, "", &start, None, &slices);
        for bytes in bodies {
            for length in 1..=bytes.len() {
                for needle in bytes.windows(length) {
                    assert!(matches!(
                        index.lookup(&view, "", &start, &Query::new(needle), || &query),
                        Lookup::Possible
                    ));
                }
            }
        }
    }
}

#[test]
fn spec_rollup_002_saturation() {
    let index = Index::default();
    let slices = slices::Index::default();
    let query = slices.query(b"needle");
    let view = ProjectView::new(None, Arc::default(), Arc::default());
    let training = index.train(1024 * 1024).unwrap();
    let mut state = 17u64;
    let bytes: Vec<_> = (0..1024 * 1024)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let content = Content::new(&crate::local_blob(bytes.clone())).unwrap();
    let mut file = training.file(content).unwrap().builder(content);
    file.extend(&bytes);
    file.finish();
    training.publish(&view, "", "", None, &slices);
    assert!(matches!(
        index.lookup(&view, "", "", &Query::new(b"needle"), || &query),
        Lookup::Missing
    ));
}

#[test]
fn spec_rollup_002_eviction() {
    let index = Index::default();
    let slices = slices::Index::default();
    let query = slices.query(b"needle");
    let view = ProjectView::new(None, Arc::default(), Arc::default());
    for number in 0..=MAX_GROUPS {
        index
            .train(1024 * 1024)
            .unwrap()
            .publish(&view, &number.to_string(), "", None, &slices);
    }
    let group_query = Query::new(b"needle");
    assert!(matches!(
        index.lookup(&view, "0", "", &group_query, || &query),
        Lookup::Missing
    ));
    assert!(matches!(
        index.lookup(&view, "1", "", &group_query, || &query),
        Lookup::Excluded(None)
    ));
    assert_eq!(index.state.lock().unwrap().scopes.len(), MAX_GROUPS);
}

#[test]
fn spec_rollup_002_slot_reuse() {
    let slices = slices::Index::new(2);
    let insert = |bytes: &[u8]| {
        let content = Content::new(&crate::local_blob(bytes.to_vec())).unwrap();
        let mut builder = slices.builder(content).unwrap();
        builder.extend(bytes);
        slices.insert(content, builder.finish());
        content
    };
    let first = insert(b"first");
    let initial = slices.membership(&[first]).unwrap();
    let before = slices.query(b"missing");
    assert!(matches!(initial.check(&before), MembershipCheck::Excluded));

    insert(b"second");
    let third = insert(b"needle");
    let latest = slices.membership(&[third]).unwrap();
    let after = slices.query(b"missing");

    assert!(matches!(initial.check(&after), MembershipCheck::Evicted));
    assert!(matches!(latest.check(&before), MembershipCheck::Possible));
    assert!(matches!(initial.check(&before), MembershipCheck::Excluded));
    assert!(matches!(latest.check(&after), MembershipCheck::Excluded));
    assert!(matches!(
        latest.check(&slices.query(b"needle")),
        MembershipCheck::Possible
    ));
}
