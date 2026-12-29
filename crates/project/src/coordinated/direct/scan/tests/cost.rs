use super::*;

#[test]
fn warm_search_estimates_only_potential_remote_reads() {
    let fixture = Fixture::new();
    *fixture.store.estimates.lock().unwrap() = Some(Vec::new());
    let excluded = local(b"excluded");
    let warmed = view([("warm", excluded.clone())]);
    assert!(fixture.search(&warmed, b"needle", &[]).unwrap().is_empty());

    let Blob::Stored(first) = fixture.store.blob(1, b"needle first") else {
        unreachable!();
    };
    let Blob::Stored(second) = fixture.store.blob(31, b"needle second") else {
        unreachable!();
    };
    let selected = view([
        ("a", file(Blob::Stored(first))),
        ("b", excluded),
        ("c", file(Blob::Stored(second))),
    ]);
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["a", "c"]
    );
    assert_eq!(
        fixture.store.estimates.lock().unwrap().as_deref().unwrap(),
        [(first, vec![second], true), (second, vec![], true)]
    );
    assert_eq!(fixture.store.reads(), 2);
    assert_eq!(*fixture.store.exact.lock().unwrap(), [second]);
}

#[test]
fn lookahead_reports_truncation_and_cold_search_avoids_estimates() {
    let fixture = Fixture::new();
    *fixture.store.estimates.lock().unwrap() = Some(Vec::new());
    let excluded = local(b"excluded");
    let warmed = view([("warm", excluded.clone())]);
    assert!(fixture.search(&warmed, b"needle", &[]).unwrap().is_empty());

    let stored: Vec<_> = (0..=SEARCH_LOOKAHEAD + 3)
        .filter(|&index| index != 1)
        .map(|index| (format!("{index:02}"), format!("needle {index}")))
        .collect();
    let entries = |store: &MemoryStore| {
        view(
            stored
                .iter()
                .enumerate()
                .map(|(index, (path, payload))| {
                    (
                        path.clone(),
                        file(store.blob(index as u64 * 40, payload.as_bytes())),
                    )
                })
                .chain([("01".to_owned(), excluded.clone())]),
        )
    };
    let warm = fixture
        .search(&entries(&fixture.store), b"needle", &[])
        .unwrap();
    let estimates = fixture.store.estimates.lock().unwrap();
    let estimates = estimates.as_deref().unwrap();
    assert_eq!(estimates[0].1.len(), SEARCH_LOOKAHEAD - 1);
    assert!(!estimates[0].2);
    assert!(fixture.store.exact.lock().unwrap().is_empty());

    let cold = Fixture::new();
    *cold.store.estimates.lock().unwrap() = Some(Vec::new());
    assert_eq!(
        cold.search(&entries(&cold.store), b"needle", &[]).unwrap(),
        warm
    );
    assert!(
        cold.store
            .estimates
            .lock()
            .unwrap()
            .as_deref()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn a_cheaper_shared_window_can_override_the_sparse_heuristic() {
    let fixture = Fixture::new();
    let excluded = local(b"excluded");
    let warmed = view([("warm", excluded.clone())]);
    assert!(fixture.search(&warmed, b"needle", &[]).unwrap().is_empty());

    let Blob::Stored(first) = fixture.store.blob(1, b"needle first") else {
        unreachable!();
    };
    let Blob::Stored(second) = fixture.store.blob(31, b"needle second") else {
        unreachable!();
    };
    let Blob::Stored(third) = fixture.store.blob(61, b"needle third") else {
        unreachable!();
    };
    let entries = || {
        view(
            (0..SPARSE_DECISIONS)
                .map(|index| (format!("a{index:02}"), excluded.clone()))
                .chain([
                    ("b".into(), file(Blob::Stored(first))),
                    ("c".into(), file(Blob::Stored(second))),
                    ("d".into(), file(Blob::Stored(third))),
                ]),
        )
    };
    assert_eq!(
        fixture.search(&entries(), b"needle", &[]).unwrap(),
        ["b", "c", "d"]
    );
    assert_eq!(*fixture.store.exact.lock().unwrap(), [first]);

    let fixture = Fixture::new();
    *fixture.store.estimates.lock().unwrap() = Some(Vec::new());
    assert!(fixture.search(&warmed, b"needle", &[]).unwrap().is_empty());
    fixture.store.blob(1, b"needle first");
    fixture.store.blob(31, b"needle second");
    fixture.store.blob(61, b"needle third");
    assert_eq!(
        fixture.search(&entries(), b"needle", &[]).unwrap(),
        ["b", "c", "d"]
    );
    assert_eq!(
        fixture.store.estimates.lock().unwrap().as_deref().unwrap(),
        [(first, vec![second, third], true)]
    );
    assert!(fixture.store.exact.lock().unwrap().is_empty());
}
