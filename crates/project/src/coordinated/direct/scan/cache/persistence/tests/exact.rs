use super::*;

fn corpus(count: usize, all_match: bool) -> (Arc<StoreView>, Vec<String>) {
    let mut data = BTreeMap::new();
    let mut tree = Tree::new();
    let mut expected = Vec::new();
    for index in 0..count {
        let mut bytes = index.to_le_bytes().to_vec();
        let path = format!("entry-{index:06}");
        if all_match || index % 2 == 0 {
            bytes.extend_from_slice(PRESENT);
            expected.push(path.clone());
        } else {
            bytes.extend_from_slice(MISSING);
        }
        let offset = (index * bytes.len()) as u64;
        tree.insert(
            path,
            Entry::File {
                blob: Blob::Stored(Span {
                    revision: 1,
                    offset,
                    size: bytes.len() as u64,
                    digest: digest(&bytes),
                }),
                executable: false,
            },
        );
        data.insert(offset, bytes.into());
    }
    let store = Arc::new(StoreView {
        head: Mutex::new(Snapshot {
            revision: 1,
            author: "seed".into(),
            tree,
        }),
        data,
        reads: AtomicUsize::default(),
    });
    (store, expected)
}

#[test]
fn spec_persist_001_sweep() {
    let count = super::super::super::DECISIONS + 512;
    let (store, expected) = corpus(count, false);
    let journal = Arc::new(MemoryJournal::default());
    let warm = start(&store, &journal);
    assert_eq!(search(&warm, PRESENT).unwrap(), expected);
    assert_eq!(store.reads.load(Ordering::Relaxed), count);
    assert_eq!(search(&warm, PRESENT).unwrap(), expected);
    assert_eq!(store.reads.load(Ordering::Relaxed), count);
    drop(warm);

    let batches = journal.index.append_attempts.load(Ordering::Relaxed);
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), expected);
    assert_eq!(store.reads.load(Ordering::Relaxed), count);
    assert_eq!(
        journal.index.append_attempts.load(Ordering::Relaxed),
        batches
    );

    let restored = SearchCache::restore(Some(&journal.index));
    let query = restored.query(PRESENT);
    let misses = store.data.values().filter(|bytes| bytes.ends_with(MISSING));
    for bytes in misses {
        let content = Content::new(&local_blob(bytes.to_vec())).unwrap();
        assert_eq!(restored.get(&query, &content), Some(false));
    }
}

#[test]
fn spec_persist_001_changed() {
    let store = StoreView::new("gone", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    {
        let mut head = store.head.lock().unwrap();
        head.tree.insert("edited".into(), stored(PRESENT, 1));
        head.tree.insert("moving".into(), stored(PRESENT, 1));
    }
    assert_eq!(
        search(&start(&store, &journal), PRESENT).unwrap(),
        ["edited", "gone", "moving"]
    );
    let before = store.reads.load(Ordering::Relaxed);
    {
        let mut head = store.head.lock().unwrap();
        let old = head.tree.remove("moving").unwrap();
        head.tree.remove("gone").unwrap();
        head.tree.insert("moved".into(), old);
        head.tree.insert("edited".into(), stored(MISSING, 2));
        head.revision = 2;
    }
    assert_eq!(
        search(&start(&store, &journal), PRESENT).unwrap(),
        ["moved"]
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
}

#[test]
fn spec_persist_002_identity() {
    let store = StoreView::new("one", b"xxABCDCBAxx");
    let journal = Arc::new(MemoryJournal::default());
    assert_eq!(search(&start(&store, &journal), b"ABCD").unwrap(), ["one"]);
    let reopened = start(&store, &journal);
    assert!(search(&reopened, b"ABCBA").unwrap().is_empty());
    assert_eq!(search(&reopened, b"ABCD").unwrap(), ["one"]);

    let index = Index::default();
    let cache = SearchCache::restore(Some(&index));
    let content = Content::new(&local_blob(PRESENT.to_vec())).unwrap();
    let query = cache.query(PRESENT);
    cache.remember(&query, content, true);
    cache.flush(Some(&index), || Ok(())).unwrap();
    let restored = SearchCache::restore(Some(&index));
    let query = restored.query(PRESENT);
    assert_eq!(restored.get(&query, &content), Some(true));
    assert_eq!(
        restored.get(
            &query,
            &Content {
                size: content.size + 1,
                ..content
            }
        ),
        None
    );
    assert_eq!(
        restored.get(
            &query,
            &Content {
                chunked: true,
                ..content
            }
        ),
        None
    );
    assert_eq!(restored.get(&restored.query(b"present\0"), &content), None);
}

#[test]
fn spec_persist_002_local() {
    let store = StoreView::new("chunked", &vec![b'a'; CHUNK_BYTES]);
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Workspace::open(store.clone(), journal.clone(), "alice".into()).unwrap();
    let Entry::File { blob: head, .. } = workspace.view().get("chunked").unwrap().unwrap() else {
        panic!("expected stored file");
    };
    let valid = chunks_blob(vec![head.clone(), local_blob(PRESENT.to_vec())]).unwrap();
    workspace
        .edit(|tree| {
            tree.insert(
                "chunked".into(),
                Entry::File {
                    blob: valid.clone(),
                    executable: false,
                },
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        search(&start_workspace(workspace), PRESENT).unwrap(),
        ["chunked"]
    );
    assert_eq!(
        search(&start(&store, &journal), PRESENT).unwrap(),
        ["chunked"]
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    for (tail, expected) in [
        (local_blob(MISSING.to_vec()), Ok(Vec::new())),
        (
            Blob::Local {
                data: Arc::from(MISSING),
                digest: digest(PRESENT),
            },
            Err(Fault::Io),
        ),
    ] {
        let blob = chunks_blob(vec![head.clone(), tail]).unwrap();
        journal
            .pending
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .local
            .insert(
                "chunked".into(),
                Entry::File {
                    blob,
                    executable: false,
                },
            );
        assert_eq!(search(&start(&store, &journal), PRESENT), expected);
    }
}

#[test]
fn spec_persist_003_corrupt() {
    let store = StoreView::new("one", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["one"]);
    let good = journal.index.batches.lock().unwrap()[0].clone();
    let exact_row = &good[good.len() - ROW_BYTES - EXACT_BYTES..];
    assert_eq!(exact_row[ROW_BYTES - 1], EXACT);
    for invalid in [2, 0] {
        let mut bad = vec![VERSION];
        bad.extend_from_slice(exact_row);
        *bad.last_mut().unwrap() = invalid;
        *journal.index.batches.lock().unwrap() = vec![good.clone(), bad];
        let before = store.reads.load(Ordering::Relaxed);
        assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["one"]);
        assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
    }
}

#[test]
fn spec_persist_003_failure() {
    let store = StoreView::new("one", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    journal.index.append_failed.store(true, Ordering::Relaxed);
    let warm = start(&store, &journal);
    for _ in 0..2 {
        assert_eq!(search(&warm, PRESENT).unwrap(), ["one"]);
        assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    }
    assert!(journal.index.batches.lock().unwrap().is_empty());
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["one"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);

    journal.index.append_failed.store(false, Ordering::Relaxed);
    assert_eq!(search(&warm, PRESENT).unwrap(), ["one"]);
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["one"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
}

#[test]
fn spec_persist_003_bounded() {
    let index = Index::default();
    let cache = SearchCache {
        exact: Mutex::new(Decisions::new(2)),
        ..SearchCache::restore(Some(&index))
    };
    let query = cache.query(PRESENT);
    let [first, second, third] =
        [b"a", b"b", b"c"].map(|bytes| Content::new(&local_blob(bytes.to_vec())).unwrap());

    cache.remember(&query, first, true);
    cache.remember(&query, second, false);
    cache.remember(&query, third, true);
    cache.flush(Some(&index), || Ok(())).unwrap();
    let restored = SearchCache::restore(Some(&index));
    let query = restored.query(PRESENT);
    assert_eq!(restored.get(&query, &first), None);
    assert_eq!(restored.get(&query, &second), Some(false));
    assert_eq!(restored.get(&query, &third), Some(true));
}

#[test]
fn spec_persist_004_pressure() {
    const ENTRIES: usize = 32;
    let (store, expected) = corpus(ENTRIES + 1, true);
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Workspace::open(store.clone(), journal.clone(), "alice".into()).unwrap();
    let view = workspace.view();
    let cache = SearchCache {
        exact: Mutex::new(Decisions::new(ENTRIES)),
        ..SearchCache::restore(Some(&journal.index))
    };
    let scan = |cache: &SearchCache| {
        let mut output = Matches::default();
        super::super::super::super::run(&view, &workspace, cache, &request(PRESENT), &mut output)
            .unwrap();
        assert_eq!(output.0, expected);
        cache.flush(Some(&journal.index), || Ok(())).unwrap();
    };

    scan(&cache);
    assert_eq!(store.reads.load(Ordering::Relaxed), ENTRIES + 1);
    assert_eq!(journal.index.append_attempts.load(Ordering::Relaxed), 1);
    for _ in 0..4 {
        let before = store.reads.load(Ordering::Relaxed);
        scan(&cache);
        let misses = store.reads.load(Ordering::Relaxed) - before;
        assert!(misses <= 2, "{misses} of {} decisions missed", ENTRIES + 1);
    }

    let restored = SearchCache::restore(Some(&journal.index));
    let before = store.reads.load(Ordering::Relaxed);
    scan(&restored);
    assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
}
