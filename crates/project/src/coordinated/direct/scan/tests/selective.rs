use super::*;

#[test]
fn spec_plan_001_sparse_candidate() {
    let fixture = Fixture::new();
    let excluded = local(b"excluded");
    let warmed = view([("warm", excluded.clone())]);
    assert!(fixture.search(&warmed, b"needle", &[]).unwrap().is_empty());

    let mut entries: Tree = (0..WINDOW)
        .map(|number| (format!("a{number:03}"), excluded.clone()))
        .collect();
    let Blob::Stored(survivor) = fixture.store.blob(1, b"needle") else {
        unreachable!();
    };
    entries.insert("z-survivor".into(), file(Blob::Stored(survivor)));

    let selected = view(entries);
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["z-survivor"]
    );
    assert_eq!(fixture.store.reads(), 1);
    assert_eq!(*fixture.store.exact.lock().unwrap(), [survivor]);
}

#[test]
fn spec_plan_001_dense_candidates() {
    let fixture = Fixture::new();
    let selected = view([
        ("a", file(fixture.store.blob(1, b"needle one"))),
        ("b", file(fixture.store.blob(12, b"needle two"))),
        ("c", file(fixture.store.blob(23, b"needle three"))),
    ]);
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["a", "b", "c"]
    );
    assert_eq!(fixture.store.reads(), 3);
    assert!(fixture.store.exact.lock().unwrap().is_empty());
}

#[test]
fn explicit_single_file_uses_an_exact_read() {
    let fixture = Fixture::new();
    let Blob::Stored(span) = fixture.store.blob(1, b"needle") else {
        unreachable!();
    };
    let selected = view([("target", file(Blob::Stored(span)))]);
    assert_eq!(
        fixture.search(&selected, b"needle", &["target"]).unwrap(),
        ["target"]
    );
    assert_eq!(*fixture.store.exact.lock().unwrap(), [span]);
}

#[test]
fn warm_crossing_reads_only_the_surviving_ranges() {
    let fixture = Fixture::new();
    let mut chunks = [
        vec![b'a'; CHUNK_BYTES],
        vec![b'b'; CHUNK_BYTES],
        vec![b'c'; CHUNK_BYTES],
        vec![b'd'; CHUNK_BYTES],
    ];
    chunks[1][CHUNK_BYTES - 3..].copy_from_slice(b"nee");
    chunks[2][..3].copy_from_slice(b"dle");
    let parts: Vec<_> = chunks
        .iter()
        .enumerate()
        .map(|(index, data)| fixture.store.blob(index as u64 * CHUNK_BYTES as u64, data))
        .collect();
    let selected = view([("target", file(chunks_blob(parts.clone()).unwrap()))]);

    assert!(fixture.search(&selected, b"warm", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 4);
    assert!(fixture.store.exact.lock().unwrap().is_empty());

    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["target"]
    );
    let [Blob::Stored(left), Blob::Stored(right)] = &parts[1..3] else {
        unreachable!();
    };
    assert_eq!(*fixture.store.exact.lock().unwrap(), [*left, *right]);
    assert_eq!(fixture.store.reads(), 6);
}

#[test]
fn spec_adapt_001_cancellation() {
    let fixture = Fixture::new();
    let Blob::Stored(span) = fixture.store.blob(1, b"needle") else {
        unreachable!();
    };
    let blob = Blob::Stored(span);
    let selected = view([("target", file(blob.clone()))]);

    struct DisconnectOnRead<'a>(&'a MemoryStore);

    impl Output for DisconnectOnRead<'_> {
        fn check(&mut self) -> Result<(), Fault> {
            if self.0.reads() == 0 {
                Ok(())
            } else {
                Err(Fault::Disconnected)
            }
        }

        fn emit(&mut self, _: Item<'_>) -> Result<(), Fault> {
            panic!("disconnected scan emitted a result");
        }
    }

    let needle = b"needle";
    let request = search(needle, &["target"]);
    assert_eq!(
        run(
            &selected,
            &fixture.workspace,
            &fixture.cache,
            &request,
            &mut DisconnectOnRead(&fixture.store)
        ),
        Err(Fault::Disconnected)
    );
    let content = Content::new(&blob).unwrap();
    assert_eq!(
        fixture.cache.get(&fixture.cache.query(needle), &content),
        None
    );
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Build
    ));
    assert!(fixture.cache.slices.builder(content).is_some());
    assert_eq!(*fixture.store.exact.lock().unwrap(), [span]);
    assert_eq!(
        fixture.search(&selected, needle, &["target"]).unwrap(),
        ["target"]
    );
    assert!(fixture.cache.slices.builder(content).is_none());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn sliced_exclusion_rejects_a_corrupt_local_alias() {
    let fixture = Fixture::new();
    let needle = b"miss";
    let stored = fixture.store.blob(1, b"hit mi is ss");
    let selected = view([("target", file(stored.clone()))]);
    assert_eq!(fixture.search(&selected, b"hit", &[]).unwrap(), ["target"]);

    let content = Content::new(&stored).unwrap();
    let query = fixture.cache.slices.query(needle);
    assert!(fixture.cache.slices.excludes(&query, content));
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Reuse
    ));
    let corrupt = Blob::Local {
        data: Arc::from(&b"bad mi is ss"[..]),
        digest: stored.digest(),
    };
    let selected = view([("target", file(corrupt))]);
    assert_eq!(fixture.search(&selected, needle, &[]), Err(Fault::Io));
    assert_eq!(fixture.store.reads(), 1);
}

#[test]
fn leaf_exclusion_rejects_corrupt_pending_bytes() {
    let fixture = Fixture::new();
    let needle = b"abcdef";
    let mut head = vec![b'x'; CHUNK_BYTES];
    head[..5].copy_from_slice(b"abcde");
    let mut tail = vec![b'y'; CHUNK_BYTES];
    tail[CHUNK_BYTES - 5..].copy_from_slice(b"bcdef");
    let tail = fixture.store.blob(CHUNK_BYTES as u64, &tail);
    let stored = fixture.store.blob(0, &head);
    let valid = chunks_blob(vec![stored.clone(), tail.clone()]).unwrap();
    let selected = view([("target", file(valid.clone()))]);
    assert!(fixture.search(&selected, b"warm", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 2);

    let content = Content::new(&valid).unwrap();
    let query = fixture.cache.slices.query(needle);
    assert!(!fixture.cache.slices.excludes(&query, content));
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Reuse
    ));

    head[0] = b'z';
    let corrupt = Blob::Local {
        data: head.into(),
        digest: stored.digest(),
    };
    let corrupt = chunks_blob(vec![corrupt, tail]).unwrap();
    let changed = view([("target", file(corrupt))]);
    assert_eq!(fixture.search(&changed, needle, &[]), Err(Fault::Io));
    assert!(fixture.search(&selected, needle, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn leading_and_trailing_candidates_use_cached_positive_density() {
    let fixture = Fixture::new();
    let cached = local(b"needle cached");
    let warmed = view([("warm", cached.clone())]);
    assert_eq!(fixture.search(&warmed, b"needle", &[]).unwrap(), ["warm"]);

    let aliases: Vec<_> = (0..SPARSE_DECISIONS)
        .map(|number| format!("b{number}"))
        .collect();
    let mut entries: Tree = aliases
        .iter()
        .cloned()
        .map(|path| (path, cached.clone()))
        .collect();
    let Blob::Stored(leading) = fixture.store.blob(1, b"needle leading") else {
        unreachable!();
    };
    let Blob::Stored(trailing) = fixture.store.blob(20, b"needle trailing") else {
        unreachable!();
    };
    entries.insert("a".into(), file(Blob::Stored(leading)));
    entries.insert("z".into(), file(Blob::Stored(trailing)));
    let selected = view(entries);

    let expected: Vec<_> = ["a".into()]
        .into_iter()
        .chain(aliases)
        .chain(["z".into()])
        .collect();
    assert_eq!(fixture.search(&selected, b"needle", &[]).unwrap(), expected);
    assert_eq!(fixture.store.reads(), 2);
    let mut exact = fixture.store.exact.lock().unwrap().clone();
    exact.sort_unstable_by_key(|span| span.offset);
    assert_eq!(exact, [leading, trailing]);
}

#[test]
fn replaced_chunk_reuses_surviving_leaf_evidence_before_a_whole_file_build() {
    let fixture = Fixture::new();
    let mut parts: Vec<_> = b"abcd"
        .iter()
        .copied()
        .enumerate()
        .map(|(index, byte)| {
            fixture
                .store
                .blob(index as u64 * CHUNK_BYTES as u64, &vec![byte; CHUNK_BYTES])
        })
        .collect();
    let original = view([("target", file(chunks_blob(parts.clone()).unwrap()))]);
    assert!(fixture.search(&original, b"warm", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 4);

    let Blob::Stored(preceding) = parts[2] else {
        unreachable!();
    };
    parts[3] = local_blob(b"new needle".to_vec());
    let edited = chunks_blob(parts).unwrap();
    let content = Content::new(&edited).unwrap();
    let needle = b"needle";
    let selected = view([("target", file(edited))]);
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Build
    ));
    assert_eq!(fixture.search(&selected, needle, &[]).unwrap(), ["target"]);
    assert_eq!(*fixture.store.exact.lock().unwrap(), [preceding]);
    assert_eq!(fixture.store.reads(), 5);
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Build
    ));
}

#[derive(Default)]
struct MemoryIndex(Mutex<Vec<Vec<u8>>>);

impl crate::SearchIndex for MemoryIndex {
    fn visit(&self, receive: &mut dyn FnMut(&[u8])) -> io::Result<()> {
        for batch in &*self.0.lock().unwrap() {
            receive(batch);
        }
        Ok(())
    }

    fn append(&self, payload: &[u8]) -> io::Result<()> {
        self.0.lock().unwrap().push(payload.to_vec());
        Ok(())
    }
}

#[test]
fn spec_postings_001_restart() {
    let mut fixture = Fixture::new();
    let journal = MemoryIndex::default();
    fixture.cache = SearchCache::restore(Some(&journal));

    let stored = fixture.store.blob(1, b"hit mi is ss");
    let content = Content::new(&stored).unwrap();
    let selected = view([("target", file(stored))]);
    assert_eq!(fixture.search(&selected, b"hit", &[]).unwrap(), ["target"]);
    fixture.cache.flush(Some(&journal), || Ok(())).unwrap();
    assert_eq!(journal.0.lock().unwrap().len(), 1);

    fixture.cache = SearchCache::restore(Some(&journal));
    let missing = b"miss";
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(missing)),
        SummaryCheck::Reuse
    ));
    assert!(
        fixture
            .cache
            .slices
            .excludes(&fixture.cache.slices.query(missing), content)
    );
    assert!(fixture.search(&selected, missing, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 1);
    assert_eq!(fixture.search(&selected, b"hit", &[]).unwrap(), ["target"]);
    assert_eq!(fixture.store.reads(), 1);
    fixture.cache.flush(Some(&journal), || Ok(())).unwrap();
    assert_eq!(journal.0.lock().unwrap().len(), 1);

    fixture.cache = SearchCache::restore(Some(&MemoryIndex::default()));
    assert!(fixture.search(&selected, missing, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_postings_001_collision() {
    let mut fixture = Fixture::new();
    let journal = MemoryIndex::default();
    fixture.cache = SearchCache::restore(Some(&journal));

    let needle = b"\0\x06\x3d";
    let stored = fixture.store.blob(1, b"\0\0\0\0\x06Z\x06\x3d");
    let collision = Content::new(&stored).unwrap();
    let other = local_blob(b"non-candidate".to_vec());
    let other_key = Content::new(&other).unwrap();
    let selected = view([("collision", file(stored)), ("other", file(other))]);
    assert_eq!(
        fixture
            .search(&selected, b"Z", &["collision", "other"])
            .unwrap(),
        ["collision"]
    );
    fixture.cache.flush(Some(&journal), || Ok(())).unwrap();

    fixture.cache = SearchCache::restore(Some(&journal));
    assert!(matches!(
        fixture
            .cache
            .check_summary(&collision, &Probes::new(needle)),
        SummaryCheck::Reuse
    ));
    let query = fixture.cache.slices.query(needle);
    assert!(fixture.cache.slices.excludes(&query, other_key));
    assert!(!fixture.cache.slices.excludes(&query, collision));
    assert!(fixture.search(&selected, needle, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_postings_001_delayed() {
    let mut fixture = Fixture::new();
    let index = MemoryIndex::default();
    fixture.cache = SearchCache::restore(Some(&index));

    let mut chunks = [
        vec![b'a'; CHUNK_BYTES],
        vec![b'b'; CHUNK_BYTES],
        vec![b'c'; CHUNK_BYTES],
        vec![b'd'; CHUNK_BYTES],
    ];
    chunks[1][CHUNK_BYTES - 3..].copy_from_slice(b"nee");
    chunks[2][..3].copy_from_slice(b"dle");
    chunks[3][..12].copy_from_slice(b"hit mi is ss");
    let parts: Vec<_> = chunks
        .iter()
        .enumerate()
        .map(|(index, bytes)| fixture.store.blob(index as u64 * CHUNK_BYTES as u64, bytes))
        .collect();
    let blob = chunks_blob(parts.clone()).unwrap();
    let content = Content::new(&blob).unwrap();
    let selected = view([("other", local(b"plain")), ("target", file(blob))]);
    assert!(fixture.search(&selected, b"warm", &[]).unwrap().is_empty());
    fixture.cache.flush(Some(&index), || Ok(())).unwrap();
    assert_eq!(fixture.store.reads(), 4);
    fixture.cache = SearchCache::restore(Some(&index));

    let needle = b"miss";
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Reuse
    ));
    assert!(
        !fixture
            .cache
            .slices
            .excludes(&fixture.cache.slices.query(needle), content)
    );
    assert_eq!(
        fixture.search(&selected, b"needl", &[]).unwrap(),
        ["target"]
    );
    assert_eq!(fixture.store.reads(), 8);
    assert!(fixture.store.exact.lock().unwrap().is_empty());

    assert!(
        fixture
            .cache
            .slices
            .excludes(&fixture.cache.slices.query(needle), content)
    );
    assert!(fixture.search(&selected, needle, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 8);
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["target"]
    );
    let [Blob::Stored(left), Blob::Stored(right)] = &parts[1..3] else {
        unreachable!();
    };
    assert_eq!(*fixture.store.exact.lock().unwrap(), [*left, *right]);
    assert_eq!(fixture.store.reads(), 10);

    fixture.cache.flush(Some(&index), || Ok(())).unwrap();
    assert_eq!(index.0.lock().unwrap().len(), 2);
    fixture.cache = SearchCache::restore(Some(&index));
    assert!(matches!(
        fixture.cache.check_summary(&content, &Probes::new(needle)),
        SummaryCheck::Reuse
    ));
    assert!(
        fixture
            .cache
            .slices
            .excludes(&fixture.cache.slices.query(needle), content)
    );
    assert!(fixture.search(&selected, needle, &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 10);
}

fn adaptive_target() -> (Fixture, ProjectView, Blob) {
    let fixture = Fixture::new();
    let mut chunks = [
        vec![b'a'; CHUNK_BYTES],
        vec![b'b'; CHUNK_BYTES],
        vec![b'c'; CHUNK_BYTES],
        vec![b'd'; CHUNK_BYTES],
    ];
    chunks[1][CHUNK_BYTES - 3..].copy_from_slice(b"nee");
    chunks[2][..3].copy_from_slice(b"dle");
    chunks[3][..12].copy_from_slice(b"hit mi is ss");
    for chunk in &mut chunks {
        chunk[32..44].copy_from_slice(b"shared-token");
    }
    let parts = chunks
        .iter()
        .enumerate()
        .map(|(index, bytes)| fixture.store.blob(index as u64 * CHUNK_BYTES as u64, bytes))
        .collect();
    let blob = chunks_blob(parts).unwrap();
    let selected = view([("other", local(b"plain")), ("target", file(blob.clone()))]);
    (fixture, selected, blob)
}

#[test]
fn spec_adapt_001_cold() {
    let (fixture, selected, blob) = adaptive_target();
    assert!(fixture.search(&selected, b"warm", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 4);

    let content = Content::new(&blob).unwrap();
    let probes = Probes::new(b"needle");
    assert!(matches!(
        fixture.cache.check_summary(&content, &probes),
        SummaryCheck::Reuse
    ));
    assert!(fixture.cache.slices.builder(content).is_some());
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["target"]
    );
    assert_eq!(fixture.store.exact.lock().unwrap().len(), 2);
    assert_eq!(fixture.store.reads(), 6);
    assert!(fixture.cache.slices.builder(content).is_some());
}

#[test]
fn spec_adapt_001_reuse() {
    let (fixture, selected, blob) = adaptive_target();
    assert!(fixture.search(&selected, b"warm", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 4);
    assert_eq!(
        fixture.search(&selected, b"shared-token", &[]).unwrap(),
        ["target"]
    );
    assert_eq!(fixture.store.reads(), 8);

    let content = Content::new(&blob).unwrap();
    assert!(fixture.cache.slices.builder(content).is_none());
    assert!(fixture.search(&selected, b"miss", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 8);
    assert_eq!(
        fixture.search(&selected, b"needle", &[]).unwrap(),
        ["target"]
    );
    assert_eq!(fixture.store.exact.lock().unwrap().len(), 2);
    assert_eq!(fixture.store.reads(), 10);
}

#[test]
fn spec_adapt_001_fallback() {
    let fixture = Fixture::new();
    let mut seed = 123_u32;
    let mut bytes: Vec<_> = (0..16 * 1024)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    bytes.extend_from_slice(b"first-hit tail-hit");
    let blob = fixture.store.blob(1, &bytes);
    let content = Content::new(&blob).unwrap();
    let selected = view([("target", file(blob))]);

    assert_eq!(
        fixture
            .search(&selected, b"first-hit", &["target"])
            .unwrap(),
        ["target"]
    );
    assert!(fixture.cache.slices.builder(content).is_none());
    assert_eq!(
        fixture.search(&selected, b"tail-hit", &["target"]).unwrap(),
        ["target"]
    );
    assert_eq!(fixture.store.reads(), 2);
}
