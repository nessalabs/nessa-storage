use super::*;
use nessa_storage_project::local_blob;

fn file(data: &[u8], executable: bool) -> Entry {
    Entry::File {
        blob: local_blob(data.to_vec()),
        executable,
    }
}

fn stored(entry: &Entry) -> Span {
    let Entry::File {
        blob: Blob::Stored(span),
        ..
    } = entry
    else {
        panic!("expected stored file");
    };
    *span
}

fn candidate(revision: u64, tree: Tree) -> Snapshot {
    Snapshot {
        revision,
        author: "alice".to_owned(),
        tree,
    }
}

fn payload(record: &[u8]) -> &[u8] {
    &record[..record.len() - index_size(record).unwrap()]
}

#[test]
fn spec_project_004_round_trip() {
    let source = candidate(
        1,
        Tree::from([
            ("dir".to_owned(), Entry::Directory),
            ("dir/a".to_owned(), file(b"content", true)),
            ("dir/copy".to_owned(), file(b"content", false)),
            ("empty".to_owned(), file(b"", false)),
        ]),
    );
    let (record, normalized) = encode(&source).unwrap();
    assert_eq!(record, encode(&source).unwrap().0);
    assert_eq!(payload(&record), b"content");
    let index = &record[record.len() - index_size(&record).unwrap()..];
    assert_eq!(
        index_size(&record[record.len() - TRAILER_BYTES..]).unwrap(),
        index.len()
    );
    let decoded = decode(index, record.len() as u64, 1).unwrap();
    assert_eq!(decoded, normalized);
    assert_eq!(decoded, source);
    assert_eq!(
        stored(&decoded.tree["dir/a"]),
        stored(&decoded.tree["dir/copy"])
    );
    let empty = stored(&decoded.tree["empty"]);
    assert_eq!(empty.size, 0);
    assert_eq!(empty.digest, digest(b""));
}

#[test]
fn spec_project_004_malformed_record() {
    let source = candidate(1, Tree::from([("a".to_owned(), file(b"content", false))]));
    let (record, _) = encode(&source).unwrap();
    let length = record.len() as u64;
    for size in 0..index_size(&record).unwrap() {
        assert_eq!(
            decode(&record[record.len() - size..], length, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
    assert!(decode(&record, length, 2).is_err());
    assert!(decode(&record, length - 1, 1).is_err());
    assert!(decode(&record, MAX_RECORD_BYTES as u64 + 1, 1).is_err());
    assert!(index_size(&u64::MAX.to_le_bytes()).is_err());

    for (path, span_revision, offset, size) in [
        ("../outside", 1, 0, 7),
        ("missing/a", 1, 0, 7),
        ("a", 0, 0, 7),
        ("a", 2, 0, 7),
        ("a", 1, 1, 7),
        ("a", 1, u64::MAX, 7),
    ] {
        let index = WireSnapshot {
            revision: 1,
            author: "alice".to_owned(),
            entries: vec![(
                path.to_owned(),
                WireEntry::File {
                    span: WireSpan {
                        revision: span_revision,
                        offset,
                        size,
                        digest: digest(b"content"),
                    },
                    executable: false,
                },
            )],
        };
        let mut malformed = b"content".to_vec();
        append_index(&mut malformed, &index, MAX_INDEX_BYTES).unwrap();
        assert_eq!(
            decode(&malformed, malformed.len() as u64, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
    for count in [2, MAX_ENTRIES + 1] {
        let index = WireSnapshot {
            revision: 1,
            author: "alice".to_owned(),
            entries: (0..count)
                .map(|_| ("duplicate".to_owned(), WireEntry::Directory))
                .collect(),
        };
        let mut malformed = Vec::new();
        append_index(&mut malformed, &index, MAX_INDEX_BYTES).unwrap();
        assert_eq!(
            decode(&malformed, malformed.len() as u64, 1)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[test]
fn spec_project_004_unchanged_file() {
    let first = candidate(
        1,
        Tree::from([
            ("a".to_owned(), file(b"version one", false)),
            ("unchanged".to_owned(), file(b"old bytes", true)),
        ]),
    );
    let (record_one, first) = encode(&first).unwrap();
    let old_span = stored(&first.tree["unchanged"]);
    let mut next = candidate(2, first.tree.clone());
    next.tree.insert("a".to_owned(), file(b"v2", false));
    let (record_two, _) = encode(&next).unwrap();
    let second = decode(&record_two, record_two.len() as u64, 2).unwrap();
    assert_eq!(payload(&record_two), b"v2");
    let carried = stored(&second.tree["unchanged"]);
    assert_eq!(carried, old_span);
    let range = carried.offset as usize..(carried.offset + carried.size) as usize;
    assert_eq!(&record_one[range], b"old bytes");
}

fn pending() -> Pending {
    let (_, base) = encode(&candidate(
        1,
        Tree::from([("old".to_owned(), file(b"old", false))]),
    ))
    .unwrap();
    let mut local = base.tree.clone();
    local.insert("new".to_owned(), file(b"pending", false));
    let attempt = Some(candidate(2, local.clone()));
    Pending {
        sparse_base: None,
        base,
        local,
        attempt,
    }
}

#[test]
fn pending_round_trip() {
    let pending = pending();
    let bytes = encode_pending("s3://bucket/prefix", &pending).unwrap();
    assert_eq!(payload(&bytes), b"pending");
    let decoded = decode_pending("s3://bucket/prefix", &bytes).unwrap();
    assert_eq!(decoded, pending);
    assert!(
        matches!(&decoded.local["new"], Entry::File { blob: Blob::Local { data, .. }, .. }
        if data.as_ref() == b"pending")
    );
    assert_eq!(
        stored(&decoded.local["old"]),
        stored(&pending.base.tree["old"])
    );
}

#[test]
fn pending_rejects_wrong_identity() {
    let bytes = encode_pending("s3://bucket/prefix", &pending()).unwrap();
    assert_eq!(
        decode_pending("s3://bucket/other", &bytes)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn pending_rejects_corrupt_or_truncated_payload() {
    let mut bytes = encode_pending("s3://bucket/prefix", &pending()).unwrap();
    assert_eq!(
        decode_pending("s3://bucket/prefix", &bytes[1..])
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    bytes[0] ^= 1;
    assert_eq!(
        decode_pending("s3://bucket/prefix", &bytes)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn large_escaped_paths_round_trip_in_revision_and_pending_attempt() {
    const OLD_INDEX_LIMIT: usize = 8 * 1024 * 1024;
    let component = "\u{1}".repeat(255);
    let mut tree = Tree::new();
    let mut directory = component.clone();
    tree.insert(directory.clone(), Entry::Directory);
    for _ in 0..2 {
        directory.push('/');
        directory.push_str(&component);
        tree.insert(directory.clone(), Entry::Directory);
    }
    let name = "\u{1}".repeat(250);
    for number in 0..1500 {
        tree.insert(
            format!("{directory}/{name}{number:05}"),
            file(b"local", false),
        );
    }
    let (record, base) = encode(&candidate(1, tree.clone())).unwrap();
    let index = index_size(&record).unwrap();
    assert!(index > OLD_INDEX_LIMIT);
    let tail = &record[record.len() - index..];
    assert_eq!(decode(tail, record.len() as u64, 1).unwrap(), base);
    let pending = Pending {
        sparse_base: None,
        base,
        attempt: Some(candidate(2, tree.clone())),
        local: tree,
    };
    let identity = "\u{1}".repeat(MAX_IDENTITY_BYTES);
    let bytes = encode_pending(&identity, &pending).unwrap();
    assert!(bytes.len() > 3 * OLD_INDEX_LIMIT);
    assert_eq!(decode_pending(&identity, &bytes).unwrap(), pending);
}

#[test]
fn index_lengths_and_journal_identity_are_bounded() {
    let oversized = (MAX_INDEX_BYTES as u64 + 1).to_le_bytes();
    assert_eq!(
        index_size(&oversized).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let oversized = (MAX_JOURNAL_INDEX as u64 + 1).to_le_bytes();
    assert_eq!(
        decode_pending("project", &oversized).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let long_identity = "x".repeat(MAX_IDENTITY_BYTES + 1);
    assert_eq!(
        encode_pending(&long_identity, &pending())
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

fn blob(entry: &Entry) -> &Blob {
    let Entry::File { blob, .. } = entry else {
        panic!("expected file");
    };
    blob
}

#[test]
fn spec_chunk_003_reuse() {
    let first_part = vec![b'a'; CHUNK_BYTES];
    let middle = vec![b'b'; CHUNK_BYTES];
    let original = chunks_blob(vec![
        local_blob(first_part.clone()),
        local_blob(middle),
        local_blob(b"tail".to_vec()),
    ])
    .unwrap();
    let first = candidate(
        1,
        Tree::from([(
            "a".to_owned(),
            Entry::File {
                blob: original,
                executable: true,
            },
        )]),
    );
    let (first_record, first) = encode(&first).unwrap();
    let previous = blob(&first.tree["a"]).parts();
    let edited_bytes = vec![b'c'; CHUNK_BYTES];
    let edited = chunks_blob(vec![
        previous[0].clone(),
        local_blob(edited_bytes.clone()),
        previous[2].clone(),
    ])
    .unwrap();
    let second = candidate(
        2,
        Tree::from([(
            "a".to_owned(),
            Entry::File {
                blob: edited,
                executable: true,
            },
        )]),
    );
    let (second_record, normalized) = encode(&second).unwrap();
    assert_eq!(payload(&second_record), edited_bytes);
    let tail = &second_record[payload(&second_record).len()..];
    let decoded = decode(tail, second_record.len() as u64, 2).unwrap();
    assert_eq!(decoded, second);
    assert_eq!(decoded, normalized);
    let parts = blob(&decoded.tree["a"]).parts();
    let mut reconstructed = Vec::new();
    for (index, part) in parts.iter().enumerate() {
        let Blob::Stored(span) = part else {
            panic!("expected a stored chunk");
        };
        let record = if index == 1 {
            assert_eq!(span.revision, 2);
            &second_record
        } else {
            assert!(matches!(previous[index], Blob::Stored(previous) if previous == *span));
            &first_record
        };
        let range = span.offset as usize..(span.offset + span.size) as usize;
        reconstructed.extend_from_slice(&payload(record)[range]);
    }
    assert_eq!(
        reconstructed,
        [first_part.as_slice(), edited_bytes.as_slice(), b"tail"].concat()
    );

    let pending = Pending {
        sparse_base: None,
        base: first,
        local: second.tree.clone(),
        attempt: Some(second),
    };
    let bytes = encode_pending("project", &pending).unwrap();
    assert_eq!(payload(&bytes), edited_bytes);
    let decoded = decode_pending("project", &bytes).unwrap();
    assert_eq!(decoded, pending);
    let pending_parts = blob(&pending.local["a"]).parts();
    for tree in [&decoded.local, &decoded.attempt.unwrap().tree] {
        let parts = blob(&tree["a"]).parts();
        assert!(matches!(&parts[1], Blob::Local { data, .. } if data.as_ref() == edited_bytes));
        for index in [0, 2] {
            assert!(matches!((&parts[index], &pending_parts[index]),
                    (Blob::Stored(actual), Blob::Stored(expected)) if actual == expected));
        }
    }
}

#[test]
fn spec_chunk_003_old_record() {
    let mut record = vec![b'a'; CHUNK_BYTES + 1];
    let digest = digest(&record);
    let hash: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let index = serde_json::json!({
        "revision": 1,
        "author": "alice",
        "entries": [["a", { "file": {
            "span": { "revision": 1, "offset": 0, "size": record.len(), "digest": hash },
            "executable": true
        }}]]
    });
    append_index(&mut record, &index, MAX_INDEX_BYTES).unwrap();
    let decoded = decode(&record, record.len() as u64, 1).unwrap();
    assert_eq!(
        decoded.tree["a"],
        Entry::File {
            blob: Blob::Stored(Span {
                revision: 1,
                offset: 0,
                size: (CHUNK_BYTES + 1) as u64,
                digest,
            }),
            executable: true,
        }
    );

    let index = serde_json::json!({
        "identity": "project",
        "base": { "revision": 0, "author": "", "entries": [] },
        "local": [["a", { "file": {
            "span": { "revision": 0, "offset": 0, "size": CHUNK_BYTES + 1, "digest": hash },
            "executable": false
        }}]],
        "attempt": null
    });
    let mut journal = payload(&record).to_vec();
    append_index(&mut journal, &index, MAX_JOURNAL_INDEX).unwrap();
    let pending = decode_pending("project", &journal).unwrap();
    assert!(matches!(
        &pending.local["a"],
        Entry::File { blob: Blob::Local { data, .. }, executable: false }
            if data.as_ref() == payload(&record)
    ));
}

#[test]
fn spec_chunk_003_invalid_descriptor() {
    let full = CHUNK_BYTES as u64;
    let first = Span {
        revision: 2,
        offset: 0,
        size: full,
        digest: [1; 32],
    };
    let last = Span {
        revision: 2,
        offset: full,
        size: 1,
        digest: [2; 32],
    };
    for spans in [
        vec![first],
        vec![
            Span {
                size: full - 1,
                ..first
            },
            last,
        ],
        vec![first, Span { size: 0, ..last }],
        vec![
            first,
            Span {
                size: full + 1,
                ..last
            },
        ],
        vec![
            first,
            Span {
                revision: 0,
                ..last
            },
        ],
        vec![
            first,
            Span {
                revision: 3,
                ..last
            },
        ],
        vec![
            first,
            Span {
                offset: full + 1,
                ..last
            },
        ],
        vec![
            first,
            Span {
                offset: u64::MAX,
                ..last
            },
        ],
        vec![
            first,
            Span {
                revision: 1,
                offset: u64::MAX,
                ..last
            },
        ],
        vec![first; MAX_FILE_CHUNKS + 1],
    ] {
        let index = WireSnapshot {
            revision: 2,
            author: "alice".to_owned(),
            entries: vec![(
                "a".to_owned(),
                WireEntry::Chunks {
                    spans: spans.into_iter().map(WireChunkSpan::from).collect(),
                    executable: false,
                },
            )],
        };
        let mut record = vec![0; CHUNK_BYTES + 1];
        append_index(&mut record, &index, MAX_INDEX_BYTES).unwrap();
        assert_eq!(
            decode(&record, record.len() as u64, 2).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    let parts = Arc::from([local_blob(vec![0; CHUNK_BYTES]), local_blob(vec![1])]);
    let mut malformed = candidate(
        1,
        Tree::from([(
            "a".to_owned(),
            Entry::File {
                blob: Blob::Chunks {
                    parts,
                    size: full + 1,
                    digest: [0; 32],
                },
                executable: false,
            },
        )]),
    );
    assert_eq!(
        encode(&malformed).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    let pending = Pending {
        sparse_base: None,
        base: Snapshot::empty(),
        local: std::mem::take(&mut malformed.tree),
        attempt: None,
    };
    assert_eq!(
        encode_pending("project", &pending).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn spec_chunk_008_compact() {
    let descriptors: Vec<_> = (0..128u64)
        .map(|i| Span {
            revision: u64::MAX - 128 + i,
            offset: i * CHUNK_BYTES as u64,
            size: if i == 127 { 71 } else { CHUNK_BYTES as u64 },
            digest: digest(&i.to_le_bytes()),
        })
        .collect();
    let chunked = chunks_blob(descriptors.iter().copied().map(Blob::Stored).collect()).unwrap();
    let snapshot = candidate(
        u64::MAX,
        Tree::from([(
            "a".to_owned(),
            Entry::File {
                blob: chunked,
                executable: true,
            },
        )]),
    );
    let (record, _) = encode(&snapshot).unwrap();
    assert!(payload(&record).is_empty());

    let index = &record[..record.len() - TRAILER_BYTES];
    let mut legacy: serde_json::Value = serde_json::from_slice(index).unwrap();
    let spans = &mut legacy["entries"][0][1]["chunks"]["spans"];
    let compact = spans.as_array().unwrap();
    let objects: Vec<_> = descriptors
        .iter()
        .copied()
        .map(|span| serde_json::to_value(WireSpan::from(span)).unwrap())
        .collect();
    assert_eq!(compact.len(), objects.len());
    for (tuple, object) in compact.iter().zip(&objects) {
        assert_eq!(
            *tuple,
            serde_json::json!([
                object["revision"],
                object["offset"],
                object["size"],
                object["digest"]
            ])
        );
        assert_eq!(tuple[3].as_str().unwrap().len(), DIGEST_JSON_BYTES);
    }
    *spans = serde_json::Value::Array(objects);
    let object_index = serde_json::to_vec(&legacy).unwrap();
    assert!(index.len() + 32 * descriptors.len() <= object_index.len());

    let restored = decode(&record, record.len() as u64, snapshot.revision).unwrap();
    assert_eq!(restored, snapshot);
    let parts = blob(&restored.tree["a"]).parts();
    assert_eq!(parts.len(), descriptors.len());
    for (part, descriptor) in parts.iter().zip(descriptors) {
        assert!(matches!(part, Blob::Stored(span) if *span == descriptor));
    }
}

#[test]
fn spec_chunk_008_malformed() {
    let full = CHUNK_BYTES as u64;
    let hash = "ab".repeat(32);
    let valid = serde_json::json!([1, 0, full, hash]);
    for malformed in [
        serde_json::json!([1, 0, 1]),
        serde_json::json!([1, 0, 1, hash, 0]),
        serde_json::json!({"revision": 1, "offset": 0, "size": 1, "digest": hash}),
        serde_json::json!([1, 0, 1, "ab".repeat(31)]),
        serde_json::json!([1, 0, 1, "ab".repeat(33)]),
        serde_json::json!([1, 0, 1, "ag".repeat(32)]),
        serde_json::json!([1, -1, 1, hash]),
        serde_json::json!([1, "0", 1, hash]),
        serde_json::json!([1, 0, 0, hash]),
    ] {
        let index = serde_json::json!({
            "revision": 2,
            "author": "alice",
            "entries": [["a", { "chunks": {
                "spans": [valid, malformed],
                "executable": false
            }}]]
        });
        let mut record = Vec::new();
        append_index(&mut record, &index, MAX_INDEX_BYTES).unwrap();
        assert_eq!(
            decode(&record, record.len() as u64, 2).unwrap_err().kind(),
            io::ErrorKind::InvalidData,
            "accepted {malformed}"
        );
    }
}

#[test]
fn spec_group_004_interleaved() {
    let previous = Pending {
        sparse_base: None,
        base: Snapshot::empty(),
        local: Tree::from([
            ("a-remove".into(), file(b"old", false)),
            ("c-edit".into(), file(b"before", false)),
            ("e-remove".into(), Entry::Directory),
            ("g-keep".into(), file(b"kept", false)),
            ("z-remove".into(), file(b"old", false)),
        ]),
        attempt: None,
    };
    let next = Pending {
        sparse_base: None,
        base: Snapshot::empty(),
        local: Tree::from([
            ("b-add".into(), file(b"add", false)),
            ("c-edit".into(), file(b"edit", true)),
            ("f-add".into(), Entry::Directory),
            ("g-keep".into(), previous.local["g-keep"].clone()),
            ("h-copy".into(), file(b"add", true)),
        ]),
        attempt: None,
    };
    let index = concat!(
        r#"{"identity":"project","base":{"revision":0,"author":"","changes":[]},"local":["#,
        r#"["a-remove","remove"],["e-remove","remove"],["z-remove","remove"],"#,
        r#"["b-add",{"set":{"file":{"span":{"revision":0,"offset":0,"size":3,"digest":"#,
        r#""7e9e5ac30f2216fd0fd6f5faed316f2d5983361a4203c3330cfa46ef65bb4767"},"executable":false}}}],"#,
        r#"["c-edit",{"set":{"file":{"span":{"revision":0,"offset":3,"size":4,"digest":"#,
        r#""262121c5372be8af3ae6ff0d3d138d9e6e1249335222c7f0e02535e35073bb0b"},"executable":true}}}],"#,
        r#"["f-add",{"set":"directory"}],"#,
        r#"["h-copy",{"set":{"file":{"span":{"revision":0,"offset":0,"size":3,"digest":"#,
        r#""7e9e5ac30f2216fd0fd6f5faed316f2d5983361a4203c3330cfa46ef65bb4767"},"executable":true}}}]],"#,
        r#""attempt":null}"#,
    );
    let mut expected = b"addedit".to_vec();
    expected.extend_from_slice(index.as_bytes());
    expected.extend_from_slice(&(index.len() as u64).to_le_bytes());
    assert_eq!(encode_delta("project", &previous, &next).unwrap(), expected);
    assert_eq!(decode_delta("project", &previous, &expected).unwrap(), next);
}

#[test]
fn spec_group_004_origins() {
    let original = Span {
        revision: 1,
        offset: 0,
        size: CHUNK_BYTES as u64,
        digest: digest(&[1; CHUNK_BYTES]),
    };
    let retained = Span {
        offset: CHUNK_BYTES as u64,
        digest: digest(&[2; CHUNK_BYTES]),
        ..original
    };
    let relocated = Span {
        revision: 2,
        offset: CHUNK_BYTES as u64,
        ..original
    };
    let tail = local_blob(vec![3]);
    let published_tail = Span {
        revision: 2,
        offset: 0,
        size: tail.size(),
        digest: tail.digest(),
    };
    let entry = |parts| Entry::File {
        blob: chunks_blob(parts).unwrap(),
        executable: true,
    };
    let previous = Pending {
        sparse_base: None,
        base: candidate(2, Tree::new()),
        local: Tree::from([(
            "file".into(),
            entry(vec![Blob::Stored(original), Blob::Stored(retained), tail]),
        )]),
        attempt: None,
    };
    let mut next = previous.clone();
    let expected = [relocated, retained, published_tail];
    next.local.insert(
        "file".into(),
        entry(expected.into_iter().map(Blob::Stored).collect()),
    );

    assert_eq!(previous, next);
    let bytes = encode_delta("project", &previous, &next).unwrap();
    assert_eq!(
        read_index_size(&bytes, MAX_JOURNAL_BYTES).unwrap(),
        bytes.len()
    );
    let replay = decode_delta("project", &previous, &bytes).unwrap();
    let parts = blob(&replay.local["file"]).parts();
    assert_eq!(parts.len(), expected.len());
    for (actual, expected) in parts.iter().zip(expected) {
        assert!(matches!(actual, Blob::Stored(span) if *span == expected));
    }
}

#[test]
fn rejects_delta_with_a_different_sparse_baseline() {
    let flat = pending();
    let mut sparse = flat.clone();
    sparse.sparse_base = Some([1; 32]);
    let mut other = sparse.clone();
    other.sparse_base = Some([2; 32]);
    let mut next = sparse.clone();
    next.local.remove("new");

    let flat_delta = encode_delta("project", &flat, &flat).unwrap();
    let sparse_delta = encode_delta("project", &sparse, &next).unwrap();
    for (base, bytes) in [
        (&sparse, &flat_delta),
        (&flat, &sparse_delta),
        (&other, &sparse_delta),
    ] {
        assert_eq!(
            decode_delta("project", base, bytes).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    assert_eq!(
        decode_delta("project", &sparse, &sparse_delta).unwrap(),
        next
    );
}

#[test]
fn rejects_null_sparse_checkpoint_tag() {
    let index = br#"{"identity":"project","base":{"revision":1,"author":"alice","entries":[]},"local":[],"attempt":null,"sparse_base":null}"#;
    let mut bytes = index.to_vec();
    bytes.extend_from_slice(&(index.len() as u64).to_le_bytes());
    assert_eq!(
        decode_pending("project", &bytes).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}
