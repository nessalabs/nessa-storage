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
