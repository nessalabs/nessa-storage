use super::*;

#[test]
fn spec_index_001_binary() {
    let fixture = Fixture::new();
    let data = b"prefix\0\xff\x80\x01\xfetail";
    let view = view([("binary", file(fixture.store.blob(1, data)))]);
    assert_eq!(fixture.search(&view, b"prefix", &[]).unwrap(), ["binary"]);
    assert_eq!(
        fixture.search(&view, b"\0\xff\x80\x02\xfe", &[]).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(fixture.store.reads(), 1);
    assert_eq!(
        fixture.search(&view, b"\0\xff\x80\x01\xfe", &[]).unwrap(),
        ["binary"]
    );
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_index_001_boundary() {
    let fixture = Fixture::new();
    let mut edge = vec![b' '; CHUNK_BYTES];
    edge[CHUNK_BYTES - 2..].copy_from_slice(b"\0\xff");
    let mut parts = vec![local_blob(vec![b' '; CHUNK_BYTES]); MAX_IO / CHUNK_BYTES - 1];
    parts.push(local_blob(edge));
    parts.push(fixture.store.blob(1, b"\x80z!"));
    let view = view([("across", file(chunks_blob(parts).unwrap()))]);
    assert_eq!(fixture.search(&view, b"     ", &[]).unwrap(), ["across"]);
    assert_eq!(fixture.store.reads(), 1);
    assert_eq!(
        fixture.search(&view, b"\0\xff\x80z!", &[]).unwrap(),
        ["across"]
    );
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_index_001_short() {
    let fixture = Fixture::new();
    let view = view([("short", file(fixture.store.blob(1, b"abcd")))]);
    assert!(fixture.search(&view, b"absent", &[]).unwrap().is_empty());
    for needle in [b"a".as_slice(), b"ab", b"abc", b"abcd"] {
        assert_eq!(fixture.search(&view, needle, &[]).unwrap(), ["short"]);
    }
    assert!(fixture.search(&view, b"x", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 4);
}

#[test]
fn spec_index_001_candidate() {
    let fixture = Fixture::new();
    let view = view([("candidate", file(fixture.store.blob(1, b"abcde---bcdef")))]);
    assert_eq!(fixture.search(&view, b"abcde", &[]).unwrap(), ["candidate"]);
    assert!(fixture.search(&view, b"abcdef", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_index_002_novel() {
    let fixture = Fixture::new();
    let blob = fixture.store.blob(1, b"prefix present");
    let original = view([("old", file(blob.clone()))]);
    assert_eq!(fixture.search(&original, b"prefix", &[]).unwrap(), ["old"]);
    let renamed = view([("renamed", file(blob))]);
    for needle in [b"missing".as_slice(), b"another", b"distinct"] {
        assert!(fixture.search(&renamed, needle, &[]).unwrap().is_empty());
    }
    assert_eq!(fixture.store.reads(), 1);

    let mut output = Report::default();
    run(
        &renamed,
        &fixture.workspace,
        &SearchCache::default(),
        &search(b"missing", &[]),
        &mut output,
    )
    .unwrap();
    assert!(output.matches.is_empty());
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_index_002_failed() {
    let fixture = Fixture::new();
    let prefix = local_blob(vec![b'a'; CHUNK_BYTES]);
    let tail = fixture.store.blob(1, b"valid");
    let mut parts = vec![prefix; MAX_IO / CHUNK_BYTES];
    parts.push(tail);
    let view = view([("path", file(chunks_blob(parts).unwrap()))]);

    assert_eq!(
        run(
            &view,
            &fixture.workspace,
            &fixture.cache,
            &search(b"aaaaa", &[]),
            &mut Disconnected(3),
        ),
        Err(Fault::Disconnected)
    );
    assert_eq!(fixture.store.reads(), 0);

    fixture.store.blob(1, b"wrong");
    for needle in [b"aaaaa".as_slice(), b"absent"] {
        assert_eq!(fixture.search(&view, needle, &[]), Err(Fault::Io));
    }
    assert_eq!(fixture.store.reads(), 2);

    fixture.store.blob(1, b"valid");
    assert_eq!(fixture.search(&view, b"valid", &[]).unwrap(), ["path"]);
    assert_eq!(fixture.store.reads(), 3);
    assert!(fixture.search(&view, b"absent", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 3);
}

#[test]
fn spec_index_002_changed() {
    let fixture = Fixture::new();
    let original = view([("path", file(fixture.store.blob(1, b"before")))]);
    let changed = view([("path", file(fixture.store.blob(2, b"latest")))]);
    assert_eq!(fixture.search(&original, b"before", &[]).unwrap(), ["path"]);
    assert_eq!(fixture.search(&changed, b"latest", &[]).unwrap(), ["path"]);
    assert_eq!(fixture.store.reads(), 2);

    let head = fixture.store.blob(3, &vec![b'a'; CHUNK_BYTES]);
    let tail = local_blob(b"valid".to_vec());
    let valid = chunks_blob(vec![head.clone(), tail.clone()]).unwrap();
    let forged = chunks_blob(vec![
        head,
        Blob::Local {
            data: Arc::from(&b"wrong"[..]),
            digest: tail.digest(),
        },
    ])
    .unwrap();
    assert_eq!(forged.digest(), valid.digest());
    assert_eq!(
        fixture
            .search(&view([("valid", file(valid))]), b"valid", &[])
            .unwrap(),
        ["valid"]
    );
    assert_eq!(
        fixture.search(&view([("forged", file(forged))]), b"absent", &[]),
        Err(Fault::Io)
    );
    assert_eq!(fixture.store.reads(), 3);
}

#[test]
fn prop_index_001_enumerated_splits() {
    for length in 0..=8 {
        for pattern in 0..1usize << length {
            let content: Vec<u8> = (0..length)
                .map(|i| if pattern & (1 << i) == 0 { 0 } else { 0xff })
                .collect();
            for split in 0..=length {
                let mut builder = Builder::new(length as u64);
                builder.extend(&content[..split]);
                builder.extend(&[]);
                builder.extend(&content[split..]);
                let summary = builder.finish();
                for needle_size in 1..=length {
                    for needle in content.windows(needle_size) {
                        assert_ne!(
                            summary.decision(&Probes::new(needle)),
                            Some(false),
                            "content {content:?}, split {split}, needle {needle:?}"
                        );
                    }
                }
            }
        }
    }

    for first in 0..=255 {
        for second in 0..=255 {
            let mut builder = Builder::new(2);
            builder.extend(&[first]);
            builder.extend(&[second]);
            let summary = builder.finish();
            assert_eq!(summary.decision(&Probes::new(&[first, second])), None);
            assert_eq!(summary.decision(&Probes::new(&[first])), Some(true));
            assert_eq!(summary.decision(&Probes::new(&[second])), Some(true));
            let absent = first.wrapping_add(if first.wrapping_add(1) == second {
                2
            } else {
                1
            });
            assert_eq!(summary.decision(&Probes::new(&[absent])), Some(false));
        }
    }

    let content: Vec<u8> = (0..=255).collect();
    let mut builder = Builder::new(content.len() as u64);
    for byte in content.chunks(1) {
        builder.extend(byte);
    }
    let summary = builder.finish();
    for needle in content.windows(40) {
        assert_eq!(summary.decision(&Probes::new(needle)), None);
    }
}

#[test]
fn spec_filter_001_short() {
    let fixture = Fixture::new();
    let data = b"\x00\xff\x80ab-abc-bcd".repeat(1024);
    let view = view([("binary", file(fixture.store.blob(1, &data)))]);
    assert_eq!(
        fixture.search(&view, b"\x00\xff\x80ab", &[]).unwrap(),
        ["binary"]
    );
    for needle in [
        b"\x81".as_slice(),
        b"\x80\xff",
        b"\x00\xff\x00",
        b"\xff\x80a\x00",
    ] {
        assert!(fixture.search(&view, needle, &[]).unwrap().is_empty());
    }
    assert_eq!(fixture.store.reads(), 1);

    for needle in [
        b"\x00".as_slice(),
        b"\x00\xff",
        b"\x00\xff\x80",
        b"\x00\xff\x80a",
    ] {
        assert_eq!(fixture.search(&view, needle, &[]).unwrap(), ["binary"]);
    }
    assert!(fixture.search(&view, b"abcd", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 5);
}

#[test]
fn spec_filter_001_split() {
    let data = [0, 255, 128, 64];
    for split in 1..data.len() {
        let mut builder = Builder::new(data.len() as u64);
        builder.extend(&data[..split]);
        builder.extend(&[]);
        builder.extend(&data[split..]);
        let summary = builder.finish();
        for size in 2..=data.len() {
            for needle in data.windows(size) {
                assert_eq!(
                    summary.decision(&Probes::new(needle)),
                    None,
                    "split {split}, needle {needle:?}"
                );
            }
        }
        assert_eq!(summary.decision(&Probes::new(&[255, 0])), Some(false));
    }
}

#[test]
fn spec_filter_001_presence() {
    let fixture = Fixture::new();
    let only_a = vec![b'a'; 300];
    let mut with_ff = only_a.clone();
    with_ff[0] = 0xff;
    with_ff[1] = b'b';
    let present = fixture.store.blob(1, &with_ff);
    let absent = fixture.store.blob(2, &only_a);
    let warm = view([
        ("present", file(present.clone())),
        ("absent", file(absent.clone())),
    ]);
    assert_eq!(
        fixture.search(&warm, b"aaaaa", &[]).unwrap(),
        ["absent", "present"]
    );
    assert_eq!(fixture.store.reads(), 2);

    assert!(fixture.search(&warm, b"\xfe", &[]).unwrap().is_empty());
    let mut unsampled = only_a.clone();
    unsampled[8] = 0xfe;
    assert!(fixture.search(&warm, &unsampled, &[]).unwrap().is_empty());
    let mut different_pair = only_a.clone();
    different_pair[75] = b'b';
    assert!(
        fixture
            .search(&warm, &different_pair, &[])
            .unwrap()
            .is_empty()
    );
    assert_eq!(fixture.store.reads(), 2);

    let forged = Blob::Local {
        data: Arc::from(only_a),
        digest: present.digest(),
    };
    assert_eq!(
        fixture.search(&view([("forged", file(forged))]), b"\xff", &[]),
        Err(Fault::Io)
    );
    assert_eq!(fixture.search(&warm, b"\xff", &[]).unwrap(), ["present"]);
    assert_eq!(fixture.store.reads(), 2);

    let cold = file(fixture.store.blob(3, b"\x80 acold"));
    let ordered = view([("a", cold), ("b", file(absent)), ("c", file(present))]);
    assert_eq!(
        fixture.search(&ordered, b"a", &[]).unwrap(),
        ["a", "b", "c"]
    );
    assert_eq!(fixture.store.reads(), 3);
}
