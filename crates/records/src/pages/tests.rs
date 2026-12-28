use super::*;
use nessa_storage_project::{CHUNK_BYTES, MAX_FILE_BYTES, Span, chunks_blob, local_blob};

mod locality;

fn fixture(len: usize) -> Snapshot {
    Snapshot {
        revision: 1,
        author: "author".into(),
        tree: (0..len)
            .map(|index| (format!("file-{index:05}"), Entry::Directory))
            .collect(),
    }
}

fn file(blob: Blob, executable: bool) -> Entry {
    Entry::File { blob, executable }
}

fn page_bytes<'a>(bytes: &'a [u8], page: &PageDescriptor) -> &'a [u8] {
    let offset = page.offset as usize;
    &bytes[offset..offset + page.size as usize]
}

fn parse_root(bytes: &[u8], revision: u64) -> PageRoot {
    let len = index_size(bytes).unwrap();
    let RevisionIndex::Paged(root) =
        decode_revision(&bytes[bytes.len() - len..], bytes.len() as u64, revision).unwrap()
    else {
        panic!("expected a paged record")
    };
    root
}

fn assemble(root: &PageRoot, sources: &[(&[u8], &PageRoot)]) -> Snapshot {
    let pages = root.pages().iter().map(|page| {
        let (bytes, origin) = sources
            .iter()
            .find(|(_, root)| root.revision() == page.revision())
            .unwrap();
        origin.decode_page(page, page_bytes(bytes, page)).unwrap()
    });
    root.assemble(pages).unwrap()
}

fn rewrite_root(bytes: &[u8], root: &WireRoot) -> Vec<u8> {
    let mut bytes = bytes.to_vec();
    let start = bytes.len();
    write_metadata(&mut bytes, root, MAX_ROOT_BYTES).unwrap();
    let length = (bytes.len() - start) as u64 | PAGED_TRAILER_BIT;
    bytes.extend_from_slice(&length.to_le_bytes());
    bytes
}

fn one_page(bytes: &[u8], first: &str, last: &str, entries: usize) -> PageRoot {
    let root = WireRoot {
        revision: 1,
        author: "author".into(),
        payload_size: 0,
        entries,
        chunks: 0,
        metadata_bytes: bytes.len() as u64,
        pages: vec![PageDescriptor {
            first: first.into(),
            last: last.into(),
            entries,
            chunks: 0,
            revision: 1,
            offset: 0,
            size: bytes.len() as u64,
            digest: digest(bytes),
        }],
    };
    parse_root(&rewrite_root(bytes, &root), 1)
}

#[test]
fn spec_page_001_reuse() {
    let mut snapshot = fixture(2000);
    let piece = local_blob(vec![17; CHUNK_BYTES]);
    let tail = local_blob(vec![42]);
    let chunked = chunks_blob(vec![piece.clone(), tail.clone()]).unwrap();
    snapshot
        .tree
        .insert("file-00111".into(), file(chunked, false));
    snapshot.tree.insert("file-01222".into(), file(tail, false));

    let (first, mut next, _) = encode_revision(&snapshot, None).unwrap();
    let old = parse_root(&first, 1);
    assert_eq!(old.payload_size(), (CHUNK_BYTES + 1) as u64);
    assert_eq!(assemble(&old, &[(&first, &old)]), next);
    let old_pages = old.pages().len();
    assert!(old_pages > 3);

    next.revision = 2;
    let Entry::File { blob, .. } = next.tree.get_mut("file-00111").unwrap() else {
        panic!("expected a file")
    };
    let rewritten = chunks_blob(vec![piece, blob.parts()[1].clone()]).unwrap();
    assert_eq!(&rewritten, blob);
    *blob = rewritten;
    let (second, mut next, _) = encode_revision(&next, Some(&old)).unwrap();
    let root = parse_root(&second, 2);
    assert_eq!(root.payload_size(), CHUNK_BYTES as u64);
    assert_eq!(
        root.pages()
            .iter()
            .filter(|page| page.revision() == 2)
            .count(),
        1
    );
    assert_eq!(root.pages().len(), old_pages);
    assert!(second.len() < first.len());
    let assembled = assemble(&root, &[(&first, &old), (&second, &root)]);
    let Entry::File { blob, .. } = &assembled.tree["file-00111"] else {
        panic!("expected a file")
    };
    let [Blob::Stored(left), Blob::Stored(right)] = blob.parts() else {
        panic!("expected two stored pieces")
    };
    assert_eq!((left.revision, right.revision), (2, 1));

    next.revision = 3;
    let Entry::File { executable, .. } = next.tree.get_mut("file-01222").unwrap() else {
        panic!("expected a file")
    };
    *executable = true;
    let (third, normalized, _) = encode_revision(&next, Some(&root)).unwrap();
    let third_root = parse_root(&third, 3);
    assert_eq!(third_root.payload_size(), 0);
    for revision in 1..=3 {
        assert!(
            third_root
                .pages()
                .iter()
                .any(|page| page.revision() == revision)
        );
    }
    assert_eq!(
        assemble(
            &third_root,
            &[(&first, &old), (&second, &root), (&third, &third_root)]
        ),
        normalized
    );
}

#[test]
fn spec_page_001_insert_delete() {
    let (first, mut next, _) = encode_revision(&fixture(2500), None).unwrap();
    let old = parse_root(&first, 1);
    next.revision = 2;
    let first_changed = "file-00125";
    let last_changed = "file-01816";
    next.tree.remove(first_changed).unwrap();
    next.tree
        .insert(format!("{last_changed}-new"), Entry::Directory);
    let (second, normalized, _) = encode_revision(&next, Some(&old)).unwrap();
    let root = parse_root(&second, 2);
    assert!(
        root.pages()
            .iter()
            .filter(|page| page.revision() == 1)
            .count()
            > old.pages().len() / 2
    );
    assert_eq!(
        assemble(&root, &[(&first, &old), (&second, &root)]),
        normalized
    );
    let (again, _, _) = encode_revision(&next, Some(&old)).unwrap();
    assert_eq!(second, again);
}

#[test]
fn spec_page_001_legacy() {
    let original = fixture(2048);
    let (bytes, normalized) = encode(&original).unwrap();
    assert!(!is_paged(&bytes[bytes.len() - TRAILER_BYTES..]).unwrap());
    let RevisionIndex::Flat(snapshot) = decode_revision(&bytes, bytes.len() as u64, 1).unwrap()
    else {
        panic!("expected a flat record")
    };
    assert_eq!(snapshot, normalized);
    let snapshot = fixture(FLAT_ENTRY_LIMIT);
    let (bytes, snapshot, root) = encode_revision(&snapshot, None).unwrap();
    assert!(root.is_none());
    assert_eq!(decode(&bytes, bytes.len() as u64, 1).unwrap(), snapshot);
    assert!(!is_paged(&bytes).unwrap());
}

#[test]
fn spec_page_001_bounds() {
    let max_file_chunks = MAX_FILE_BYTES / CHUNK_BYTES;
    let part = Blob::Stored(Span {
        revision: 1,
        offset: 0,
        size: CHUNK_BYTES as u64,
        digest: digest(&[42]),
    });
    let chunked = chunks_blob(vec![part; max_file_chunks]).unwrap();
    let mut snapshot = fixture(MAX_ENTRIES);
    snapshot.revision = 2;
    for index in 0..MAX_CHUNKS / max_file_chunks {
        snapshot
            .tree
            .insert(format!("file-{index:05}"), file(chunked.clone(), false));
    }

    let (bytes, normalized, _) = encode_revision(&snapshot, None).unwrap();
    let root = parse_root(&bytes, 2);
    assert_eq!(root.0.entries, MAX_ENTRIES);
    assert_eq!(root.0.chunks, MAX_CHUNKS);
    assert!(root.pages().len() <= MAX_PAGES);
    assert!(
        root.pages()
            .iter()
            .all(|page| { page.entries <= MAX_PAGE_ENTRIES && page.size <= MAX_PAGE_BYTES as u64 })
    );
    assert_eq!(assemble(&root, &[(&bytes, &root)]), normalized);
    snapshot.tree.insert("one-more".into(), Entry::Directory);
    assert_eq!(
        encode_revision(&snapshot, None).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );

    let overlong_root = (PAGED_TRAILER_BIT | (MAX_ROOT_BYTES as u64 + 1)).to_le_bytes();
    assert_eq!(
        index_size(&overlong_root).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let mut oversized = root.0.clone();
    oversized.pages[0].size = MAX_PAGE_BYTES as u64 + 1;
    let bogus = rewrite_root(
        &bytes[..bytes.len() - index_size(&bytes).unwrap()],
        &oversized,
    );
    assert_eq!(
        decode_revision(&bogus, bogus.len() as u64, 2)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    check_source_limit();
}

fn check_source_limit() {
    let (first, mut snapshot, _) = encode_revision(&fixture(6000), None).unwrap();
    let mut previous = parse_root(&first, 1);
    let mut bogus_root = previous.0.clone();
    bogus_root.revision = MAX_HISTORICAL_SOURCES as u64 + 2;
    for (index, page) in bogus_root.pages[..=MAX_HISTORICAL_SOURCES]
        .iter_mut()
        .enumerate()
    {
        page.revision = index as u64 + 1;
    }
    let bogus = rewrite_root(&[], &bogus_root);
    let error = decode_revision(&bogus, bogus.len() as u64, bogus_root.revision).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(
        error.to_string(),
        "project root references too many historical page sources"
    );

    let targets: Vec<_> = previous
        .pages()
        .iter()
        .skip(1)
        .take(MAX_HISTORICAL_SOURCES + 3)
        .map(|page| page.first.clone())
        .collect();
    let mut archive = vec![first];
    let mut relocations = 0;
    for path in targets {
        snapshot.revision += 1;
        snapshot
            .tree
            .insert(path.clone(), file(local_blob(vec![42]), false));
        let mut retained = BTreeMap::<_, u64>::new();
        for page in previous.pages().iter().filter(|page| page.first != path) {
            *retained.entry(page.revision).or_default() += page.size;
        }
        let relocate = (retained.len() > MAX_HISTORICAL_SOURCES).then(|| {
            retained
                .into_iter()
                .min_by_key(|(source, bytes)| (*bytes, *source))
                .unwrap()
                .0
        });
        relocations += usize::from(relocate.is_some());

        let (bytes, normalized, _) = encode_revision(&snapshot, Some(&previous)).unwrap();
        let root = parse_root(&bytes, snapshot.revision);
        assert_eq!(root.pages().len(), previous.pages().len());
        for page in root.pages() {
            let before = previous.page_starting_at(&page.first).unwrap();
            if page.first == path {
                assert_eq!(page.revision, snapshot.revision);
                assert_ne!(page.digest, before.digest);
            } else if relocate == Some(before.revision) {
                assert_eq!(page.revision, snapshot.revision);
                assert_eq!((page.size, page.digest), (before.size, before.digest));
            } else {
                assert_eq!(page, before);
            }
        }

        archive.push(bytes);
        previous = root;
        snapshot = normalized;
    }
    assert!(relocations >= 2);

    let distinct: BTreeSet<_> = previous
        .pages()
        .iter()
        .map(PageDescriptor::revision)
        .collect();
    assert_eq!(distinct.len(), MAX_HISTORICAL_SOURCES + 1);
    let cold: Vec<_> = distinct
        .into_iter()
        .map(|source| {
            let bytes = archive[source as usize - 1].as_slice();
            (bytes, parse_root(bytes, source))
        })
        .collect();
    let sources: Vec<_> = cold.iter().map(|(bytes, root)| (*bytes, root)).collect();
    assert_eq!(assemble(&previous, &sources), snapshot);
}

#[test]
fn spec_page_002_corrupt() {
    let (bytes, _, _) = encode_revision(&fixture(1400), None).unwrap();
    let root = parse_root(&bytes, 1);
    let page = &root.pages()[0];
    let mut corrupted = page_bytes(&bytes, page).to_vec();
    corrupted[0] ^= 1;
    for wrong in [corrupted.as_slice(), &corrupted[1..]] {
        assert_eq!(
            root.decode_page(page, wrong).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    assert_eq!(
        root.assemble(std::iter::empty()).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn spec_page_002_wrong_origin() {
    let (first, mut next, _) = encode_revision(&fixture(1500), None).unwrap();
    let origin = parse_root(&first, 1);
    next.revision = 2;
    let (second, _, _) = encode_revision(&next, Some(&origin)).unwrap();
    let root = parse_root(&second, 2);
    let exact = &root.pages()[0];
    let bytes = page_bytes(&first, exact);
    assert!(origin.decode_page(exact, bytes).is_ok());
    assert!(root.decode_page(exact, bytes).is_err());
    let wrong = PageDescriptor {
        offset: exact.offset + 1,
        ..exact.clone()
    };
    assert!(origin.decode_page(&wrong, bytes).is_err());

    let (repacked, _, _) = encode_revision(&next, None).unwrap();
    let repacked = parse_root(&repacked, 2);
    let page = repacked.decode_page(&repacked.pages()[0], bytes).unwrap();
    assert!(root.assemble([page]).is_err());
}

#[test]
fn spec_page_002_malformed() {
    let invalid_json = b"?[]";
    let root = one_page(invalid_json, "a", "a", 1);
    assert!(root.decode_page(&root.pages()[0], invalid_json).is_err());

    let invalid_path = br#"[["a","directory"],["a/../a","directory"],["z","directory"]]"#;
    let root = one_page(invalid_path, "a", "z", 3);
    assert!(root.decode_page(&root.pages()[0], invalid_path).is_err());

    for revision in [1, 2] {
        let invalid_span = [(
            "a",
            WireEntry::File {
                span: Span {
                    revision,
                    offset: 0,
                    size: 1,
                    digest: digest(&[42]),
                }
                .into(),
                executable: false,
            },
        )];
        let bytes = serde_json::to_vec(&invalid_span).unwrap();
        let root = one_page(&bytes, "a", "a", 1);
        assert!(root.decode_page(&root.pages()[0], &bytes).is_err());
    }

    let invalid_parent = br#"[["missing/parent","directory"]]"#;
    let root = one_page(invalid_parent, "missing/parent", "missing/parent", 1);
    let decoded = root.decode_page(&root.pages()[0], invalid_parent).unwrap();
    assert!(root.assemble([decoded]).is_err());

    let (mut bytes, _, _) = encode_revision(&fixture(800), None).unwrap();
    let root_start = bytes.len() - index_size(&bytes).unwrap();
    bytes[root_start] = b'!';
    assert!(is_paged(&bytes).unwrap());
    assert!(decode_revision(&bytes, bytes.len() as u64, 1).is_err());
}

#[test]
fn spec_page_002_duplicate() {
    let duplicates =
        br#"[["a","directory"],["b","directory"],["b","directory"],["z","directory"]]"#;
    let root = one_page(duplicates, "a", "z", 4);
    assert!(root.decode_page(&root.pages()[0], duplicates).is_err());

    let (bytes, _, _) = encode_revision(&fixture(800), None).unwrap();
    let mut root = parse_root(&bytes, 1).0;
    root.pages[1].first = root.pages[0].last.clone();
    let root_start = bytes.len() - index_size(&bytes).unwrap();
    let bytes = rewrite_root(&bytes[..root_start], &root);
    assert!(decode_revision(&bytes, bytes.len() as u64, 1).is_err());
}

#[test]
fn spec_lazy_001_splice() {
    let mut input = fixture(2500);
    let path = "file-01222";
    let content = local_blob(vec![42]);
    input.tree.insert(path.into(), file(content.clone(), false));
    let (first, mut expected, old) = encode_revision(&input, None).unwrap();
    let old = old.unwrap();
    let mut base = Tree::from([(path.into(), expected.tree[path].clone())]);
    let mut next = Snapshot {
        revision: 2,
        author: "writer".into(),
        tree: Tree::from([(path.into(), file(content, false))]),
    };
    let mut loaded = Vec::new();
    let (second, root) = splice_revision(&old, &base, &next, |page| {
        loaded.push(page.clone());
        old.decode_page(page, page_bytes(&first, page))
    })
    .unwrap();
    assert_eq!(loaded.len(), 1);
    for page in old.pages().iter().filter(|page| **page != loaded[0]) {
        assert!(root.pages().contains(page));
    }

    let actual = assemble(&root, &[(&first, &old), (&second, &root)]);
    expected.revision = 2;
    expected.author = "writer".into();
    assert_eq!(actual, expected);
    let Entry::File {
        blob: Blob::Stored(span),
        ..
    } = &actual.tree[path]
    else {
        panic!("expected stored file");
    };
    assert_eq!(span.revision, 2);
    assert_eq!(root.fingerprint(), parse_root(&second, 2).fingerprint());

    base.insert("file-00000".into(), Entry::Directory);
    next.tree.insert("file-00000".into(), Entry::Directory);
    let (again, fingerprint) = splice_revision(&old, &base, &next, |page| {
        assert_eq!(page, &loaded[0]);
        old.decode_page(page, page_bytes(&first, page))
    })
    .unwrap();
    assert_eq!(second, again);
    assert_eq!(root.fingerprint(), fingerprint.fingerprint());

    base.insert(path.into(), Entry::Directory);
    assert_eq!(
        splice_revision(&old, &base, &next, |page| old
            .decode_page(page, page_bytes(&first, page)))
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidInput,
    );
}

#[test]
fn spec_lazy_001_split() {
    let fixture = fixture(MAX_PAGE_ENTRIES);
    let wire: WireTree = fixture
        .tree
        .keys()
        .map(|path| (path.clone(), WireEntry::Directory))
        .collect();
    let bytes = serde_json::to_vec(&wire).unwrap();
    let first = &wire.first().unwrap().0;
    let last = &wire.last().unwrap().0;
    let old = one_page(&bytes, first, last, wire.len());
    let next = Snapshot {
        revision: 2,
        author: "writer".into(),
        tree: Tree::from([
            ("before".into(), Entry::Directory),
            (format!("{first}-between"), Entry::Directory),
            ("z-after".into(), Entry::Directory),
        ]),
    };
    let (second, root) = splice_revision(&old, &Tree::new(), &next, |page| {
        old.decode_page(page, &bytes)
    })
    .unwrap();
    assert!(root.pages().len() > 1);
    assert_eq!(root.len(), MAX_PAGE_ENTRIES + 3);
    let actual = assemble(&root, &[(&second, &root)]);
    assert_eq!(
        actual.tree,
        fixture.tree.into_iter().chain(next.tree).collect()
    );
    assert_eq!(root.pages().first().unwrap().first(), "before");
    assert_eq!(root.pages().last().unwrap().last(), "z-after");

    let [left, right, ..] = root.pages() else {
        panic!("expected adjacent pages");
    };
    let gap = format!("{}-gap", left.last());
    assert!(left.last() < gap.as_str() && gap.as_str() < right.first());
    let next = Snapshot {
        revision: 3,
        author: "writer".into(),
        tree: Tree::from([(gap.clone(), Entry::Directory)]),
    };
    let (third, changed) = splice_revision(&root, &Tree::new(), &next, |page| {
        assert_eq!(page, left);
        root.decode_page(page, page_bytes(&second, page))
    })
    .unwrap();
    assert!(changed.pages().contains(right));
    let changed = assemble(&changed, &[(&second, &root), (&third, &changed)]);
    assert_eq!(
        changed.tree,
        actual.tree.into_iter().chain(next.tree).collect()
    );
}

#[test]
fn spec_lazy_001_bounds() {
    let mut wire = WireRoot {
        revision: 1,
        author: "writer".into(),
        payload_size: 0,
        entries: MAX_PAGED_ENTRIES,
        chunks: 0,
        metadata_bytes: 0,
        pages: Vec::new(),
    };
    for start in (0..MAX_PAGED_ENTRIES).step_by(MAX_PAGE_ENTRIES) {
        let end = (start + MAX_PAGE_ENTRIES).min(MAX_PAGED_ENTRIES);
        let size = (160 * (end - start)) as u64;
        wire.pages.push(PageDescriptor {
            first: format!("f{start:07}"),
            last: format!("f{:07}", end - 1),
            entries: end - start,
            chunks: 0,
            revision: 1,
            offset: wire.metadata_bytes,
            size,
            digest: [0; 32],
        });
        wire.metadata_bytes += size;
    }
    let tail = rewrite_root(&[], &wire);
    let object_size = wire.metadata_bytes + tail.len() as u64;
    let RevisionIndex::Paged(root) = decode_revision(&tail, object_size, 1).unwrap() else {
        panic!("expected a paged root")
    };
    assert_eq!(root.len(), MAX_PAGED_ENTRIES);
    assert!(root.check_materializable().is_err());
    assert!(root.assemble(std::iter::empty()).is_err());
    for (entries, chunks, metadata_bytes) in [
        (MAX_PAGED_ENTRIES + 1, 0, wire.metadata_bytes),
        (MAX_PAGED_ENTRIES - 1, 0, wire.metadata_bytes),
        (MAX_PAGED_ENTRIES, MAX_PAGED_CHUNKS + 1, wire.metadata_bytes),
        (MAX_PAGED_ENTRIES, 1, wire.metadata_bytes),
        (MAX_PAGED_ENTRIES, 0, MAX_METADATA_BYTES as u64 + 1),
        (MAX_PAGED_ENTRIES, 0, wire.metadata_bytes - 1),
    ] {
        wire.entries = entries;
        wire.chunks = chunks;
        let root_start = wire.metadata_bytes;
        wire.metadata_bytes = metadata_bytes;
        let invalid = rewrite_root(&[], &wire);
        assert!(decode_revision(&invalid, root_start + invalid.len() as u64, 1).is_err());
        wire.metadata_bytes = root_start;
    }

    let (first, snapshot, initial) = encode_revision(&fixture(6000), None).unwrap();
    let initial = initial.unwrap();
    let paths: Vec<_> = initial
        .pages()
        .iter()
        .take(MAX_HISTORICAL_SOURCES + 3)
        .map(|page| page.first.clone())
        .collect();
    assert_eq!(paths.len(), MAX_HISTORICAL_SOURCES + 3);
    let mut archive = vec![(first, initial)];
    let mut expected = snapshot.tree;
    let mut relocated = 0;
    for path in paths {
        let (_, previous) = archive.last().unwrap();
        let new_entry = file(local_blob(vec![42]), false);
        let base = Tree::from([(path.clone(), Entry::Directory)]);
        let next = Snapshot {
            revision: previous.revision() + 1,
            author: "writer".into(),
            tree: Tree::from([(path.clone(), new_entry.clone())]),
        };
        let mut loads = 0;
        let (bytes, root) = splice_revision(previous, &base, &next, |page| {
            loads += 1;
            let (bytes, origin) = &archive[page.revision() as usize - 1];
            origin.decode_page(page, page_bytes(bytes, page))
        })
        .unwrap();
        relocated += usize::from(loads > 1);
        assert_eq!(root.len(), expected.len());
        archive.push((bytes, root));
        expected.insert(path, new_entry);
    }
    assert!(relocated >= 2);
    let sources: Vec<_> = archive
        .iter()
        .map(|(bytes, root)| (bytes.as_slice(), root))
        .collect();
    assert_eq!(
        assemble(&archive.last().unwrap().1, &sources).tree,
        expected
    );
}

#[test]
fn spec_lazy_001_deletion() {
    let bytes = br#"[["dir","directory"],["dir/child","directory"]]"#;
    let old = one_page(bytes, "dir", "dir/child", 2);
    let next = Snapshot {
        revision: 2,
        author: "writer".into(),
        tree: Tree::new(),
    };
    let load = |page: &PageDescriptor| old.decode_page(page, bytes);
    let wrong_parent = Tree::from([("phantom".into(), Entry::Directory)]);
    let with_orphan = Snapshot {
        revision: 2,
        author: "writer".into(),
        tree: Tree::from([
            ("phantom".into(), Entry::Directory),
            ("phantom/child".into(), Entry::Directory),
        ]),
    };
    assert_eq!(
        splice_revision(&old, &wrong_parent, &with_orphan, load)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    let mut base = Tree::from([("dir".into(), Entry::Directory)]);
    assert_eq!(
        splice_revision(&old, &base, &next, load)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    base.insert("dir/child".into(), Entry::Directory);
    let (second, empty) = splice_revision(&old, &base, &next, load).unwrap();
    assert!(empty.is_empty());
    assert!(empty.pages().is_empty());
    assert_eq!(parse_root(&second, 2).fingerprint(), empty.fingerprint());
    assert_eq!(assemble(&empty, &[]), next);

    let next = Snapshot {
        revision: 3,
        author: "writer".into(),
        tree: Tree::from([("recreated".into(), Entry::Directory)]),
    };
    let (third, root) =
        splice_revision(&empty, &Tree::new(), &next, |_| panic!("empty base")).unwrap();
    assert_eq!(assemble(&root, &[(&third, &root)]), next);
}

#[test]
fn consolidating_comparable_large_sources_leaves_room_for_the_next_save() {
    let revision = MAX_HISTORICAL_SOURCES as u64 + 2;
    for (smallest, others, expected) in [
        (MAX_PAGE_BYTES + 2, MAX_PAGE_BYTES + 2, &[1, 2][..]),
        (MAX_PAGE_BYTES, MAX_PAGE_BYTES, &[1][..]),
        (MAX_PAGE_BYTES + 2, 3 * (MAX_PAGE_BYTES + 2), &[1][..]),
    ] {
        let mut pages = Vec::new();
        for source in 1..revision {
            let bytes = if source == 1 { smallest } else { others };
            for offset in (0..bytes).step_by(MAX_PAGE_BYTES) {
                let path = format!("f{source:02}-{offset:08}");
                pages.push(PageDescriptor {
                    first: path.clone(),
                    last: path,
                    entries: 1,
                    chunks: 0,
                    revision: source,
                    offset: offset as u64,
                    size: (bytes - offset).min(MAX_PAGE_BYTES) as u64,
                    digest: [0; 32],
                });
            }
        }

        let mut data = vec![42];
        let mut copied = BTreeSet::new();
        consolidate_sources(&mut pages, revision, &mut data, 1, |page, data| {
            copied.insert(page.revision());
            data.resize(data.len() + page.size as usize, 17);
            Ok(())
        })
        .unwrap();
        assert_eq!(copied.into_iter().collect::<Vec<_>>(), expected);
        assert_eq!(data.len(), 1 + smallest + (expected.len() - 1) * others);

        let origins: BTreeSet<_> = pages.iter().map(PageDescriptor::revision).collect();
        assert_eq!(origins.len(), revision as usize - expected.len());
        if expected.len() == 2 {
            consolidate_sources(&mut pages, revision + 1, &mut vec![43], 1, |_, _| {
                panic!("the next small save has room for its own source")
            })
            .unwrap();
        }
    }
}
