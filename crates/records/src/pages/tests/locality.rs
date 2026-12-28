use super::super::splice::{PayloadOrder, matches_layouts, splice};
use super::{assemble, file, fixture, page_bytes, parse_root};
use crate::{
    Blob, CHUNK_BYTES, Entry, PageDescriptor, Pending, Snapshot, Span, Tree, chunks_blob,
    decode_pending, decode_revision, digest, encode_pending, encode_revision,
    matches_spliced_revision, splice_revision,
};
use nessa_storage_project::local_blob;
use std::io;

fn modified_files() -> Tree {
    Tree::from([
        (
            "a-large".into(),
            file(local_blob(vec![1; CHUNK_BYTES + 1]), false),
        ),
        ("b-small".into(), file(local_blob(vec![2]), true)),
        (
            "c-chunks".into(),
            file(
                chunks_blob(vec![local_blob(vec![3; CHUNK_BYTES]), local_blob(vec![4])]).unwrap(),
                false,
            ),
        ),
        (
            "d-at-limit".into(),
            file(local_blob(vec![5; CHUNK_BYTES]), false),
        ),
        ("z-copy".into(), file(local_blob(vec![2]), false)),
        ("z-small".into(), file(local_blob(vec![6]), false)),
    ])
}

fn stored_parts(entry: &Entry) -> Vec<Span> {
    let Entry::File { blob, .. } = entry else {
        panic!("expected a file");
    };
    blob.parts()
        .iter()
        .map(|part| match part {
            Blob::Stored(span) => *span,
            _ => panic!("expected a stored part"),
        })
        .collect()
}

fn assert_layout(bytes: &[u8], stored: &Snapshot) {
    let mut offset = 0;
    for (path, value, size) in [
        ("b-small", 2, 1),
        ("d-at-limit", 5, CHUNK_BYTES),
        ("z-small", 6, 1),
        ("a-large", 1, CHUNK_BYTES + 1),
        ("c-chunks", 3, CHUNK_BYTES),
        ("c-chunks", 4, 1),
    ] {
        let parts = stored_parts(&stored.tree[path]);
        let span = if path == "c-chunks" && value == 4 {
            parts[1]
        } else {
            parts[0]
        };
        let payload = vec![value; size];
        assert_eq!(
            span,
            Span {
                revision: stored.revision,
                offset: offset as u64,
                size: size as u64,
                digest: digest(&payload),
            }
        );
        assert_eq!(&bytes[offset..offset + size], payload.as_slice());
        offset += size;
    }
    assert_eq!(offset, bytes.len());
    assert_eq!(
        stored_parts(&stored.tree["b-small"]),
        stored_parts(&stored.tree["z-copy"]),
    );
}

fn base_revision() -> (Vec<u8>, Snapshot, crate::PageRoot) {
    let mut initial = fixture(700);
    initial.tree.insert(
        "file-00000".into(),
        file(local_blob(b"historical".to_vec()), true),
    );
    let (bytes, snapshot, pages) = encode_revision(&initial, None).unwrap();
    (bytes, snapshot, pages.unwrap())
}

fn sparse_candidate() -> Snapshot {
    Snapshot {
        revision: 2,
        author: "writer".into(),
        tree: modified_files(),
    }
}

#[test]
fn spec_locality_001_mixed() {
    for directories in [0, 700] {
        let mut candidate = fixture(directories);
        candidate.tree.extend(modified_files());
        let (bytes, stored, root) = encode_revision(&candidate, None).unwrap();
        let payload_size = if let Some(root) = root {
            assert_eq!(assemble(&root, &[(&bytes, &root)]), stored);
            root.payload_size() as usize
        } else {
            let crate::RevisionIndex::Flat(decoded) =
                decode_revision(&bytes, bytes.len() as u64, candidate.revision).unwrap()
            else {
                panic!("expected a flat revision");
            };
            assert_eq!(decoded, stored);
            bytes.len() - crate::index_size(&bytes).unwrap()
        };
        assert_eq!(stored, candidate);
        assert_layout(&bytes[..payload_size], &stored);
    }
}

#[test]
fn spec_locality_001_splice() {
    let (original, base, previous) = base_revision();
    let candidate = sparse_candidate();
    let (bytes, root) = splice_revision(&previous, &Tree::new(), &candidate, |page| {
        previous.decode_page(page, page_bytes(&original, page))
    })
    .unwrap();
    let stored = assemble(&root, &[(&original, &previous), (&bytes, &root)]);
    let expected = base.tree.into_iter().chain(candidate.tree).collect();
    assert_eq!(stored.tree, expected);
    assert_layout(&bytes[..root.payload_size() as usize], &stored);
    assert!(root.pages().iter().any(|page| page.revision() == 1));
}

#[test]
fn spec_locality_001_reuse() {
    let (original, base, previous) = base_revision();
    let historical = &base.tree["file-00000"];
    let projection = Tree::from([("file-00000".into(), historical.clone())]);
    let mut next = sparse_candidate();
    next.tree.extend(projection.clone());
    next.tree.insert("z-historical".into(), historical.clone());
    let (bytes, root) = splice_revision(&previous, &projection, &next, |page| {
        previous.decode_page(page, page_bytes(&original, page))
    })
    .unwrap();
    let stored = assemble(&root, &[(&original, &previous), (&bytes, &root)]);
    let spans = stored_parts(historical);
    assert_eq!(stored_parts(&stored.tree["file-00000"]), spans);
    assert_eq!(stored_parts(&stored.tree["z-historical"]), spans);
    assert_layout(&bytes[..root.payload_size() as usize], &stored);

    let pending = Pending {
        sparse_base: None,
        base: Snapshot::empty(),
        local: modified_files(),
        attempt: None,
    };
    let journal = encode_pending("fixture", &pending).unwrap();
    assert_eq!(&journal[..CHUNK_BYTES + 1], vec![1; CHUNK_BYTES + 1]);
    assert_eq!(journal[CHUNK_BYTES + 1], 2);
    assert_eq!(decode_pending("fixture", &journal).unwrap(), pending);
}

#[test]
fn spec_locality_001_invalid() {
    let (original, _, previous) = base_revision();
    let mut candidate = sparse_candidate();
    let bad = Blob::Local {
        data: b"corrupt".to_vec().into(),
        digest: digest(b"intact"),
    };
    candidate.tree.insert("b-small".into(), file(bad, true));
    assert_eq!(
        encode_revision(&candidate, None).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        splice_revision(&previous, &Tree::new(), &candidate, |page| {
            previous.decode_page(page, page_bytes(&original, page))
        })
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn spec_locality_002_previous() {
    let (original, _, previous) = base_revision();
    let next = sparse_candidate();
    let load = |page: &PageDescriptor| previous.decode_page(page, page_bytes(&original, page));
    let base = Tree::new();
    let (earlier, _) = splice(&previous, &base, &next, PayloadOrder::Path, load).unwrap();
    let (current, _) = splice_revision(&previous, &base, &next, load).unwrap();
    assert_eq!(earlier[0], 1);
    assert_eq!(current[0], 2);
    let earlier = parse_root(&earlier, 2).fingerprint();
    let current = parse_root(&current, 2).fingerprint();
    assert_ne!(earlier, current);
    for observed in [earlier, current] {
        assert!(matches_spliced_revision(&previous, &base, &next, observed, load).unwrap());
    }
}

#[test]
fn spec_locality_002_foreign() {
    let (original, initial, previous) = base_revision();
    let next = sparse_candidate();
    let path = "file-00500";
    let additional = Tree::from([(path.into(), initial.tree[path].clone())]);
    let load = |page: &PageDescriptor| previous.decode_page(page, page_bytes(&original, page));
    for layout in [PayloadOrder::Path, PayloadOrder::SmallFilesFirst] {
        let (bytes, foreign) = splice(&previous, &additional, &next, layout, load).unwrap();
        let observed = assemble(&foreign, &[(&original, &previous), (&bytes, &foreign)]);
        assert!(
            next.tree
                .iter()
                .all(|(path, entry)| observed.tree.get(path) == Some(entry))
        );
        assert!(!observed.tree.contains_key(path));
        let fingerprint = parse_root(&bytes, 2).fingerprint();
        assert!(
            !matches_spliced_revision(&previous, &Tree::new(), &next, fingerprint, load).unwrap()
        );
    }
}

#[test]
fn spec_locality_005_limit() {
    let historical = digest(b"complete prior root");
    let foreign = digest(b"foreign root");
    let reconstruct = |order| {
        let (offset, fingerprint) = match order {
            PayloadOrder::SmallFilesFirst => (10, foreign),
            PayloadOrder::Path => (9, historical),
        };
        super::super::write_metadata(&mut Vec::new(), &offset, 1)?;
        Ok(fingerprint)
    };
    assert!(matches_layouts(historical, reconstruct).unwrap());
    let error = matches_layouts(foreign, reconstruct).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(error.to_string(), "project index exceeds size limit");

    for kind in [
        io::ErrorKind::TimedOut,
        io::ErrorKind::InvalidData,
        io::ErrorKind::InvalidInput,
    ] {
        let error = matches_layouts(historical, |order| match order {
            PayloadOrder::SmallFilesFirst => Err(io::Error::new(kind, "page verification failed")),
            PayloadOrder::Path => panic!("unrelated errors must stop reconstruction"),
        })
        .unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.to_string(), "page verification failed");
    }

    let error = matches_layouts(historical, |order| match order {
        PayloadOrder::SmallFilesFirst => reconstruct(order),
        PayloadOrder::Path => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "page load timed out",
        )),
    })
    .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
}
