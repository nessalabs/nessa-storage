use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::{Arc, Mutex};

use nessa_storage_project::{
    Blob, CHUNK_BYTES, Journal, MAX_FILE_BYTES, MAX_PENDING_BYTES, Pending, Publish, ReadView,
    Snapshot, Span, Store, Workspace, chunks_blob, digest, local_blob, read_range,
};

#[derive(Default)]
struct RecordingStore {
    bytes: BTreeMap<Span, Arc<[u8]>>,
    reads: Mutex<Vec<Span>>,
}

impl RecordingStore {
    fn insert(&mut self, data: Vec<u8>) -> Blob {
        self.insert_as(data.len() as u64, digest(&data), data)
    }

    fn insert_as(&mut self, size: u64, digest: [u8; 32], data: Vec<u8>) -> Blob {
        let span = Span {
            revision: 1,
            offset: self.bytes.values().map(|data| data.len() as u64).sum(),
            size,
            digest,
        };
        self.bytes.insert(span, data.into());
        Blob::Stored(span)
    }

    fn offsets(&self) -> Vec<u64> {
        std::mem::take(&mut *self.reads.lock().unwrap())
            .into_iter()
            .map(|span| span.offset)
            .collect()
    }
}

impl Store for RecordingStore {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(Snapshot::empty())
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        panic!("unexpected revision lookup");
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publication");
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.lock().unwrap().push(span);
        Ok(self.bytes[&span].clone())
    }
}

struct VerifiedStore(RecordingStore);

impl Store for VerifiedStore {
    fn latest(&self) -> io::Result<Snapshot> {
        self.0.latest()
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        self.0.revision(revision)
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        self.0.publish(candidate)
    }

    fn read(&self, _: Span) -> io::Result<Arc<[u8]>> {
        panic!("unexpected unverified read");
    }

    fn read_verified(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.0.read(span)
    }
}

struct EmptyJournal;

impl Journal for EmptyJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        panic!("unexpected journal save");
    }

    fn clear(&self) -> io::Result<()> {
        panic!("unexpected journal clear");
    }
}

fn workspace(store: RecordingStore) -> (Workspace, Arc<RecordingStore>) {
    let store = Arc::new(store);
    let workspace =
        Workspace::open(store.clone(), Arc::new(EmptyJournal), "writer".into()).unwrap();
    (workspace, store)
}

fn chunked() -> (Workspace, Arc<RecordingStore>, Blob) {
    let mut store = RecordingStore::default();
    let blob = chunks_blob(vec![
        store.insert(vec![1; CHUNK_BYTES]),
        store.insert(vec![2; CHUNK_BYTES]),
        store.insert(vec![3; 4]),
    ])
    .unwrap();
    let (workspace, store) = workspace(store);
    (workspace, store, blob)
}

#[test]
fn spec_chunk_002_partial() {
    let (workspace, store, original) = chunked();
    let offset = CHUNK_BYTES as u64 + 4;
    assert_eq!(
        read_range(store.as_ref(), &original, offset, 2).unwrap(),
        [2, 2]
    );
    assert_eq!(store.offsets(), [CHUNK_BYTES as u64]);

    let edited = workspace.write_range(&original, offset, &[9, 8]).unwrap();
    assert_eq!(store.offsets(), [CHUNK_BYTES as u64]);
    assert!(matches!(edited.parts()[0], Blob::Stored(_)));
    assert!(matches!(edited.parts()[1], Blob::Local { .. }));
    assert!(matches!(edited.parts()[2], Blob::Stored(_)));
    assert_eq!(
        workspace.read_range(&edited, offset - 1, 4).unwrap(),
        [2, 9, 8, 2]
    );
    assert!(store.offsets().is_empty());
}

#[test]
fn spec_chunk_002_boundary() {
    let (workspace, store, original) = chunked();
    let offset = CHUNK_BYTES as u64 - 1;
    let edited = workspace.write_range(&original, offset, &[8, 9]).unwrap();
    assert_eq!(store.offsets(), [0, CHUNK_BYTES as u64]);
    assert_eq!(
        workspace.read_range(&edited, offset - 1, 4).unwrap(),
        [1, 8, 9, 2]
    );
    assert_eq!(
        workspace
            .read_range(&edited, edited.size() - 1, usize::MAX)
            .unwrap(),
        [3]
    );
    assert!(
        workspace
            .read_range(&edited, u64::MAX, usize::MAX)
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.offsets(), [2 * CHUNK_BYTES as u64]);
}

#[test]
fn spec_chunk_002_overwrite() {
    let (workspace, store, original) = chunked();
    let complete = vec![9; CHUNK_BYTES];
    let edited = workspace
        .write_range(&original, CHUNK_BYTES as u64, &complete)
        .unwrap();
    assert!(store.offsets().is_empty());
    assert_eq!(
        &workspace
            .read_range(&edited, CHUNK_BYTES as u64, CHUNK_BYTES)
            .unwrap()[..],
        complete
    );
    assert!(store.offsets().is_empty());

    let entire = vec![8; original.size() as usize];
    let overwritten = workspace.write_range(&original, 0, &entire).unwrap();
    assert!(matches!(overwritten, Blob::Chunks { .. }));
    assert_eq!(
        workspace.read_range(&overwritten, 0, entire.len()).unwrap(),
        entire
    );
    assert!(store.offsets().is_empty());
}

#[test]
fn spec_chunk_002_resize() {
    let (workspace, store, original) = chunked();
    let middle = CHUNK_BYTES as u64;
    let truncated = workspace.resize(&original, middle).unwrap();
    assert!(matches!(truncated, Blob::Stored(_)));
    assert!(store.offsets().is_empty());

    let new = workspace
        .write_range(&truncated, 2 * middle + 3, &[9])
        .unwrap();
    assert_eq!(new.size(), 2 * middle + 4);
    assert_eq!(
        workspace
            .read_range(&new, middle - 1, CHUNK_BYTES + 5)
            .unwrap(),
        [&[1][..], &vec![0; CHUNK_BYTES + 3], &[9]].concat(),
    );
    assert_eq!(store.offsets(), [0]);

    let shortened = workspace.resize(&original, 2 * middle + 2).unwrap();
    assert_eq!(store.offsets(), [2 * middle]);
    let regrown = workspace.resize(&shortened, original.size()).unwrap();
    assert_eq!(
        workspace.read_range(&regrown, 2 * middle, 4).unwrap(),
        [3, 3, 0, 0]
    );
    let empty = workspace.resize(&original, 0).unwrap();
    assert!(matches!(empty, Blob::Local { .. }));
    assert_eq!(empty.size(), 0);
    assert!(store.offsets().is_empty());

    assert_eq!(
        workspace
            .resize(&empty, MAX_PENDING_BYTES as u64 + 1)
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull
    );
    assert_eq!(
        workspace
            .resize(&original, MAX_FILE_BYTES as u64 + 1)
            .unwrap_err()
            .kind(),
        ErrorKind::FileTooLarge
    );
    assert_eq!(
        workspace
            .write_range(&original, u64::MAX, b"x")
            .unwrap_err()
            .kind(),
        ErrorKind::FileTooLarge
    );
    assert!(store.offsets().is_empty());
}

#[test]
fn spec_chunk_002_unchanged() {
    let (workspace, store, original) = chunked();
    let partial = workspace.write_range(&original, 4, &[1; 4]).unwrap();
    assert_eq!(partial, original);
    assert!(matches!(partial.parts()[0], Blob::Stored(_)));
    assert_eq!(store.offsets(), [0]);

    let aligned = workspace
        .write_range(&original, CHUNK_BYTES as u64, &vec![2; CHUNK_BYTES])
        .unwrap();
    assert_eq!(aligned, original);
    assert!(matches!(aligned.parts()[1], Blob::Stored(_)));
    let empty_write = workspace.write_range(&original, u64::MAX, &[]).unwrap();
    assert_eq!(empty_write, original);
    assert!(store.offsets().is_empty());
}

#[test]
fn sparse_growth_accounts_for_the_already_dirty_pieces() {
    let (workspace, store) = workspace(RecordingStore::default());
    let chunk = local_blob(vec![1; CHUNK_BYTES]);
    let full = chunks_blob(vec![chunk; MAX_PENDING_BYTES / CHUNK_BYTES]).unwrap();
    assert_eq!(
        workspace
            .write_range(&full, full.size(), b"x")
            .unwrap_err()
            .kind(),
        ErrorKind::StorageFull,
    );
    let short = workspace
        .resize(&full, full.size() - CHUNK_BYTES as u64)
        .unwrap();
    let grown = workspace
        .write_range(&short, short.size() + 1, b"x")
        .unwrap();
    assert_eq!(
        workspace.read_range(&grown, short.size(), 2).unwrap(),
        [0, b'x']
    );
    assert!(store.offsets().is_empty());
}

#[test]
fn legacy_whole_survives_a_no_op_and_splits_on_edit() {
    let mut store = RecordingStore::default();
    let bytes = vec![1; 2 * CHUNK_BYTES + 8];
    let original = store.insert(bytes.clone());
    let (workspace, store) = workspace(store);
    let unchanged = workspace.write_range(&original, 0, &bytes).unwrap();
    assert!(matches!(unchanged, Blob::Stored(_)));
    assert!(store.offsets().is_empty());

    let offset = CHUNK_BYTES as u64 + 1;
    let unchanged = workspace.write_range(&original, offset, &[1]).unwrap();
    assert!(matches!(unchanged, Blob::Stored(_)));
    assert_eq!(store.offsets(), [0]);
    let edited = workspace.write_range(&original, offset, &[8]).unwrap();
    assert_eq!(store.offsets(), [0]);
    assert_eq!(edited.parts().len(), 3);
    assert_eq!(
        workspace.read_range(&edited, offset - 1, 3).unwrap(),
        [1, 8, 1]
    );

    let larger = workspace
        .write_range(&original, 0, &vec![0; 3 * CHUNK_BYTES])
        .unwrap();
    assert_eq!(larger.parts().len(), 3);
    assert!(store.offsets().is_empty());
}

#[test]
fn a_read_or_partial_edit_rejects_short_and_corrupt_payloads() {
    let mut store = RecordingStore::default();
    let short = store.insert_as(4, digest(b"abcd"), b"abc".to_vec());
    let corrupt = store.insert_as(4, digest(b"abcd"), b"abxd".to_vec());
    let (workspace, _) = workspace(store);
    for (blob, kind) in [
        (short, ErrorKind::UnexpectedEof),
        (corrupt, ErrorKind::InvalidData),
    ] {
        assert_eq!(workspace.read_range(&blob, 0, 1).unwrap_err().kind(), kind);
        assert_eq!(
            workspace.write_range(&blob, 1, b"X").unwrap_err().kind(),
            kind
        );
    }
}

#[test]
fn range_reads_use_verified_spans_and_still_check_length() {
    let mut contents = RecordingStore::default();
    let valid = contents.insert(b"abcd".to_vec());
    let short = contents.insert_as(4, digest(b"abcd"), b"abc".to_vec());
    let oversized = contents.insert_as(2, digest(b"ab"), b"abcd".to_vec());
    let store = VerifiedStore(contents);
    assert_eq!(read_range(&store, &valid, 1, 2).unwrap(), b"bc");
    assert_eq!(
        read_range(&store, &short, 1, 2).unwrap_err().kind(),
        ErrorKind::UnexpectedEof,
    );
    assert_eq!(
        read_range(&store, &oversized, 1, 1).unwrap_err().kind(),
        ErrorKind::InvalidData,
    );
}

#[test]
fn chunk_identity_uses_the_ordered_leaf_descriptors() {
    let a = local_blob(vec![1; CHUNK_BYTES]);
    let b = local_blob(vec![2; CHUNK_BYTES]);
    let ab = chunks_blob(vec![a.clone(), b.clone()]).unwrap();
    assert_ne!(ab, chunks_blob(vec![b, a.clone()]).unwrap());
    assert_eq!(chunks_blob(vec![a.clone()]).unwrap(), a);
    assert_eq!(chunks_blob(Vec::new()).unwrap(), local_blob(Vec::new()));
    assert!(chunks_blob(vec![ab]).is_err());
}

#[test]
fn invalid_read_layout_refuses_before_reading_any_span() {
    let mut store = RecordingStore::default();
    let first = store.insert(vec![1; CHUNK_BYTES]);
    let wrong_revision = Blob::Stored(Span {
        revision: 0,
        offset: 0,
        size: 1,
        digest: digest(b"x"),
    });
    let invalid = Blob::Chunks {
        parts: vec![first, wrong_revision].into(),
        size: CHUNK_BYTES as u64 + 1,
        digest: [0; 32],
    };
    assert_eq!(
        ReadView::new(&invalid).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        read_range(&store, &invalid, 0, 1).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert!(store.offsets().is_empty());
}

#[test]
fn a_read_view_keeps_a_verified_layout_across_range_calls() {
    let (workspace, store, mut file) = chunked();
    let view = ReadView::new(&file).unwrap();
    file = workspace.resize(&file, CHUNK_BYTES as u64).unwrap();
    assert_eq!(file.size(), CHUNK_BYTES as u64);
    assert_eq!(
        workspace
            .read_view(&view, CHUNK_BYTES as u64 - 1, 3)
            .unwrap(),
        [1, 2, 2]
    );
    assert_eq!(store.offsets(), [0, CHUNK_BYTES as u64]);
    assert_eq!(
        workspace
            .read_view(&view, 2 * CHUNK_BYTES as u64 + 3, 3)
            .unwrap(),
        [3]
    );
    assert_eq!(store.offsets(), [2 * CHUNK_BYTES as u64]);
}

#[test]
fn exact_read_checks_local_and_default_store_bytes() {
    let mut store = RecordingStore::default();
    let local = local_blob(vec![1; CHUNK_BYTES]);
    let stored = store.insert(vec![2; CHUNK_BYTES]);
    let blob = chunks_blob(vec![local, stored]).unwrap();
    let (workspace, store) = workspace(store);
    let offset = CHUNK_BYTES as u64 - 1;

    let view = ReadView::new(&blob).unwrap();
    assert_eq!(
        workspace.read_view_exact(&view, offset, 2).unwrap(),
        vec![1, 2]
    );
    assert_eq!(store.offsets(), vec![0]);
    assert!(
        workspace
            .read_view_exact(&view, blob.size(), 1)
            .unwrap()
            .is_empty()
    );
    assert!(store.offsets().is_empty());

    let local = Blob::Local {
        data: vec![3; CHUNK_BYTES].into(),
        digest: [0; 32],
    };
    let blob = chunks_blob(vec![local, blob.parts()[1].clone()]).unwrap();
    let view = ReadView::new(&blob).unwrap();
    let error = workspace.read_view_exact(&view, offset, 2).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert!(store.offsets().is_empty());
}
