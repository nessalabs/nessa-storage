use std::collections::{BTreeMap, HashMap};

use crate::coordinated::{Access, ROOT, Request, Response, Session};

use super::{
    Arc, AtomicUsize, Blob, CHUNK_BYTES, Client, Coordinator, DirectRequest, Entry, Fault, MISSING,
    Matches, MemoryJournal, Mutex, Ordering, Publish, Snapshot, Span, Store, Workspace,
    chunks_blob, io, search, start_workspace,
};

#[derive(Default)]
struct PublishingStore {
    revisions: Mutex<BTreeMap<u64, Snapshot>>,
    payloads: Mutex<HashMap<Span, Arc<[u8]>>>,
    reads: AtomicUsize,
}

impl Store for PublishingStore {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self
            .revisions
            .lock()
            .unwrap()
            .last_key_value()
            .map_or_else(Snapshot::empty, |(_, head)| head.clone()))
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        Ok(self.revisions.lock().unwrap().get(&revision).cloned())
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        let mut revisions = self.revisions.lock().unwrap();
        if revisions.contains_key(&candidate.revision) {
            return Ok(Publish::Occupied);
        }
        let mut payloads = self.payloads.lock().unwrap();
        let mut next = candidate.clone();
        let mut offset = 0;
        for entry in next.tree.values_mut() {
            if let Entry::File { blob, .. } = entry {
                let parts = blob
                    .parts()
                    .iter()
                    .map(|part| {
                        let Blob::Local { data, digest } = part else {
                            return part.clone();
                        };
                        let span = Span {
                            revision: candidate.revision,
                            offset,
                            size: data.len() as u64,
                            digest: *digest,
                        };
                        offset += span.size;
                        payloads.insert(span, data.clone());
                        Blob::Stored(span)
                    })
                    .collect();
                *blob = chunks_blob(parts)?;
            }
        }
        revisions.insert(next.revision, next.clone());
        Ok(Publish::Created(next))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.payloads
            .lock()
            .unwrap()
            .get(&span)
            .cloned()
            .ok_or(io::ErrorKind::NotFound.into())
    }
}

#[derive(Default)]
struct Fixture {
    store: Arc<PublishingStore>,
    journal: Arc<MemoryJournal>,
}

impl Fixture {
    fn start(&self) -> Arc<Coordinator> {
        start_workspace(
            Workspace::open(self.store.clone(), self.journal.clone(), "writer".into()).unwrap(),
        )
    }

    fn reads(&self) -> usize {
        self.store.reads.load(Ordering::Relaxed)
    }

    fn batches(&self) -> usize {
        self.journal.index.batches.lock().unwrap().len()
    }
}

struct File {
    session: Session,
    ino: u64,
    handle: u64,
}

const PATH: &str = "payload";
const ACCESS: Access = Access {
    read: true,
    write: true,
    truncate: false,
};

impl File {
    fn create(coordinator: &Arc<Coordinator>) -> Self {
        let session = coordinator.connect().unwrap();
        let Response::Opened { attr, handle } = session
            .call(&Request::Create {
                parent: ROOT,
                name: PATH.into(),
                executable: false,
                exclusive: true,
                access: ACCESS,
            })
            .unwrap()
        else {
            panic!("expected an open file");
        };
        Self {
            session,
            ino: attr.ino,
            handle,
        }
    }

    fn request(&self, offset: usize, data: &[u8], append: bool, sync: bool) -> Request {
        Request::Write {
            ino: self.ino,
            handle: self.handle,
            offset: offset as u64,
            data: data.to_vec(),
            append,
            sync,
        }
    }

    fn write(&self, offset: usize, data: &[u8], append: bool, sync: bool) {
        assert_eq!(
            self.session.call(&self.request(offset, data, append, sync)),
            Ok(Response::Written(data.len() as u32)),
        );
    }
}

fn put(coordinator: &Arc<Coordinator>, data: &[u8], create_only: bool) -> Result<(), Fault> {
    coordinator.connect()?.direct(
        &DirectRequest::Put {
            path: PATH.into(),
            data: data.to_vec(),
            create_only,
        },
        &mut Matches::default(),
    )
}

#[test]
fn spec_ingest_001_put() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    put(&coordinator, b"contents accepted by put", true).unwrap();
    assert_eq!(fixture.batches(), 0);
    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert_eq!(fixture.reads(), 0);
    assert_eq!(search(&coordinator, b"accepted").unwrap(), [PATH]);
    assert_eq!(fixture.reads(), 1);
}

#[test]
fn spec_ingest_001_write() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    File::create(&coordinator).write(0, b"contents accepted by write", false, true);
    assert_eq!(fixture.batches(), 0);
    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert_eq!(fixture.reads(), 0);
}

#[test]
fn spec_ingest_002_retained() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let file = File::create(&coordinator);
    let mut initial = vec![b' '; CHUNK_BYTES * 2];
    initial[..4].copy_from_slice(b"kept");
    file.write(0, &initial, false, true);
    file.write(CHUNK_BYTES, &vec![b'x'; CHUNK_BYTES], false, true);
    assert_eq!(search(&coordinator, b"kept").unwrap(), [PATH]);
    assert!(fixture.reads() > 0);
}

#[test]
fn spec_ingest_002_boundary() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let file = File::create(&coordinator);
    let mut first = vec![b' '; CHUNK_BYTES];
    first[CHUNK_BYTES - 4..].copy_from_slice(b"need");
    file.write(0, &first, false, false);
    file.write(0, b"le", true, false);
    file.write(CHUNK_BYTES + 1, b"e!", false, true);
    assert_eq!(search(&coordinator, b"needle!").unwrap(), [PATH]);
    assert_eq!(fixture.reads(), 2);
}

#[test]
fn spec_ingest_003_unavailable() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let file = File::create(&coordinator);
    file.write(0, &vec![b'a'; CHUNK_BYTES * 3], false, true);
    file.write(CHUNK_BYTES, &vec![b'b'; CHUNK_BYTES], false, true);
    assert_eq!(fixture.reads(), 0);
    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert!(fixture.reads() > 0);
}

#[test]
fn spec_ingest_003_resident() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let file = File::create(&coordinator);
    file.write(0, &vec![b'a'; CHUNK_BYTES], false, false);
    file.write(0, &vec![b'b'; CHUNK_BYTES], true, true);
    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert_eq!(fixture.reads(), 0);
}

#[test]
fn spec_ingest_003_refused() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    let file = File::create(&coordinator);
    assert_eq!(put(&coordinator, b"rejected put", true), Err(Fault::Exists));
    assert_eq!(
        file.session.call(&Request::Write {
            ino: file.ino,
            handle: 0,
            offset: 0,
            data: b"rejected write".to_vec(),
            append: false,
            sync: false
        }),
        Err(Fault::BadHandle),
    );
    coordinator.publish_pending().unwrap();
    assert_eq!(fixture.batches(), 0);
}

#[test]
fn spec_ingest_004_restart() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    put(&coordinator, b"published bytes", true).unwrap();
    assert_eq!(fixture.batches(), 0);
    coordinator.publish_pending().unwrap();
    assert_eq!(fixture.batches(), 1);
    drop(coordinator);
    assert!(search(&fixture.start(), MISSING).unwrap().is_empty());
    assert_eq!(fixture.reads(), 0);
}

#[test]
fn spec_ingest_005_append_failure() {
    let fixture = Fixture::default();
    let coordinator = fixture.start();
    put(&coordinator, b"published bytes", true).unwrap();
    let index = &fixture.journal.index;
    index.append_failed.store(true, Ordering::Relaxed);

    for _ in 0..4 {
        coordinator.publish_pending().unwrap();
    }
    assert_eq!(index.append_attempts.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.batches(), 0);

    index.append_failed.store(false, Ordering::Relaxed);
    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert_eq!(index.append_attempts.load(Ordering::Relaxed), 2);
    assert_eq!(fixture.batches(), 1);
    assert_eq!(fixture.reads(), 0);
}
