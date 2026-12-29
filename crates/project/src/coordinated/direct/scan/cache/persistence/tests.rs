use std::io;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use crate::coordinated::direct::{DirectRequest, Item, Output};
use crate::coordinated::{Client, Coordinator, Fault, LeaseClock};
use crate::{
    Blob, CHUNK_BYTES, Entry, Journal, MAX_WHOLE_BYTES, Pending, Publish, Snapshot, Span, Store,
    Tree, Workspace, chunks_blob, digest, local_blob,
};

use super::*;

const PRESENT: &[u8] = b"present";
const MISSING: &[u8] = b"qqqqqqq";

#[derive(Default)]
struct Index {
    batches: Mutex<Vec<Vec<u8>>>,
    visit_failed: AtomicBool,
    disconnect_next: Mutex<Option<Arc<AtomicBool>>>,
}

impl SearchIndex for Index {
    fn visit(&self, receiver: &mut dyn FnMut(&[u8])) -> io::Result<()> {
        for batch in self.batches.lock().unwrap().iter() {
            receiver(batch);
        }
        if self.visit_failed.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    fn append(&self, payload: &[u8]) -> io::Result<()> {
        self.batches.lock().unwrap().push(payload.to_vec());
        if let Some(disconnected) = self.disconnect_next.lock().unwrap().take() {
            disconnected.store(true, Ordering::Relaxed);
        }
        Ok(())
    }
}

#[derive(Default)]
struct MemoryJournal {
    pending: Mutex<Option<Pending>>,
    index: Index,
}

impl Journal for MemoryJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.pending.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        *self.pending.lock().unwrap() = Some(pending.clone());
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        self.pending.lock().unwrap().take();
        Ok(())
    }

    fn search_index(&self) -> Option<&dyn SearchIndex> {
        Some(&self.index)
    }
}

struct StoreView {
    head: Mutex<Snapshot>,
    data: Arc<[u8]>,
    reads: AtomicUsize,
}

impl StoreView {
    fn new(path: &str, data: &[u8]) -> Arc<Self> {
        Arc::new(Self {
            head: Mutex::new(Snapshot {
                revision: 1,
                author: "seed".into(),
                tree: Tree::from([(path.into(), stored(data, 1))]),
            }),
            data: Arc::from(data),
            reads: AtomicUsize::new(0),
        })
    }
}

impl Store for StoreView {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self.head.lock().unwrap().clone())
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        let head = self.head.lock().unwrap();
        Ok((head.revision == revision).then(|| head.clone()))
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish");
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if span.revision == 2 {
            return Ok(Arc::from(MISSING));
        }
        Ok(self.data.clone())
    }
}

fn stored(data: &[u8], revision: u64) -> Entry {
    Entry::File {
        blob: Blob::Stored(Span {
            revision,
            offset: 0,
            size: data.len() as u64,
            digest: digest(data),
        }),
        executable: false,
    }
}

#[derive(Default)]
struct Clock(Mutex<Duration>);

impl LeaseClock for Clock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(*self.0.lock().unwrap())
    }

    fn wait(&self, delay: Duration) -> Result<(), Fault> {
        *self.0.lock().unwrap() += delay;
        Ok(())
    }
}

fn start(store: &Arc<StoreView>, journal: &Arc<MemoryJournal>) -> Arc<Coordinator> {
    let workspace = Workspace::open(store.clone(), journal.clone(), "alice".into()).unwrap();
    start_workspace(workspace)
}

fn start_workspace(workspace: Workspace) -> Arc<Coordinator> {
    Arc::new(Coordinator::new(workspace, Arc::new(Clock::default())).unwrap())
}

#[derive(Default)]
struct Matches(Vec<String>);

impl Output for Matches {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        let Item::Match(path) = item else {
            panic!("expected match");
        };
        self.0.push(path.into());
        Ok(())
    }
}

fn request(needle: &[u8]) -> DirectRequest {
    DirectRequest::Search {
        needle: needle.to_vec(),
        paths: Vec::new(),
    }
}

fn search(coordinator: &Arc<Coordinator>, needle: &[u8]) -> Result<Vec<String>, Fault> {
    let mut output = Matches::default();
    coordinator
        .connect()?
        .direct(&request(needle), &mut output)?;
    Ok(output.0)
}

#[test]
fn spec_restore_001_restart() {
    let store = StoreView::new("old.txt", PRESENT);
    let journal = Arc::new(MemoryJournal::default());

    struct Refuse;
    impl Output for Refuse {
        fn emit(&mut self, _: Item<'_>) -> Result<(), Fault> {
            Err(Fault::Disconnected)
        }
    }

    let coordinator = start(&store, &journal);
    assert_eq!(
        coordinator
            .connect()
            .unwrap()
            .direct(&request(PRESENT), &mut Refuse),
        Err(Fault::Disconnected)
    );
    assert!(journal.index.batches.lock().unwrap().is_empty());
    assert_eq!(search(&coordinator, PRESENT).unwrap(), ["old.txt"]);
    drop(coordinator);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);

    {
        let mut head = store.head.lock().unwrap();
        let entry = head.tree.remove("old.txt").unwrap();
        head.tree.insert("new.txt".into(), entry);
        head.revision = 2;
    }

    let restarted = start(&store, &journal);
    assert!(search(&restarted, MISSING).unwrap().is_empty());
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    assert_eq!(search(&restarted, b"p").unwrap(), ["new.txt"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    assert_eq!(search(&restarted, PRESENT).unwrap(), ["new.txt"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
    let batches = journal.index.batches.lock().unwrap();
    assert_eq!(batches.len(), 1);
    assert!(
        !batches[0]
            .windows(PRESENT.len())
            .any(|bytes| bytes == PRESENT)
    );
    assert!(
        !batches[0]
            .windows(b"old.txt".len())
            .any(|bytes| bytes == b"old.txt")
    );
}

#[test]
fn spec_restore_001_changed() {
    let store = StoreView::new("path", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["path"]);
    {
        let mut head = store.head.lock().unwrap();
        head.revision = 2;
        head.tree.insert("path".into(), stored(MISSING, 2));
    }
    assert_eq!(search(&start(&store, &journal), MISSING).unwrap(), ["path"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);

    let store = StoreView::new("path", &vec![b'a'; CHUNK_BYTES]);
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Workspace::open(store.clone(), journal.clone(), "alice".into()).unwrap();
    let Entry::File { blob: head, .. } = workspace.view().get("path").unwrap().unwrap() else {
        panic!("expected stored file");
    };
    let valid = chunks_blob(vec![head.clone(), local_blob(PRESENT.to_vec())]).unwrap();
    workspace
        .edit(|tree| {
            tree.insert(
                "path".into(),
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
        ["path"]
    );
    let forged = chunks_blob(vec![
        head,
        Blob::Local {
            data: Arc::from(MISSING),
            digest: digest(PRESENT),
        },
    ])
    .unwrap();
    assert_eq!(forged.digest(), valid.digest());
    journal
        .pending
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .local
        .insert(
            "path".into(),
            Entry::File {
                blob: forged,
                executable: false,
            },
        );
    assert_eq!(search(&start(&store, &journal), MISSING), Err(Fault::Io));
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
}

#[test]
fn spec_restore_001_corrupt() {
    let store = StoreView::new("path", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["path"]);
    let good = journal.index.batches.lock().unwrap()[0].clone();
    let mut short = good.clone();
    short.pop();
    let mut oversized = good.clone();
    oversized[1 + DIGEST_BYTES..1 + DIGEST_BYTES + SIZE_BYTES].fill(u8::MAX);

    for malformed in [
        vec![VERSION + 1, 0],
        short,
        oversized,
        vec![VERSION; MAX_SEARCH_BATCH + 1],
    ] {
        *journal.index.batches.lock().unwrap() = vec![good.clone(), malformed];
        let before = store.reads.load(Ordering::Relaxed);
        assert!(
            search(&start(&store, &journal), MISSING)
                .unwrap()
                .is_empty()
        );
        assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
    }
    *journal.index.batches.lock().unwrap() = vec![good];
    journal.index.visit_failed.store(true, Ordering::Relaxed);
    let before = store.reads.load(Ordering::Relaxed);
    assert!(
        search(&start(&store, &journal), MISSING)
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
}

#[test]
fn spec_restore_001_bounded() {
    let index = Index::default();
    let cache = SearchCache::restore(Some(&index));
    let size = MAX_WHOLE_BYTES as u64;
    let entries = MAX_SEARCH_BATCH / Builder::bytes_for(size) + 2;
    {
        let mut summaries = cache.summaries.lock().unwrap();
        summaries.max_entries = entries;
    }
    for sequence in 0..=entries {
        let content = Content {
            digest: digest(&sequence.to_le_bytes()),
            size,
            chunked: false,
        };
        cache.summarize(content, Builder::new(size).finish());
        cache.summarize(content, Builder::new(size).finish());
    }
    let index = Checked {
        cache: &cache,
        index,
    };
    cache.flush(Some(&index), || Ok(())).unwrap();
    cache.flush(Some(&index), || Ok(())).unwrap();
    let batches = index.index.batches.lock().unwrap();
    assert_eq!(batches.len(), 2);
    assert!(batches.iter().all(|batch| batch.len() <= MAX_SEARCH_BATCH));
    let mut restored = Summaries::default();
    for batch in batches.iter() {
        restore_batch(&mut restored, batch).unwrap();
    }
    let expected = (1..=entries).map(|sequence| digest(&sequence.to_le_bytes()));
    assert!(
        restored
            .order
            .iter()
            .map(|content| content.digest)
            .eq(expected)
    );
}

struct Checked<'a> {
    cache: &'a SearchCache,
    index: Index,
}

impl SearchIndex for Checked<'_> {
    fn visit(&self, receiver: &mut dyn FnMut(&[u8])) -> io::Result<()> {
        self.index.visit(receiver)
    }

    fn append(&self, payload: &[u8]) -> io::Result<()> {
        assert!(self.cache.summaries.try_lock().is_ok());
        self.cache.flush(Some(self), || Ok(())).unwrap();
        self.index.append(payload)
    }
}

#[test]
fn disconnected_output_stops_index_flush() {
    let store = StoreView::new("stored", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    let workspace = Workspace::open(store, journal.clone(), "alice".into()).unwrap();
    let size = 1024 * 1024;
    let files = MAX_SEARCH_BATCH / (KEY_BYTES + Builder::bytes_for(size as u64)) + 1;
    workspace
        .edit(|tree| {
            for file in 0..files {
                tree.insert(
                    format!("local-{file}"),
                    Entry::File {
                        blob: local_blob(vec![file as u8; size]),
                        executable: false,
                    },
                );
            }
            Ok(())
        })
        .unwrap();
    let coordinator = start_workspace(workspace);
    let disconnected = Arc::new(AtomicBool::new(false));
    *journal.index.disconnect_next.lock().unwrap() = Some(disconnected.clone());
    let mut output = DisconnectOnAppend(disconnected);
    assert_eq!(
        coordinator
            .connect()
            .unwrap()
            .direct(&request(MISSING), &mut output),
        Err(Fault::Disconnected)
    );
    assert_eq!(journal.index.batches.lock().unwrap().len(), 1);

    assert!(search(&coordinator, MISSING).unwrap().is_empty());
    assert_eq!(journal.index.batches.lock().unwrap().len(), 2);
}

struct DisconnectOnAppend(Arc<AtomicBool>);

impl Output for DisconnectOnAppend {
    fn emit(&mut self, _: Item<'_>) -> Result<(), Fault> {
        panic!("unexpected match");
    }

    fn check(&mut self) -> Result<(), Fault> {
        if self.0.load(Ordering::Relaxed) {
            return Err(Fault::Disconnected);
        }
        Ok(())
    }
}
