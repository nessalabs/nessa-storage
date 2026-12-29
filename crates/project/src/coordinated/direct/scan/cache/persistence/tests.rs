mod exact;
mod ingestion;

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

use super::super::super::summary::Probes;
use super::super::SummaryCheck;
use super::*;

const PRESENT: &[u8] = b"present";
const MISSING: &[u8] = b"qqqqqqq";

#[derive(Default)]
struct Index {
    batches: Mutex<Vec<Vec<u8>>>,
    visit_failed: AtomicBool,
    append_failed: AtomicBool,
    append_attempts: AtomicUsize,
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
        self.append_attempts.fetch_add(1, Ordering::Relaxed);
        if self.append_failed.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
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
    data: BTreeMap<u64, Arc<[u8]>>,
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
            data: BTreeMap::from([(0, Arc::from(data))]),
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
        self.data
            .get(&span.offset)
            .cloned()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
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
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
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
    let entries = (MAX_SEARCH_BATCH - 1) / (ROW_BYTES + Summary::packed_bytes_for(size)) + 1;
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
        restore_batch(
            &mut restored,
            &mut slices::Index::default(),
            &mut Decisions::default(),
            batch,
        )
        .unwrap();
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
        assert_eq!(self.cache.slices.generation(), 0);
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
    let files = (MAX_SEARCH_BATCH - 1) / (ROW_BYTES + Summary::packed_bytes_for(size as u64)) + 1;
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

#[test]
fn spec_packed_001_bounds() {
    for size in [
        CHUNK_BYTES - 1,
        CHUNK_BYTES,
        CHUNK_BYTES + 1,
        MAX_FILE_BYTES,
    ] {
        let size = size as u64;
        let expanded = Builder::bytes_for(size);
        let packed = Summary::packed_bytes_for(size);
        if size <= CHUNK_BYTES as u64 {
            assert!(packed < expanded * 3 / 5);
        } else {
            assert_eq!(packed, expanded);
        }
        check_packed_bounds(size, expanded, packed);
    }
}

fn check_packed_bounds(size: u64, expanded: usize, packed: usize) {
    let index = Index::default();
    let cache = SearchCache::restore(Some(&index));
    let keys = [[1; DIGEST_BYTES], [2; DIGEST_BYTES]].map(|digest| Content {
        digest,
        size,
        chunked: true,
    });
    for content in keys {
        cache.summarize(content, Builder::new(size).finish());
    }
    cache.flush(Some(&index), || Ok(())).unwrap();
    let batches = index.batches.lock().unwrap();
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.len(), 1 + keys.len() * (ROW_BYTES + packed));

    let mut summaries = Summaries::new(expanded - 1, keys.len());
    restore_batch(
        &mut summaries,
        &mut slices::Index::default(),
        &mut Decisions::default(),
        batch,
    )
    .unwrap();
    assert!(summaries.filters.is_empty());
    assert_eq!(summaries.bytes, 0);
    let mut summaries = Summaries::new(expanded, keys.len());
    restore_batch(
        &mut summaries,
        &mut slices::Index::default(),
        &mut Decisions::default(),
        batch,
    )
    .unwrap();
    assert_eq!(summaries.bytes, expanded);
    assert_eq!(summaries.filters.len(), 1);
    assert!(summaries.filters.contains_key(&keys[1]));
}

#[test]
fn spec_packed_001_restore() {
    let index = Index::default();
    let cache = SearchCache::restore(Some(&index));
    let sizes = [
        0,
        1,
        4,
        28,
        29,
        52,
        53,
        100,
        101,
        172,
        173,
        256,
        CHUNK_BYTES,
        CHUNK_BYTES + 1,
    ];
    let mut entries = Vec::new();
    for size in sizes {
        let data: Vec<_> = (0..size).map(|byte| byte as u8).collect();
        let content = Content {
            digest: digest(&data),
            size: size as u64,
            chunked: false,
        };
        let mut builder = Builder::new(content.size);
        for chunk in data.chunks(3) {
            builder.extend(chunk);
        }
        cache.summarize(content, builder.finish());
        entries.push((content, data));
    }
    cache.flush(Some(&index), || Ok(())).unwrap();
    let mut legacy = vec![UNPACKED_VERSION];
    let content = entries[1].0;
    legacy.extend_from_slice(&content.digest);
    legacy.extend_from_slice(&content.size.to_le_bytes());
    legacy.push(0);
    legacy.resize(1 + KEY_BYTES + Builder::bytes_for(content.size), 0);
    let mut batches = index.batches.lock().unwrap();
    batches.insert(0, legacy.clone());
    batches.push(legacy.clone());
    legacy[0] = PACKED_VERSION;
    legacy.resize(1 + KEY_BYTES + Summary::packed_bytes_for(content.size), 0);
    batches.insert(0, legacy);
    drop(batches);

    let restarted = SearchCache::restore(Some(&index));
    let warm = cache.summaries.lock().unwrap();
    let mut summaries = restarted.summaries.lock().unwrap();
    for (content, data) in entries {
        let restored = &summaries.filters[&content].summary;
        assert_eq!(restored.bytes(), Builder::bytes_for(content.size));
        if content.size > CHUNK_BYTES as u64 {
            assert!(
                restored
                    .packed_words(content.size)
                    .eq(warm.filters[&content].summary.packed_words(content.size))
            );
        }
        for byte in 0..=u8::MAX {
            assert_eq!(
                restored.decision(&Probes::new(&[byte])),
                Some(data.contains(&byte))
            );
        }
        for width in 2..=data.len().min(17) {
            for needle in data.windows(width) {
                assert_eq!(restored.decision(&Probes::new(needle)), None);
            }
        }
        let mut foreign = content;
        foreign.chunked = !foreign.chunked;
        assert!(matches!(
            summaries.check(&foreign, &Probes::new(b"\0")),
            SummaryCheck::Build
        ));
    }
}

#[test]
fn spec_packed_001_malformed() {
    let store = StoreView::new("path", PRESENT);
    let journal = Arc::new(MemoryJournal::default());
    assert_eq!(search(&start(&store, &journal), PRESENT).unwrap(), ["path"]);
    let good = journal.index.batches.lock().unwrap()[0].clone();
    let mut malformed_flag = good.clone();
    malformed_flag[KEY_BYTES] = 2;
    let mut incomplete_key = good.clone();
    incomplete_key.push(0);
    let short = good[..good.len() - 1].to_vec();
    let folded = CHUNK_BYTES as u64;
    let full = folded + 1;
    let invalid_widths = [
        (folded, Summary::packed_bytes_for(folded) - 1),
        (full, Summary::packed_bytes_for(full) - 1),
        (full, Summary::packed_bytes_for(folded)),
    ]
    .map(|(size, width)| {
        let mut batch = vec![VERSION];
        batch.extend_from_slice(&[0; DIGEST_BYTES]);
        batch.extend_from_slice(&size.to_le_bytes());
        batch.push(0);
        batch.push(SUMMARY);
        batch.resize(1 + ROW_BYTES + width, 0);
        batch
    });
    for bad in [malformed_flag, incomplete_key, short]
        .into_iter()
        .chain(invalid_widths)
    {
        *journal.index.batches.lock().unwrap() = vec![good.clone(), bad];
        let before = store.reads.load(Ordering::Relaxed);
        assert_eq!(search(&start(&store, &journal), b"p").unwrap(), ["path"]);
        assert_eq!(store.reads.load(Ordering::Relaxed), before + 1);
    }
}

#[test]
fn spec_packed_001_collision() {
    let data = b"abccabdcacbbcdaddbccaaabaccbbddabdbcbddcddabcabacdbadadababadbacddaaddbbcdcbbadccccabcdbdbddbbbaccbbdbabcabaadcccdbbdccbc";
    let absent = b"cbaaa";
    let store = StoreView::new("path", data);
    store
        .head
        .lock()
        .unwrap()
        .tree
        .insert("alias".into(), stored(data, 1));
    let journal = Arc::new(MemoryJournal::default());
    let warm = start(&store, &journal);
    assert_eq!(search(&warm, b"abcca").unwrap(), ["alias", "path"]);
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    assert!(search(&warm, absent).unwrap().is_empty());
    assert_eq!(store.reads.load(Ordering::Relaxed), 1);
    drop(warm);

    let restarted = start(&store, &journal);
    assert!(search(&restarted, absent).unwrap().is_empty());
    assert_eq!(store.reads.load(Ordering::Relaxed), 2);
}

fn train(cache: &SearchCache, bytes: &[u8]) -> Content {
    let content = Content::new(&local_blob(bytes.to_vec())).unwrap();
    let mut builder = cache.slices.builder(content).unwrap();
    builder.extend(bytes);
    cache.slices.insert(content, builder.finish());
    content
}

fn excludes(cache: &SearchCache, content: Content) -> bool {
    cache.slices.excludes(&cache.slices.query(MISSING), content)
}

#[test]
fn spec_postings_001_churn() {
    let journal = Index::default();
    let cache = SearchCache {
        slices: slices::Index::new(2),
        ..SearchCache::restore(Some(&journal))
    };
    let evicted = train(&cache, b"old");
    let first = train(&cache, b"first");
    let second = train(&cache, b"second");

    let mut newer = None;
    cache
        .flush(Some(&journal), || {
            assert!(newer.is_none());
            newer = Some([train(&cache, b"third"), train(&cache, b"fourth")]);
            Ok(())
        })
        .unwrap();

    assert_eq!(journal.batches.lock().unwrap().len(), 1);
    let restored = SearchCache::restore(Some(&journal));
    assert!(!excludes(&restored, evicted));
    assert!(excludes(&restored, first));
    assert!(excludes(&restored, second));
    let [third, fourth] = newer.unwrap();
    assert!(!excludes(&restored, third));
    assert!(!excludes(&restored, fourth));

    cache.flush(Some(&journal), || Ok(())).unwrap();
    assert_eq!(journal.batches.lock().unwrap().len(), 2);
    let restored = SearchCache::restore(Some(&journal));
    assert!(excludes(&restored, third));
    assert!(excludes(&restored, fourth));
}

#[test]
fn postings_survive_a_failed_append_without_summary_admission() {
    let journal = Index::default();
    let cache = SearchCache::restore(Some(&journal));
    let content = Content::new(&local_blob(b"target".to_vec())).unwrap();
    cache.summaries.lock().unwrap().capacity = 0;
    let mut partial = cache.slices.builder(content).unwrap();
    partial.extend(b"tar");
    cache.slices.insert(content, partial.finish());
    cache
        .flush(Some(&journal), || panic!("incomplete signature appended"))
        .unwrap();
    assert!(journal.batches.lock().unwrap().is_empty());

    assert!(train(&cache, b"target") == content);
    journal.append_failed.store(true, Ordering::Relaxed);
    cache
        .flush(Some(&journal), || panic!("failed append advanced progress"))
        .unwrap();
    assert!(excludes(&cache, content));
    assert!(!excludes(&SearchCache::restore(Some(&journal)), content));

    journal.append_failed.store(false, Ordering::Relaxed);
    cache.flush(Some(&journal), || Ok(())).unwrap();
    let restored = SearchCache::restore(Some(&journal));
    assert!(restored.summaries.lock().unwrap().filters.is_empty());
    assert!(excludes(&restored, content));
    for foreign in [
        Content {
            chunked: true,
            ..content
        },
        Content {
            size: content.size + 1,
            ..content
        },
        Content {
            digest: [0; DIGEST_BYTES],
            ..content
        },
    ] {
        assert!(!excludes(&restored, foreign));
    }
}

#[test]
fn spec_postings_001_malformed() {
    let journal = Index::default();
    let cache = SearchCache::restore(Some(&journal));
    let content = train(&cache, b"abc");
    let mut builder = Builder::new(content.size);
    builder.extend(b"abc");
    cache.summarize(content, builder.finish());
    cache.flush(Some(&journal), || Ok(())).unwrap();

    let good = journal.batches.lock().unwrap()[0].clone();
    let start = 1 + ROW_BYTES + Summary::packed_bytes_for(content.size);
    let mut signature = vec![VERSION];
    signature.extend_from_slice(&good[start..]);
    let mut bad_tag = signature.clone();
    bad_tag[1 + KEY_BYTES] = 2;
    let mut bad_flags = signature.clone();
    bad_flags[KEY_BYTES] = 2;
    let mut truncated = signature.clone();
    truncated.pop();
    let mut tail = signature.clone();
    tail.push(0);
    let mut empty_bits = signature.clone();
    empty_bits[1 + ROW_BYTES..].fill(0);
    let mut too_many_for_size = empty_bits.clone();
    too_many_for_size[1 + ROW_BYTES] = 3;
    let mut too_many_for_index = signature.clone();
    too_many_for_index[1 + DIGEST_BYTES..1 + DIGEST_BYTES + SIZE_BYTES]
        .copy_from_slice(&4096u64.to_le_bytes());
    too_many_for_index[1 + ROW_BYTES..].fill(u8::MAX);
    let mut too_short_for_trigrams = signature.clone();
    too_short_for_trigrams[1 + DIGEST_BYTES..1 + DIGEST_BYTES + SIZE_BYTES]
        .copy_from_slice(&2u64.to_le_bytes());
    let mut conflicting_duplicate = empty_bits.clone();
    conflicting_duplicate[1 + ROW_BYTES] = if signature[1 + ROW_BYTES] == 1 { 2 } else { 1 };

    *journal.batches.lock().unwrap() = vec![good.clone(), signature];
    assert!(excludes(&SearchCache::restore(Some(&journal)), content));

    for malformed in [
        vec![VERSION],
        vec![VERSION; MAX_SEARCH_BATCH + 1],
        bad_tag,
        bad_flags,
        truncated,
        tail,
        empty_bits,
        too_many_for_size,
        too_many_for_index,
        too_short_for_trigrams,
        conflicting_duplicate,
    ] {
        *journal.batches.lock().unwrap() = vec![good.clone(), malformed];
        let restored = SearchCache::restore(Some(&journal));
        assert!(!excludes(&restored, content));
        assert!(restored.summaries.lock().unwrap().filters.is_empty());
    }

    *journal.batches.lock().unwrap() = vec![good];
    journal.visit_failed.store(true, Ordering::Relaxed);
    let restored = SearchCache::restore(Some(&journal));
    assert!(!excludes(&restored, content));
    assert!(restored.summaries.lock().unwrap().filters.is_empty());
}
