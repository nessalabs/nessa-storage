mod cost;
#[path = "groups/scenarios.rs"]
mod group_scenarios;
mod index;
mod selective;

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::coordinated::Kind;
use crate::{
    Journal, Pending, Publish, ReadMode, Snapshot, Span, Store, Tree, chunks_blob, local_blob,
};

use super::cache::{DECISIONS, RECENT_DECISIONS};
use super::*;

type Estimate = (Span, Vec<Span>, bool);

#[derive(Default)]
struct MemoryStore {
    data: Mutex<HashMap<u64, Arc<[u8]>>>,
    reads: AtomicUsize,
    exact: Mutex<Vec<Span>>,
    estimates: Mutex<Option<Vec<Estimate>>>,
}

impl MemoryStore {
    fn blob(&self, offset: u64, bytes: &[u8]) -> Blob {
        self.data.lock().unwrap().insert(offset, Arc::from(bytes));
        Blob::Stored(Span {
            revision: 1,
            offset,
            size: bytes.len() as u64,
            digest: digest(bytes),
        })
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

impl Store for MemoryStore {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(Snapshot::empty())
    }

    fn revision(&self, _: u64) -> io::Result<Option<Snapshot>> {
        Ok(None)
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish");
    }

    fn read_verified_batch(&self, spans: &[Span], mode: ReadMode) -> io::Result<Vec<Arc<[u8]>>> {
        if mode == ReadMode::Exact {
            self.exact.lock().unwrap().extend_from_slice(spans);
        }
        spans.iter().map(|span| self.read_verified(*span)).collect()
    }

    fn estimate_search_read(
        &self,
        span: Span,
        following: &[Span],
        complete: bool,
    ) -> Option<ReadMode> {
        self.estimates
            .lock()
            .unwrap()
            .as_mut()?
            .push((span, following.to_vec(), complete));
        if !complete {
            return None;
        }
        match following.len() {
            0 => Some(ReadMode::Exact),
            1 => None,
            _ => Some(ReadMode::Adaptive),
        }
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.data
            .lock()
            .unwrap()
            .get(&span.offset)
            .cloned()
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

#[derive(Default)]
struct MemoryJournal(Mutex<Option<Pending>>);

impl Journal for MemoryJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(self.0.lock().unwrap().clone())
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        *self.0.lock().unwrap() = Some(pending.clone());
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

struct Fixture {
    workspace: Workspace,
    store: Arc<MemoryStore>,
    cache: SearchCache,
}

impl Fixture {
    fn new() -> Self {
        let store = Arc::new(MemoryStore::default());
        let workspace = Workspace::open(
            store.clone(),
            Arc::new(MemoryJournal::default()),
            "alice".into(),
        )
        .unwrap();
        Self {
            workspace,
            store,
            cache: SearchCache::default(),
        }
    }

    fn run(&self, view: &ProjectView, request: DirectRequest) -> Result<Report, Fault> {
        request.validate()?;
        let mut output = Report::default();
        run(view, &self.workspace, &self.cache, &request, &mut output)?;
        Ok(output)
    }

    fn search(
        &self,
        view: &ProjectView,
        needle: &[u8],
        paths: &[&str],
    ) -> Result<Vec<String>, Fault> {
        Ok(self.run(view, search(needle, paths))?.matches)
    }
}

#[derive(Default)]
struct Report {
    matches: Vec<String>,
    rows: Vec<(String, Kind, u64, bool)>,
    bytes: Vec<u8>,
}

impl Output for Report {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        match item {
            Item::Listing {
                path,
                kind,
                size,
                executable,
            } => {
                self.rows.push((path.into(), kind, size, executable));
            }
            Item::Match(path) => self.matches.push(path.into()),
            Item::Bytes(bytes) => {
                assert!(bytes.len() <= MAX_IO);
                self.bytes.extend_from_slice(bytes);
            }
        }
        Ok(())
    }
}

struct Disconnected(usize);
impl Output for Disconnected {
    fn emit(&mut self, _: Item<'_>) -> Result<(), Fault> {
        panic!("unexpected result");
    }

    fn check(&mut self) -> Result<(), Fault> {
        if self.0 == 0 {
            return Err(Fault::Disconnected);
        }
        self.0 -= 1;
        Ok(())
    }
}

fn view(entries: impl IntoIterator<Item = (impl Into<String>, Entry)>) -> ProjectView {
    let tree = entries
        .into_iter()
        .map(|(path, entry)| (path.into(), entry))
        .collect();
    ProjectView::new(None, Arc::default(), Arc::new(tree))
}

fn file(blob: Blob) -> Entry {
    Entry::File {
        blob,
        executable: false,
    }
}

fn local(bytes: &[u8]) -> Entry {
    file(local_blob(bytes.to_vec()))
}

fn search(needle: &[u8], paths: &[&str]) -> DirectRequest {
    DirectRequest::Search {
        needle: needle.to_vec(),
        paths: paths.iter().map(|path| (*path).into()).collect(),
    }
}

fn list_request(path: &str) -> DirectRequest {
    DirectRequest::List { path: path.into() }
}

fn cat_request(path: &str, offset: u64, length: Option<u64>) -> DirectRequest {
    DirectRequest::Cat {
        path: path.into(),
        offset,
        length,
    }
}

#[test]
fn spec_direct_001_binary() {
    let fixture = Fixture::new();
    let view = view([
        ("a.bin", local(b"x\0\xff\x80z")),
        ("b.bin", local(b"x\0\xff\x81z")),
        ("empty", local(b"")),
    ]);
    assert_eq!(
        fixture.search(&view, b"\0\xff\x80", &[]).unwrap(),
        ["a.bin"]
    );
    assert_eq!(fixture.search(&view, b"\x81", &[]).unwrap(), ["b.bin"]);
    assert_eq!(fixture.search(&view, b"", &[]), Err(Fault::Invalid));
}

#[test]
fn spec_direct_001_boundary() {
    let fixture = Fixture::new();
    let padding = local_blob(vec![b' '; CHUNK_BYTES]);
    let mut edge = vec![b' '; CHUNK_BYTES];
    edge[CHUNK_BYTES - 5..].copy_from_slice(b"ababa");
    let mut parts = vec![padding; MAX_IO / CHUNK_BYTES - 1];
    parts.push(local_blob(edge));
    parts.push(local_blob(b"bac!".to_vec()));
    let view = view([("across", file(chunks_blob(parts).unwrap()))]);
    assert_eq!(fixture.search(&view, b"ababac", &[]).unwrap(), ["across"]);
}

#[test]
fn spec_direct_001_scope() {
    let fixture = Fixture::new();
    let mut entries: Tree = [
        ("d".into(), Entry::Directory),
        ("d/child".into(), Entry::Directory),
        ("d/child/last".into(), local(b"hit")),
        ("d!".into(), local(b"hit")),
        ("other".into(), file(fixture.store.blob(1, b"bad"))),
    ]
    .into();
    fixture.store.data.lock().unwrap().clear();
    for n in 0..WINDOW + 2 {
        entries.insert(format!("d/child/{n:04}"), local(b"miss"));
    }
    let view = view(entries);
    assert_eq!(
        fixture
            .search(&view, b"hit", &["d/child/last", "d", "d/child", "d!", "d"])
            .unwrap(),
        ["d!", "d/child/last"]
    );
    assert_eq!(
        fixture.search(&view, b"hit", &["d", "missing"]),
        Err(Fault::Missing)
    );
    assert_eq!(fixture.store.reads(), 0);
}

#[test]
fn spec_direct_001_failure() {
    let fixture = Fixture::new();
    let prefix = local_blob(vec![b'a'; CHUNK_BYTES]);
    let tail = fixture.store.blob(1, b"ok");
    fixture
        .store
        .data
        .lock()
        .unwrap()
        .insert(1, Arc::from(&b"!!"[..]));
    let mut parts = vec![prefix; MAX_IO / CHUNK_BYTES];
    parts.push(tail);
    let view = view([("corrupt", file(chunks_blob(parts).unwrap()))]);

    let mut output = Report::default();
    let request = search(b"aaa", &[]);
    assert_eq!(
        run(
            &view,
            &fixture.workspace,
            &fixture.cache,
            &request,
            &mut output
        ),
        Err(Fault::Io)
    );
    assert!(output.matches.is_empty());
    assert_eq!(fixture.store.reads(), 1);

    fixture.store.blob(1, b"ok");
    assert_eq!(fixture.search(&view, b"aaa", &[]).unwrap(), ["corrupt"]);
    assert_eq!(fixture.store.reads(), 2);

    assert_eq!(
        run(
            &view,
            &fixture.workspace,
            &fixture.cache,
            &search(b"aaok", &[]),
            &mut Disconnected(3)
        ),
        Err(Fault::Disconnected)
    );
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_direct_001_mutation() {
    let fixture = Fixture::new();
    fixture
        .workspace
        .edit(|tree| {
            tree.insert("a".into(), local(b"hit"));
            tree.insert("b".into(), local(b"hit"));
            Ok(())
        })
        .unwrap();
    let selected = fixture.workspace.view();

    struct Rename<'a> {
        workspace: &'a Workspace,
        output: Report,
    }
    impl Output for Rename<'_> {
        fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
            if item == Item::Match("a") {
                self.workspace.edit(|tree| {
                    let old = tree.remove("b").unwrap();
                    tree.insert("c".into(), old);
                    Ok(())
                })?;
            }
            self.output.emit(item)
        }
    }

    let mut output = Rename {
        workspace: &fixture.workspace,
        output: Report::default(),
    };
    run(
        &selected,
        &fixture.workspace,
        &fixture.cache,
        &search(b"hit", &[]),
        &mut output,
    )
    .unwrap();
    assert_eq!(output.output.matches, ["a", "b"]);
    assert_eq!(
        fixture
            .search(&fixture.workspace.view(), b"hit", &[])
            .unwrap(),
        ["a", "c"]
    );
}

#[test]
fn spec_direct_002_reuse() {
    let fixture = Fixture::new();
    let blob = fixture.store.blob(1, b"hit mis iss");
    let original = view([("original", file(blob.clone()))]);
    assert_eq!(
        fixture.search(&original, b"hit", &[]).unwrap(),
        ["original"]
    );
    assert_eq!(
        fixture.search(&original, b"miss", &[]).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(fixture.store.reads(), 2);

    let changed = view([
        ("move", file(blob)),
        ("unrelated", local(b"unrelated edit")),
    ]);
    assert_eq!(fixture.search(&changed, b"hit", &[]).unwrap(), ["move"]);
    assert_eq!(
        fixture.search(&changed, b"miss", &[]).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(fixture.store.reads(), 2);
}

#[test]
fn spec_direct_002_change() {
    let fixture = Fixture::new();
    let original = view([("path", file(fixture.store.blob(1, b"hit")))]);
    let changed = view([("path", file(fixture.store.blob(2, b"bit")))]);
    assert_eq!(fixture.search(&original, b"hit", &[]).unwrap(), ["path"]);
    assert_eq!(
        fixture.search(&changed, b"hit", &[]).unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(fixture.store.reads(), 2);

    let head = local_blob(vec![b'a'; CHUNK_BYTES]);
    let valid = chunks_blob(vec![head.clone(), local_blob(b"hit".to_vec())]).unwrap();
    let forged = Blob::Chunks {
        parts: vec![head, local_blob(b"bit".to_vec())].into(),
        digest: valid.digest(),
        size: valid.size(),
    };
    assert_eq!(
        fixture
            .search(&view([("valid", file(valid))]), b"hit", &[])
            .unwrap(),
        ["valid"]
    );
    assert_eq!(
        fixture.search(&view([("forged", file(forged))]), b"hit", &[]),
        Err(Fault::Io)
    );

    let invalid_leaf = Blob::Local {
        data: Arc::from(&b"bit"[..]),
        digest: digest(b"hit"),
    };
    assert_eq!(
        fixture.search(&view([("invalid", file(invalid_leaf))]), b"hit", &[]),
        Err(Fault::Io)
    );

    let bad_empty = Blob::Local {
        data: Arc::from([]),
        digest: digest(b"hit"),
    };
    assert_eq!(
        fixture.search(&view([("bad-empty", file(bad_empty))]), b"hit", &[]),
        Err(Fault::Io)
    );
}

#[test]
fn spec_direct_002_eviction() {
    let fixture = Fixture::new();
    let view = view([("path", file(fixture.store.blob(1, b"hit")))]);
    for needle in [b"hit", b"one", b"two", b"hit"] {
        fixture.search(&view, needle, &[]).unwrap();
    }
    assert_eq!(fixture.store.reads(), 2);

    let id = fixture.cache.query(b"bounded");
    let content = |index: usize| Content::new(&local_blob(index.to_le_bytes().to_vec())).unwrap();
    for index in 0..=DECISIONS {
        fixture.cache.insert(&id, content(index), true);
    }
    assert_eq!(fixture.cache.get(&id, &content(0)), Some(true));
    assert_eq!(
        fixture
            .cache
            .get(&id, &content(DECISIONS - RECENT_DECISIONS)),
        None
    );
    assert_eq!(fixture.cache.get(&id, &content(DECISIONS)), Some(true));

    let mut hits = 0;
    for index in 0..=DECISIONS {
        let content = content(index);
        if fixture.cache.get(&id, &content).is_some() {
            hits += 1;
        } else {
            fixture.cache.insert(&id, content, true);
        }
    }
    assert_eq!(hits, DECISIONS - RECENT_DECISIONS);
}

#[test]
fn spec_direct_003_list() {
    let fixture = Fixture::new();
    let mut entries = Tree::from([
        ("folder".into(), Entry::Directory),
        ("top".into(), local(b"x")),
    ]);
    for n in 0..WINDOW + 2 {
        entries.insert(
            format!("folder/{n:04}"),
            Entry::File {
                blob: local_blob(b"xy".to_vec()),
                executable: true,
            },
        );
    }
    let view = view(entries);
    assert_eq!(
        fixture.run(&view, list_request("")).unwrap().rows,
        [
            ("folder".into(), Kind::Directory, 0, true),
            ("top".into(), Kind::File, 1, false),
        ]
    );
    let rows = fixture.run(&view, list_request("folder")).unwrap().rows;
    assert_eq!(rows.len(), WINDOW + 2);
    for (n, (path, kind, size, executable)) in rows.into_iter().enumerate() {
        assert_eq!(
            (path, kind, size, executable),
            (format!("folder/{n:04}"), Kind::File, 2, true)
        );
    }
    assert_eq!(fixture.store.reads(), 0);
}

#[test]
fn spec_direct_003_range() {
    let fixture = Fixture::new();
    let prefix = fixture.store.blob(1, &vec![0xff; CHUNK_BYTES]);
    let tail = fixture.store.blob(CHUNK_BYTES as u64 + 1, b"\0bc");
    let large = vec![b'z'; MAX_IO + 1];
    let view = view([
        ("chunked", file(chunks_blob(vec![prefix, tail]).unwrap())),
        ("whole", local(&large)),
    ]);
    let offset = CHUNK_BYTES as u64 - 1;
    assert_eq!(
        fixture
            .run(&view, cat_request("chunked", offset, Some(3)))
            .unwrap()
            .bytes,
        b"\xff\0b"
    );
    assert_eq!(
        fixture
            .run(&view, cat_request("chunked", offset, None))
            .unwrap()
            .bytes,
        b"\xff\0bc"
    );
    assert!(
        fixture
            .run(&view, cat_request("chunked", u64::MAX, None))
            .unwrap()
            .bytes
            .is_empty()
    );
    assert_eq!(
        fixture
            .run(&view, cat_request("whole", 0, None))
            .unwrap()
            .bytes,
        large
    );
}

#[test]
fn spec_direct_003_refusal() {
    let fixture = Fixture::new();
    let bad_empty = file(Blob::Stored(Span {
        revision: 1,
        offset: 0,
        size: 0,
        digest: digest(b"x"),
    }));
    let view = view([
        ("dir", Entry::Directory),
        ("file", file(fixture.store.blob(1, b"x"))),
        ("bad-empty", bad_empty),
    ]);
    for (request, fault) in [
        (list_request("/dir"), Fault::Invalid),
        (list_request("missing"), Fault::Missing),
        (list_request("file"), Fault::NotDirectory),
        (cat_request("dir", 0, None), Fault::IsDirectory),
        (cat_request("missing", 0, None), Fault::Missing),
        (cat_request("file", u64::MAX, Some(1)), Fault::Invalid),
        (cat_request("bad-empty", 0, None), Fault::Io),
    ] {
        assert_eq!(fixture.run(&view, request).err(), Some(fault));
    }
    assert_eq!(fixture.store.reads(), 0);
}
