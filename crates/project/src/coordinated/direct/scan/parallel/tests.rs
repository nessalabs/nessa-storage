use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::mpsc::{channel, sync_channel};
use std::sync::{Arc, Condvar, Mutex};

use crate::{
    Entry, Journal, Pending, Publish, Snapshot, Span, Store, Tree, Workspace, digest, local_blob,
};

use super::super::{DirectRequest, Item, SearchCache};
use super::*;

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
    Started(u64),
    Finished(u64),
    Canceled,
}

struct GatedStore {
    snapshot: Snapshot,
    events: Sender<Event>,
    dependent: Option<(u64, u64)>,
    released: Mutex<BTreeMap<u64, bool>>,
    gate: Condvar,
}

impl Store for GatedStore {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(self.snapshot.clone())
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        Ok((revision == self.snapshot.revision).then(|| self.snapshot.clone()))
    }

    fn publish(&self, _: &Snapshot) -> io::Result<Publish> {
        panic!("unexpected publish")
    }

    fn independent_reads(&self, left: Span, right: Span) -> bool {
        self.dependent != Some((left.offset, right.offset))
            && self.dependent != Some((right.offset, left.offset))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.events.send(Event::Started(span.offset)).unwrap();
        let (release, _) = self
            .gate
            .wait_timeout_while(self.released.lock().unwrap(), LIMIT, |release| {
                !release.contains_key(&span.offset)
            })
            .unwrap();
        let success = release[&span.offset];
        self.events.send(Event::Finished(span.offset)).unwrap();
        if success {
            Ok(Arc::from(body(span.offset)))
        } else {
            Err(io::ErrorKind::InvalidData.into())
        }
    }
}

struct TestJournal;

impl Journal for TestJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        Ok(None)
    }

    fn save(&self, _: &Pending) -> io::Result<()> {
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        Ok(())
    }
}

struct Fixture {
    cache: SearchCache,
    events: Receiver<Event>,
    store: Arc<GatedStore>,
    workspace: Workspace,
}

impl Fixture {
    fn new(entries: &[(&str, u64)]) -> Self {
        Self::with_dependent_reads(entries, None)
    }

    fn with_dependent_reads(entries: &[(&str, u64)], dependent: Option<(u64, u64)>) -> Self {
        let (send, events) = channel();
        let tree: Tree = entries
            .iter()
            .map(|&(path, offset)| {
                let data = body(offset);
                let span = Span {
                    revision: 1,
                    offset,
                    size: data.len() as u64,
                    digest: digest(data),
                };
                (path.into(), file(Blob::Stored(span)))
            })
            .collect();
        let store = Arc::new(GatedStore {
            snapshot: Snapshot {
                author: "alice".into(),
                revision: 1,
                tree,
            },
            events: send,
            dependent,
            released: Mutex::default(),
            gate: Condvar::new(),
        });
        let workspace =
            Workspace::open(store.clone(), Arc::new(TestJournal), "alice".into()).unwrap();
        Self {
            cache: SearchCache::default(),
            events,
            store,
            workspace,
        }
    }

    fn expect_started(&self, expected: &[u64]) {
        let observed: BTreeSet<_> = expected
            .iter()
            .map(|_| match self.event() {
                Event::Started(offset) => offset,
                other => panic!("unexpected event {other:?}"),
            })
            .collect();
        assert_eq!(observed, expected.iter().copied().collect());
    }

    fn event(&self) -> Event {
        self.events.recv_timeout(LIMIT).unwrap()
    }

    fn release(&self, offset: u64, success: bool) {
        self.store.released.lock().unwrap().insert(offset, success);
        self.store.gate.notify_all();
    }
}

fn file(blob: Blob) -> Entry {
    Entry::File {
        blob,
        executable: false,
    }
}

fn body(offset: u64) -> &'static [u8] {
    match offset {
        10 => b"hit one",
        20 => b"hit two",
        30 => b"hit three",
        40 => b"hit four",
        _ => panic!("unexpected offset"),
    }
}

fn request(paths: &[&str]) -> DirectRequest {
    DirectRequest::Search {
        needle: b"hit".to_vec(),
        paths: paths.iter().map(|path| (*path).into()).collect(),
    }
}

#[derive(Default)]
struct Recorder {
    matches: Vec<String>,
}

impl Output for Recorder {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
        let Item::Match(path) = item else {
            panic!("unexpected item {item:?}");
        };
        self.matches.push(path.into());
        Ok(())
    }
}

fn search(
    workspace: &Workspace,
    cache: &SearchCache,
    view: &ProjectView,
    paths: &[&str],
    output: &mut dyn Output,
) -> Result<(), Fault> {
    super::super::run(view, workspace, cache, &request(paths), output)
}

#[test]
fn spec_verify_001_overlap() {
    let fixture = Fixture::new(&[("a", 10), ("aa", 10), ("b", 20), ("c", 30), ("d", 40)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            let mut output = Recorder::default();
            search(
                workspace,
                cache,
                &view,
                &["d", "b", "c", "aa", "a"],
                &mut output,
            )
            .unwrap();
            output.matches
        });
        fixture.expect_started(&[10, 20, 30]);
        assert!(cache.parallel_scan.load(Ordering::Acquire));
        assert!(fixture.events.try_recv().is_err());
        for offset in [10, 20, 30] {
            fixture.release(offset, true);
        }
        let finished: BTreeSet<_> = (0..3)
            .map(|_| match fixture.event() {
                Event::Finished(offset) => offset,
                other => panic!("unexpected event {other:?}"),
            })
            .collect();
        assert_eq!(finished, BTreeSet::from([10, 20, 30]));
        fixture.expect_started(&[40]);
        fixture.release(40, true);
        assert_eq!(scan.join().unwrap(), ["a", "aa", "b", "c", "d"]);
        assert_eq!(fixture.event(), Event::Finished(40));
        assert!(fixture.events.try_recv().is_err());
        assert!(!cache.parallel_scan.load(Ordering::Acquire));
    });
}

#[test]
fn concurrent_search_uses_the_owner_while_helpers_are_busy() {
    let fixture = Fixture::new(&[("a", 10), ("b", 20), ("c", 30), ("d", 40)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    thread::scope(|scope| {
        let first = scope.spawn(|| {
            let mut output = Recorder::default();
            search(workspace, cache, &view, &["a", "b"], &mut output).unwrap();
            output.matches
        });
        fixture.expect_started(&[10, 20]);
        let second = scope.spawn(|| {
            let mut output = Recorder::default();
            search(workspace, cache, &view, &["c", "d"], &mut output).unwrap();
            output.matches
        });
        for offset in [30, 40] {
            fixture.expect_started(&[offset]);
            fixture.release(offset, true);
            assert_eq!(fixture.event(), Event::Finished(offset));
        }
        assert_eq!(second.join().unwrap(), ["c", "d"]);
        assert!(cache.parallel_scan.load(Ordering::Acquire));
        fixture.release(10, true);
        fixture.release(20, true);
        assert_eq!(first.join().unwrap(), ["a", "b"]);
        assert!(!cache.parallel_scan.load(Ordering::Acquire));
    });
}

#[test]
fn pending_content_does_not_exempt_a_local_alias_from_validation() {
    let fixture = Fixture::new(&[("a", 10)]);
    fixture.release(10, true);
    let published = Arc::new(fixture.store.snapshot.tree.clone());
    let mut combined = (*published).clone();
    combined.insert(
        "b".into(),
        file(Blob::Local {
            digest: digest(body(10)),
            data: Arc::from(&b"bad one"[..]),
        }),
    );
    let selected = ProjectView::new(None, published, Arc::new(combined));
    let mut output = Recorder::default();
    assert_eq!(
        search(
            &fixture.workspace,
            &fixture.cache,
            &selected,
            &[],
            &mut output
        ),
        Err(Fault::Io)
    );
    assert_eq!(output.matches, ["a"]);
    assert_eq!(fixture.event(), Event::Started(10));
    assert_eq!(fixture.event(), Event::Finished(10));
    assert!(fixture.events.try_recv().is_err());
}

#[test]
fn spec_verify_001_order() {
    let fixture = Fixture::new(&[("a", 10), ("b", 20), ("c", 30)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    let (matches, received) = channel();
    struct Stream(Sender<String>);
    impl Output for Stream {
        fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
            let Item::Match(path) = item else {
                panic!("unexpected item {item:?}");
            };
            self.0.send(path.into()).unwrap();
            Ok(())
        }
    }

    thread::scope(|scope| {
        let scan = scope.spawn(|| search(workspace, cache, &view, &[], &mut Stream(matches)));
        fixture.expect_started(&[10, 20, 30]);
        for offset in [30, 20] {
            fixture.release(offset, true);
            assert_eq!(fixture.event(), Event::Finished(offset));
        }
        assert!(received.try_recv().is_err());
        fixture.release(10, true);
        assert_eq!(scan.join().unwrap(), Ok(()));
        assert_eq!(received.try_iter().collect::<Vec<_>>(), ["a", "b", "c"]);
    });
}

#[test]
fn spec_verify_001_failure() {
    let fixture = Fixture::new(&[("a", 10), ("b", 20), ("c", 30), ("d", 40)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            let mut output = Recorder::default();
            let result = search(workspace, cache, &view, &[], &mut output);
            (result, output.matches)
        });
        fixture.expect_started(&[10, 20, 30]);
        fixture.release(10, false);
        assert_eq!(fixture.event(), Event::Finished(10));
        fixture.release(30, true);
        assert_eq!(fixture.event(), Event::Finished(30));
        fixture.release(20, true);
        assert_eq!(scan.join().unwrap(), (Err(Fault::Io), Vec::<String>::new()));
        assert_eq!(fixture.event(), Event::Finished(20));
        assert!(fixture.events.try_recv().is_err());
        assert!(!cache.parallel_scan.load(Ordering::Acquire));
    });
}

#[test]
fn spec_verify_001_cancel() {
    let fixture = Fixture::new(&[("a", 10), ("b", 20), ("c", 30), ("d", 40)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    let canceled = AtomicBool::default();
    struct Cancel<'a> {
        canceled: &'a AtomicBool,
        events: Sender<Event>,
    }
    impl Output for Cancel<'_> {
        fn check(&mut self) -> Result<(), Fault> {
            if self.canceled.load(Ordering::Acquire) {
                self.events.send(Event::Canceled).unwrap();
                Err(Fault::Disconnected)
            } else {
                Ok(())
            }
        }

        fn emit(&mut self, item: Item<'_>) -> Result<(), Fault> {
            panic!("unexpected item {item:?}")
        }
    }

    let (finished, scanned) = sync_channel(1);
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            let mut output = Cancel {
                canceled: &canceled,
                events: fixture.store.events.clone(),
            };
            let result = search(workspace, cache, &view, &[], &mut output);
            finished.send(result).unwrap();
        });
        fixture.expect_started(&[10, 20, 30]);
        canceled.store(true, Ordering::Release);
        assert_eq!(fixture.event(), Event::Canceled);
        assert!(scanned.try_recv().is_err());
        for offset in [10, 20, 30] {
            fixture.release(offset, true);
        }
        assert_eq!(
            scanned.recv_timeout(LIMIT).unwrap(),
            Err(Fault::Disconnected)
        );
        scan.join().unwrap();
        let finished: BTreeSet<_> = fixture
            .events
            .try_iter()
            .map(|event| match event {
                Event::Finished(offset) => offset,
                other => panic!("unexpected event {other:?}"),
            })
            .collect();
        assert_eq!(finished, BTreeSet::from([10, 20, 30]));
        assert!(!cache.parallel_scan.load(Ordering::Acquire));
    });
}

#[test]
fn spec_verify_001_change() {
    let fixture = Fixture::new(&[("a", 10), ("b", 20)]);
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let selected = workspace.view();
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            let mut output = Recorder::default();
            search(workspace, cache, &selected, &[], &mut output).unwrap();
            output.matches
        });
        fixture.expect_started(&[10, 20]);
        workspace
            .edit(|tree| {
                let old = tree.remove("b").unwrap();
                tree.insert("c".into(), old);
                tree.insert("a".into(), file(local_blob(b"misses".to_vec())));
                Ok(())
            })
            .unwrap();
        fixture.release(10, true);
        fixture.release(20, true);
        assert_eq!(scan.join().unwrap(), ["a", "b"]);
    });
    let mut output = Recorder::default();
    search(workspace, cache, &workspace.view(), &[], &mut output).unwrap();
    assert_eq!(output.matches, ["c"]);
}

#[test]
fn spec_verify_001_locality() {
    let fixture = Fixture::with_dependent_reads(
        &[("a", 10), ("b", 20), ("c", 30), ("d", 40)],
        Some((10, 30)),
    );
    let (workspace, cache) = (&fixture.workspace, &fixture.cache);
    let view = workspace.view();
    thread::scope(|scope| {
        let scan = scope.spawn(|| {
            let mut output = Recorder::default();
            search(workspace, cache, &view, &[], &mut output).unwrap();
            output.matches
        });
        fixture.expect_started(&[10, 20]);
        fixture.release(20, true);
        assert_eq!(fixture.event(), Event::Finished(20));
        assert!(fixture.events.try_recv().is_err());
        fixture.release(10, true);
        assert_eq!(fixture.event(), Event::Finished(10));
        fixture.expect_started(&[30, 40]);
        fixture.release(30, true);
        fixture.release(40, true);
        assert_eq!(scan.join().unwrap(), ["a", "b", "c", "d"]);
    });
}
