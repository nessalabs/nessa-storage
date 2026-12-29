use crate::{IndexPublish, ProjectIndex, ProjectRoot};

use super::*;

struct CountedIndex {
    tree: Tree,
    scans: AtomicUsize,
}

impl ProjectIndex for CountedIndex {
    fn revision(&self) -> u64 {
        1
    }
    fn author(&self) -> &str {
        "alice"
    }
    fn fingerprint(&self) -> [u8; 32] {
        [0; 32]
    }
    fn len(&self) -> usize {
        self.tree.len()
    }
    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        Ok(self.tree.get(path).cloned())
    }
    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        self.scans.fetch_add(1, Ordering::Relaxed);
        Ok(self
            .tree
            .range(start.to_owned()..)
            .take(limit)
            .map(|(path, entry)| (path.clone(), entry.clone()))
            .collect())
    }
    fn publish(&self, _: &Tree, _: &Snapshot) -> io::Result<IndexPublish> {
        panic!("unexpected publish")
    }
    fn matches(&self, _: &Tree, _: &Snapshot, _: &ProjectRoot) -> io::Result<bool> {
        panic!("unexpected comparison")
    }
}

fn paged(tree: Tree) -> (ProjectView, Arc<CountedIndex>) {
    let index = Arc::new(CountedIndex {
        tree,
        scans: AtomicUsize::new(0),
    });
    (
        ProjectView::new(Some(index.clone()), Arc::default(), Arc::default()),
        index,
    )
}

fn entries(fixture: &Fixture, prefix: &str, count: usize) -> Tree {
    (0..count)
        .map(|number| {
            let bytes = format!("alpha source {number}");
            (
                format!("{prefix}item-{number:03}"),
                file(fixture.store.blob(number as u64 * 40, bytes.as_bytes())),
            )
        })
        .collect()
}

#[test]
fn spec_rollup_001_novel() {
    let fixture = Fixture::new();
    let count = WINDOW + 16;
    let (view, index) = paged(entries(&fixture, "", count));
    assert!(fixture.search(&view, b"train", &[]).unwrap().is_empty());
    assert_eq!(index.scans.load(Ordering::Relaxed), 3);
    assert_eq!(fixture.store.reads(), count);
    assert!(fixture.search(&view, b"novel", &[]).unwrap().is_empty());
    assert_eq!(index.scans.load(Ordering::Relaxed), 3);
    assert_eq!(fixture.store.reads(), count);
}

#[test]
fn spec_rollup_001_mixed() {
    let fixture = Fixture::new();
    let mut tree = entries(&fixture, "", WINDOW + 16);
    tree.insert(
        "item-260".into(),
        file(fixture.store.blob(260 * 40, b"left needle")),
    );
    tree.insert(
        "item-269".into(),
        file(fixture.store.blob(269 * 40, b"right needle")),
    );
    let (view, index) = paged(tree);
    assert!(fixture.search(&view, b"train", &[]).unwrap().is_empty());
    let reads = fixture.store.reads();
    let scans = index.scans.load(Ordering::Relaxed);
    assert_eq!(
        fixture.search(&view, b"needle", &[]).unwrap(),
        ["item-260", "item-269"]
    );
    assert_eq!(index.scans.load(Ordering::Relaxed) - scans, 2);
    assert_eq!(fixture.store.reads() - reads, 2);
}

#[test]
fn spec_rollup_001_indexed() {
    let fixture = Fixture::new();
    let mut tree = Tree::new();
    for number in 0..16 {
        let text = format!("alpha source {number}");
        let blob = fixture.store.blob(number * 40, text.as_bytes());
        let content = Content::new(&blob).unwrap();
        let mut builder = fixture.cache.slices.builder(content).unwrap();
        builder.extend(text.as_bytes());
        fixture.cache.slices.insert(content, builder.finish());
        tree.insert(format!("item-{number:03}"), file(blob));
    }
    let (view, index) = paged(tree);
    assert!(fixture.search(&view, b"train", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 0);
    assert_eq!(index.scans.load(Ordering::Relaxed), 2);
    assert!(fixture.search(&view, b"zzz", &[]).unwrap().is_empty());
    assert_eq!(fixture.store.reads(), 0);
    assert_eq!(index.scans.load(Ordering::Relaxed), 2);
    assert_eq!(
        fixture.search(&view, b"source 12", &[]).unwrap(),
        ["item-012"]
    );
}

#[test]
fn spec_rollup_002_changes() {
    let fixture = Fixture::new();
    let (old, index) = paged(entries(&fixture, "", 16));
    assert!(fixture.search(&old, b"train", &[]).unwrap().is_empty());
    let base = Arc::new(Tree::from([(
        "item-005".into(),
        index.tree["item-005"].clone(),
    )]));
    let projected = Arc::new(Tree::from([("item-005".into(), local(b"added needle"))]));
    let changed = ProjectView::new(Some(index), base, projected);
    assert_eq!(
        fixture.search(&changed, b"needle", &[]).unwrap(),
        ["item-005"]
    );
    assert!(fixture.search(&old, b"needle", &[]).unwrap().is_empty());
}

#[test]
fn spec_rollup_002_scopes() {
    let fixture = Fixture::new();
    let mut tree = entries(&fixture, "a/", 16);
    tree.extend([
        ("a".into(), Entry::Directory),
        ("b".into(), Entry::Directory),
        ("b/target".into(), local(b"needle")),
    ]);
    let (view, index) = paged(tree);
    assert!(fixture.search(&view, b"train", &["a"]).unwrap().is_empty());
    let scans = index.scans.load(Ordering::Relaxed);
    assert!(fixture.search(&view, b"needle", &["a"]).unwrap().is_empty());
    assert_eq!(index.scans.load(Ordering::Relaxed), scans);
    assert_eq!(
        fixture
            .search(&view, b"needle", &["b", "a", "b/target"])
            .unwrap(),
        ["b/target"]
    );
    assert_eq!(fixture.search(&view, b"needle", &[]).unwrap(), ["b/target"]);
}

#[test]
fn spec_rollup_002_cancellation() {
    let fixture = Fixture::new();
    let mut tree = entries(&fixture, "", 16);
    tree.insert("item-015".into(), local(b"needle"));
    let (view, index) = paged(tree);
    let request = search(b"train", &[]);
    let mut output = Disconnected(12);
    assert_eq!(
        run(
            &view,
            &fixture.workspace,
            &fixture.cache,
            &request,
            &mut output
        ),
        Err(Fault::Disconnected)
    );
    assert!(fixture.store.reads() > 0);
    assert_eq!(index.scans.load(Ordering::Relaxed), 2);
    assert_eq!(fixture.search(&view, b"needle", &[]).unwrap(), ["item-015"]);
    assert_eq!(index.scans.load(Ordering::Relaxed), 4);
}
