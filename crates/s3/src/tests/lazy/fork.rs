use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
    num::NonZeroU64,
    sync::Arc,
};

use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Entry, IndexPublish, ProjectRoot, Publish, Snapshot, Store, Tree, read_range,
};
use nessa_storage_records::encode;

use super::{
    HttpConnector, HttpConnectorFuture, HttpRequest, Request, S3Project, SharedHttpConnector,
    StoredConnector, TEST_TIMEOUT, file_bytes, index, local_file, paged_path, paged_revision,
    sparse_edit, stored_root, stored_span, transport,
};
use crate::{Fork, ProjectCacheBudget, validate_project_location};

#[derive(Clone, Debug)]
struct NamespacedStore(Vec<StoredConnector>);

impl HttpConnector for NamespacedStore {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        self.0
            .iter()
            .find(|namespace| namespace.accepts(request.uri()))
            .expect("known project namespace")
            .call(request)
    }
}

impl NamespacedStore {
    fn open(&self, fork: &Fork) -> io::Result<Arc<S3Project>> {
        let transport = transport(SharedHttpConnector::new(self.clone()), TEST_TIMEOUT);
        S3Project::open_fork_with_transport(fork, transport, ProjectCacheBudget::default())
            .map(Arc::new)
    }
}

fn fork(name: &str, base: u64) -> Fork {
    Fork::new(
        &"s3://test-bucket/test-key".parse().unwrap(),
        name,
        NonZeroU64::new(base).unwrap(),
    )
    .unwrap()
}

fn flat(revision: u64, contents: &[u8]) -> Snapshot {
    Snapshot {
        revision,
        author: "alice".into(),
        tree: Tree::from([("file".into(), local_file(contents.to_vec()))]),
    }
}

#[test]
fn spec_budget_005_inherited() {
    let (record, stored, _) = paged_revision();
    let later = encode(&flat(2, b"new parent revision")).unwrap().0;
    let parent = StoredConnector::at("test-key", BTreeMap::from([(1, record), (2, later)]));
    let fork = fork("build", 1);
    let branch = StoredConnector::at(fork.location().key(), BTreeMap::new());
    let fixture = NamespacedStore(vec![parent.clone(), branch.clone()]);
    let transport = transport(SharedHttpConnector::new(fixture), TEST_TIMEOUT);
    let candidate =
        S3Project::open_fork_with_transport(&fork, transport, "0".parse().unwrap()).unwrap();
    let project = Arc::new(candidate);
    let pinned = index(project.clone(), None);
    assert_eq!(pinned.revision(), 1);

    let path = paged_path(0);
    let entry = pinned.get(&path).unwrap().unwrap();
    assert_eq!(&entry, &stored.tree[&path]);
    let Entry::File { blob, .. } = entry else {
        panic!("expected an inherited file");
    };
    for _ in 0..2 {
        assert_eq!(read_range(&*project, &blob, 2, 4).unwrap(), b"stor");
    }

    let span = stored_span(&stored, &path);
    let payload = span.offset as usize..(span.offset + span.size) as usize;
    assert!(matches!(
        parent.storage.lock().unwrap().requests.as_slice(),
        [Request::Suffix(1), Request::Suffix(1), Request::Range(1, _), Request::Range(1, first), Request::Range(1, second)]
            if *first == payload && *second == payload
    ));
    assert!(matches!(
        branch.storage.lock().unwrap().requests.as_slice(),
        [Request::List]
    ));
}

#[test]
fn spec_fork_001_parent() {
    let (first, first_snapshot) = encode(&flat(1, b"first")).unwrap();
    let (base, base_snapshot) = encode(&flat(2, b"base")).unwrap();
    let (later, _) = encode(&flat(3, b"later")).unwrap();
    let fork = fork("build", 2);
    let parent = StoredConnector::at(
        "test-key",
        BTreeMap::from([(1, first), (2, base), (3, later)]),
    );
    let branch = StoredConnector::at(fork.location().key(), BTreeMap::new());
    let fixture = NamespacedStore(vec![parent.clone(), branch.clone()]);
    let project = fixture.open(&fork).unwrap();

    assert_eq!(project.latest().unwrap(), base_snapshot);
    assert_eq!(
        project
            .clone()
            .open_index(None)
            .unwrap()
            .unwrap()
            .revision(),
        2
    );
    assert_eq!(project.revision(1).unwrap(), Some(first_snapshot));
    let span = stored_span(&base_snapshot, "file");
    assert_eq!(&*project.read(span).unwrap(), b"base");
    assert!(matches!(
        parent.storage.lock().unwrap().requests.as_slice(),
        [
            Request::Suffix(2),
            Request::Suffix(2),
            Request::Suffix(2),
            Request::Suffix(1)
        ]
    ));
    assert!(matches!(
        branch.storage.lock().unwrap().requests.as_slice(),
        [Request::List, Request::List]
    ));
}

#[test]
fn spec_fork_001_sibling() {
    let (record, stored, original) = paged_revision();
    let (before, left_edit) = sparse_edit(&stored);
    let edited = paged_path(599);
    let untouched = paged_path(0);
    let mut right_edit = left_edit.clone();
    right_edit
        .tree
        .insert(edited.clone(), local_file(b"sibling".to_vec()));
    let mut parent_edit = left_edit.clone();
    parent_edit
        .tree
        .insert(edited.clone(), local_file(b"parent".to_vec()));
    let left = fork("left", 1);
    let right = fork("right", 1);
    let parent = StoredConnector::new(record);
    let left_store = StoredConnector::at(left.location().key(), BTreeMap::new());
    let right_store = StoredConnector::at(right.location().key(), BTreeMap::new());
    let fixture = NamespacedStore(vec![
        parent.clone(),
        left_store.clone(),
        right_store.clone(),
    ]);

    for (project, edit) in [
        (parent.project(), parent_edit),
        (fixture.open(&left).unwrap(), left_edit),
        (fixture.open(&right).unwrap(), right_edit),
    ] {
        project.claim(None).unwrap();
        let root = index(project, Some(1));
        assert!(matches!(
            root.publish(&before, &edit).unwrap(),
            IndexPublish::Created(ProjectRoot::Paged(_))
        ));
    }

    for (store, bytes) in [
        (left_store, b"edited".len()),
        (right_store, b"sibling".len()),
    ] {
        let storage = store.storage.lock().unwrap();
        assert!(matches!(
            storage.requests.as_slice(),
            [Request::Claim, Request::Put(2)]
        ));
        let root = stored_root(&storage.records[&2], 2);
        assert_eq!(
            &root.pages()[..original.pages().len() - 1],
            &original.pages()[..original.pages().len() - 1]
        );
        assert_eq!(root.payload_size(), bytes as u64);
    }

    for (project, contents) in [
        (parent.project(), b"parent".as_slice()),
        (fixture.open(&left).unwrap(), b"edited".as_slice()),
        (fixture.open(&right).unwrap(), b"sibling".as_slice()),
    ] {
        let latest = index(project.clone(), None);
        assert_eq!(latest.revision(), 2);
        assert_eq!(file_bytes(&project, &*latest, &edited), contents);
        assert_eq!(
            latest.get(&untouched).unwrap(),
            stored.tree.get(&untouched).cloned()
        );
        assert_eq!(
            file_bytes(&project, &*latest, &untouched),
            b"historical bytes"
        );
    }
}

#[test]
fn spec_fork_001_boundary() {
    let parent = StoredConnector::new(encode(&flat(1, b"base")).unwrap().0);
    let fork = fork("build", 1);
    let branch = StoredConnector::at(
        fork.location().key(),
        BTreeMap::from([(1, encode(&flat(1, b"invalid branch head")).unwrap().0)]),
    );
    let fixture = NamespacedStore(vec![parent.clone(), branch.clone()]);
    let project = fixture.open(&fork).unwrap();
    project.claim(None).unwrap();

    assert!(
        project
            .publish(&flat(1, b"overwrite"))
            .is_err_and(|error| error.kind() == ErrorKind::InvalidInput)
    );
    assert_eq!(project.latest().unwrap_err().kind(), ErrorKind::InvalidData);
    assert!(
        project
            .clone()
            .open_index(None)
            .is_err_and(|error| error.kind() == ErrorKind::InvalidData)
    );
    let base = project.revision(1).unwrap().unwrap();
    assert_eq!(&*project.read(stored_span(&base, "file")).unwrap(), b"base");
    assert!(matches!(
        parent.storage.lock().unwrap().requests.as_slice(),
        [Request::Suffix(1), Request::Suffix(1)]
    ));
    assert!(matches!(
        branch.storage.lock().unwrap().requests.as_slice(),
        [Request::Claim, Request::List, Request::List]
    ));
    assert!(matches!(
        project.publish(&flat(2, b"valid branch revision")).unwrap(),
        Publish::Created(_)
    ));
    assert_eq!(project.latest().unwrap().revision, 2);
}

#[test]
fn spec_fork_001_missing() {
    let parent = StoredConnector::at(
        "test-key",
        BTreeMap::from([
            (1, encode(&flat(1, b"base")).unwrap().0),
            (2, encode(&flat(2, b"parent only")).unwrap().0),
        ]),
    );
    let missing_base = fork("build", 3);
    let fork = fork("build", 1);
    let branch = StoredConnector::at(fork.location().key(), BTreeMap::new());
    let later_branch = StoredConnector::at(
        missing_base.location().key(),
        BTreeMap::from([(4, encode(&flat(4, b"recovery head")).unwrap().0)]),
    );
    let fixture = NamespacedStore(vec![parent.clone(), branch.clone(), later_branch.clone()]);

    assert!(
        fixture
            .open(&missing_base)
            .is_err_and(|error| error.kind() == ErrorKind::NotFound)
    );
    assert!(later_branch.storage.lock().unwrap().requests.is_empty());
    let project = fixture.open(&fork).unwrap();
    assert_eq!(project.revision(2).unwrap(), None);
    assert!(project.open_index(Some(2)).unwrap().is_none());
    assert!(matches!(
        parent.storage.lock().unwrap().requests.as_slice(),
        [Request::Suffix(3), Request::Suffix(1)]
    ));
    assert!(matches!(
        branch.storage.lock().unwrap().requests.as_slice(),
        [Request::Suffix(2), Request::Suffix(2)]
    ));
}

#[test]
fn spec_fork_001_invalid() {
    let parent: ObjectLocation = "s3://test-bucket/test-key".parse().unwrap();
    let base = NonZeroU64::MIN;
    for name in [
        "",
        ".",
        "..",
        "look/next",
        "sp ace",
        "über",
        "branch.name",
        &"a".repeat(65),
    ] {
        assert_eq!(
            Fork::new(&parent, name, base).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    let name = "a_A-0".repeat(12) + "test";
    assert!(Fork::new(&parent, &name, base).is_ok());
    assert_eq!(
        Fork::new(&parent, "valid", NonZeroU64::MAX)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let long_key = 1024 - "/.nessa/forks/1/name/.nessa/revisions/".len() - 20;
    let limit = format!("s3://test-bucket/{}", "a".repeat(long_key))
        .parse()
        .unwrap();
    let too_long = format!("s3://test-bucket/{}", "a".repeat(long_key + 1))
        .parse()
        .unwrap();
    validate_project_location(&too_long).unwrap();
    assert!(Fork::new(&limit, "name", base).is_ok());
    assert_eq!(
        Fork::new(&too_long, "name", base).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    let identity = fork("name", 1);
    assert_eq!(identity.location().key(), "test-key/.nessa/forks/1/name");
    assert_ne!(identity.location(), fork("name", 2).location());
    assert_eq!(
        validate_project_location(identity.location())
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}
