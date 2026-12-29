use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex, atomic::Ordering},
};

use nessa_storage_project::{Blob, IndexPublish, Journal, ProjectIndex, ProjectRoot, Workspace};
use nessa_storage_records::{PageDescriptor, RevisionIndex, decode_revision};

use crate::ProjectCacheBudget;

use super::{
    Entry, ErrorKind, HttpConnector, HttpConnectorFuture, HttpRequest, PageRoot, S3Project,
    SdkBody, SharedHttpConnector, Snapshot, Store, TEST_TIMEOUT, Tree, edit_paged_revision,
    encode_revision, index_size, local_file, paged_candidate, paged_get, paged_path,
    paged_revision, project_range, project_requests, project_requests_with_cache_budget,
    read_range, record_get, response, stored_span, suffix_get, support::EncodedJournal, transport,
};

mod fork;

const SUFFIX: usize = 65_536;

fn index(project: Arc<S3Project>, revision: Option<u64>) -> Arc<dyn ProjectIndex> {
    let ProjectRoot::Paged(index) = project.open_index(revision).unwrap().unwrap() else {
        panic!("expected a paged project");
    };
    index
}

fn page_prefix(record: &[u8], page: &PageDescriptor) -> Range<usize> {
    let start = page.offset() as usize;
    let end = (start + page.size() as usize).min(record.len().saturating_sub(SUFFIX));
    assert!(start < end);
    start..end
}

#[test]
fn spec_budget_005_disabled() {
    let (record, stored, root) = paged_revision();
    let first = page_prefix(&record, &root.pages()[0]);
    let page_get = || {
        paged_get(
            1,
            record_get(record.len(), first.start, &record[first.clone()]),
        )
    };
    let (project, calls) = project_requests_with_cache_budget(
        [paged_get(1, suffix_get(&record)), page_get(), page_get()],
        "0".parse().unwrap(),
    );

    let pinned = index(Arc::new(project), Some(1));
    let path = paged_path(0);
    for requests in [2, 3] {
        assert_eq!(pinned.get(&path).unwrap().as_ref(), stored.tree.get(&path));
        assert_eq!(calls.load(Ordering::Relaxed), requests);
    }
}

#[test]
fn spec_lazy_002_cold() {
    let (record, stored, root) = paged_revision();
    let first = page_prefix(&record, &root.pages()[0]);
    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        paged_get(
            1,
            record_get(record.len(), first.start, &record[first.clone()]),
        ),
    ]);

    let pinned = index(Arc::new(project), Some(1));
    assert_eq!(pinned.len(), stored.tree.len());
    assert_eq!(pinned.revision(), 1);
    assert_eq!(pinned.author(), "alice");
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "opening reads the root suffix only"
    );

    assert_eq!(pinned.get("absent").unwrap(), None);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        pinned.get(&paged_path(0)).unwrap().as_ref(),
        stored.tree.get(&paged_path(0))
    );
    let expected = stored
        .tree
        .iter()
        .take(2)
        .map(|(key, entry)| (key.clone(), entry.clone()));
    assert_eq!(pinned.scan("", 2).unwrap(), Tree::from_iter(expected));
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        paged_get(
            1,
            record_get(record.len(), first.start, &record[first.clone()]),
        ),
    ]);
    let cold = index(Arc::new(project), Some(1));
    let expected = stored
        .tree
        .iter()
        .take(2)
        .map(|(key, entry)| (key.clone(), entry.clone()));
    assert_eq!(cold.scan("", 2).unwrap(), Tree::from_iter(expected));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn spec_lazy_002_damaged() {
    let (record, stored, root) = paged_revision();
    let first = page_prefix(&record, &root.pages()[0]);
    let range = &record[first.clone()];
    let make_get = |data| paged_get(1, record_get(record.len(), first.start, data));
    let mut stale = make_get(range);
    stale.reply.headers_mut().insert("etag", "\"changed\"");

    let mut short = make_get(range);
    *short.reply.body_mut() = SdkBody::from(range[..range.len() - 1].to_vec());

    let mut corrupt_bytes = range.to_vec();
    corrupt_bytes[1] ^= 1;
    let corrupt = make_get(&corrupt_bytes);
    for damaged in [stale, short, corrupt] {
        let (project, calls) = project_requests([paged_get(1, suffix_get(&record)), damaged]);
        assert_eq!(
            index(Arc::new(project), Some(1))
                .scan("", 1)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    let candidate = edit_paged_revision(stored, 599, 2);
    let (second, _, root) = encode_revision(&candidate, Some(&root)).unwrap();
    assert_eq!(root.unwrap().pages()[0].revision(), 1);
    let replaced = edit_paged_revision(paged_candidate(), 0, 1);
    let (replaced, _, _) = encode_revision(&replaced, None).unwrap();
    let (project, calls) = project_requests([
        paged_get(2, suffix_get(&second)),
        paged_get(1, suffix_get(&replaced)),
    ]);
    assert_eq!(
        index(Arc::new(project), Some(2))
            .get(&paged_path(0))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(
        calls.load(Ordering::Relaxed),
        2,
        "the historical root must authorize the descriptor before its leaf is read"
    );
}

#[derive(Debug)]
enum Request {
    Claim,
    List,
    Suffix(u64),
    Range(u64, Range<usize>),
    Put(u64),
}

#[derive(Debug, Default)]
struct Storage {
    records: BTreeMap<u64, Vec<u8>>,
    requests: Vec<Request>,
}

#[derive(Debug, Clone)]
struct StoredConnector {
    project_key: String,
    storage: Arc<Mutex<Storage>>,
}

impl StoredConnector {
    fn new(first: Vec<u8>) -> Self {
        Self::at("test-key", BTreeMap::from([(1, first)]))
    }

    fn at(project_key: &str, records: BTreeMap<u64, Vec<u8>>) -> Self {
        Self {
            project_key: project_key.to_owned(),
            storage: Arc::new(Mutex::new(Storage {
                records,
                requests: Vec::new(),
            })),
        }
    }

    fn accepts(&self, uri: &str) -> bool {
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        if query.split('&').any(|part| part == "list-type=2") {
            let prefix = format!(
                "prefix={}%2F.nessa%2Frevisions%2F",
                self.project_key.replace('/', "%2F")
            );
            query.split('&').any(|part| part == prefix)
        } else {
            let (_, path) = path.split_once("://").expect("absolute S3 request URI");
            let (_, key) = path.split_once('/').expect("S3 request object key");
            key.rsplit_once("/.nessa/")
                .is_some_and(|(project, _)| project == self.project_key)
        }
    }

    fn project(&self) -> Arc<S3Project> {
        let location = format!("s3://test-bucket/{}", self.project_key)
            .parse()
            .unwrap();
        Arc::new(S3Project::with_transport(
            &location,
            transport(SharedHttpConnector::new(self.clone()), TEST_TIMEOUT),
            ProjectCacheBudget::default(),
        ))
    }
}

impl HttpConnector for StoredConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let mut storage = self.storage.lock().unwrap();
        let uri = request.uri();
        assert!(self.accepts(uri), "unexpected project namespace at {uri}");
        if uri.contains("list-type=2") {
            assert_eq!(request.method(), "GET");
            assert!(uri.contains("max-keys=1"));
            storage.requests.push(Request::List);
            let contents =
                storage
                    .records
                    .last_key_value()
                    .map_or(String::new(), |(revision, _)| {
                        format!(
                            "<Contents><Key>{}/.nessa/revisions/{:020}</Key></Contents>",
                            self.project_key,
                            u64::MAX - revision
                        )
                    });
            return HttpConnectorFuture::ready(Ok(response(
                200,
                [("content-type", "application/xml")],
                SdkBody::from(format!(
                    "<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
                )),
            )));
        }
        let key = uri.split('?').next().unwrap().rsplit('/').next().unwrap();
        if key == "write-claim" {
            assert!(uri.contains(&format!("/{}/.nessa/write-claim", self.project_key)));
            assert_eq!(request.method(), "PUT");
            assert_eq!(request.headers().get("if-none-match"), Some("*"));
            assert_eq!(request.body().bytes(), Some([0; 33].as_slice()));
            assert!(
                !storage
                    .requests
                    .iter()
                    .any(|request| matches!(request, Request::Claim))
            );
            storage.requests.push(Request::Claim);
            return HttpConnectorFuture::ready(Ok(response(
                200,
                [("etag", super::ETAG)],
                SdkBody::empty(),
            )));
        }
        let revision = u64::MAX - key.parse::<u64>().unwrap();
        assert!(uri.contains(&format!(
            "/{}/.nessa/revisions/{:020}",
            self.project_key,
            u64::MAX - revision
        )));
        let reply = match request.method() {
            "GET" => {
                let Some(bytes) = storage.records.get(&revision) else {
                    storage.requests.push(Request::Suffix(revision));
                    return HttpConnectorFuture::ready(Ok(response(
                        404,
                        [],
                        SdkBody::from("<Error><Code>NoSuchKey</Code></Error>"),
                    )));
                };
                let requested = request.headers().get("range").unwrap();
                let (bounds, observation) = if requested == "bytes=-65536" {
                    (
                        bytes.len().saturating_sub(SUFFIX)..bytes.len(),
                        Request::Suffix(revision),
                    )
                } else {
                    assert_eq!(request.headers().get("if-match"), Some(super::ETAG));
                    let (start, end) = requested
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    let bounds = start.parse::<usize>().unwrap()..end.parse::<usize>().unwrap() + 1;
                    (bounds.clone(), Request::Range(revision, bounds))
                };
                let reply = project_range(bytes.len(), bounds.start, bytes[bounds].to_vec());
                storage.requests.push(observation);
                reply
            }
            "PUT" => {
                assert_eq!(request.headers().get("if-none-match"), Some("*"));
                storage.requests.push(Request::Put(revision));
                match storage.records.entry(revision) {
                    std::collections::btree_map::Entry::Occupied(_) => response(
                        412,
                        [],
                        SdkBody::from("<Error><Code>PreconditionFailed</Code></Error>"),
                    ),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(request.body().bytes().unwrap().to_vec());
                        response(200, [("etag", super::ETAG)], SdkBody::empty())
                    }
                }
            }
            method => panic!("unexpected project operation {method} at {uri}"),
        };
        HttpConnectorFuture::ready(Ok(reply))
    }
}

fn sparse_edit(base: &Snapshot) -> (Tree, Snapshot) {
    let path = paged_path(599);
    (
        Tree::from([(path.clone(), base.tree[&path].clone())]),
        Snapshot {
            revision: 2,
            author: "bob".into(),
            tree: Tree::from([(path, local_file(b"edited".to_vec()))]),
        },
    )
}

fn stored_root(record: &[u8], revision: u64) -> PageRoot {
    let root_start = record.len() - index_size(record).unwrap();
    let RevisionIndex::Paged(root) =
        decode_revision(&record[root_start..], record.len() as u64, revision).unwrap()
    else {
        panic!("expected a stored paged root");
    };
    root
}

fn file_bytes(project: &S3Project, index: &dyn ProjectIndex, path: &str) -> Vec<u8> {
    let Some(Entry::File { blob, .. }) = index.get(path).unwrap() else {
        panic!("expected a file");
    };
    read_range(project, &blob, 0, usize::MAX).unwrap()
}

#[test]
fn spec_lazy_002_reuse() {
    let (record, base, root) = paged_revision();
    let (before, edit) = sparse_edit(&base);
    let fixture = StoredConnector::new(record);
    let project = fixture.project();
    project.claim(None).unwrap();
    let pinned = index(project.clone(), Some(1));
    let IndexPublish::Created(ProjectRoot::Paged(changed)) =
        pinned.publish(&before, &edit).unwrap()
    else {
        panic!("expected a paged publication");
    };
    assert_eq!(changed.len(), base.tree.len());
    {
        let storage = fixture.storage.lock().unwrap();
        match storage.requests.as_slice() {
            [Request::Claim, Request::Suffix(1), Request::Put(2)] => {}
            [
                Request::Claim,
                Request::Suffix(1),
                Request::Range(1, range),
                Request::Put(2),
            ] => {
                assert!(range.start >= root.pages().last().unwrap().offset() as usize);
            }
            requests => panic!("publication fetched unrelated ranges: {requests:?}"),
        }
        let new_root = stored_root(&storage.records[&2], 2);
        let untouched = &root.pages()[..root.pages().len() - 1];
        assert_eq!(&new_root.pages()[..untouched.len()], untouched);
    }

    let cold = fixture.project();
    let reopened = index(cold.clone(), None);
    assert_eq!(reopened.revision(), 2);
    assert!(
        pinned
            .matches(&before, &edit, &ProjectRoot::Paged(reopened.clone()))
            .unwrap()
    );
    let retained = paged_path(0);
    let changed = paged_path(599);
    assert_eq!(
        reopened.get(&retained).unwrap(),
        Some(base.tree[&retained].clone())
    );
    assert_eq!(
        file_bytes(&cold, &*reopened, &retained),
        b"historical bytes"
    );
    assert_eq!(file_bytes(&cold, &*reopened, &changed), b"edited");
    let before = index(cold.clone(), Some(1));
    let span = stored_span(&base, &changed);
    assert_eq!(file_bytes(&cold, &*before, &changed), b"historical bytes");
    assert_eq!(&*cold.read(span).unwrap(), b"historical bytes");
}

#[test]
fn project_refuses_sparse_publication_without_a_claim() {
    let (record, base, _) = paged_revision();
    let (before, edit) = sparse_edit(&base);
    let fixture = StoredConnector::new(record);
    let pinned = index(fixture.project(), Some(1));
    let Err(error) = pinned.publish(&before, &edit) else {
        panic!("unclaimed project published a sparse revision");
    };
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    let storage = fixture.storage.lock().unwrap();
    assert_eq!(storage.records.len(), 1);
    assert!(
        !storage
            .requests
            .iter()
            .any(|request| matches!(request, Request::Put(_)))
    );
}

#[test]
fn spec_lazy_002_occupied() {
    let (record, base, first_root) = paged_revision();
    let (before, edit) = sparse_edit(&base);
    let mut occupied = base.clone();
    occupied.revision = 2;
    occupied.author = edit.author.clone();
    occupied.tree.extend(edit.tree.clone());
    occupied
        .tree
        .insert(paged_path(0), local_file(b"peer".to_vec()));
    let (record2, _, _) = encode_revision(&occupied, Some(&first_root)).unwrap();
    let fixture = StoredConnector::new(record);
    fixture
        .storage
        .lock()
        .unwrap()
        .records
        .insert(2, record2.clone());

    let project = fixture.project();
    project.claim(None).unwrap();
    let pinned = index(project.clone(), Some(1));
    assert!(matches!(
        pinned.publish(&before, &edit).unwrap(),
        IndexPublish::Occupied
    ));
    {
        let storage = fixture.storage.lock().unwrap();
        assert_eq!(&storage.records[&2], &record2);
        assert!(matches!(storage.requests.last(), Some(Request::Put(2))));
    }

    let current = index(project.clone(), Some(2));
    assert!(
        !pinned
            .matches(&before, &edit, &ProjectRoot::Paged(current.clone()))
            .unwrap()
    );
    assert_eq!(file_bytes(&project, &*current, &paged_path(0)), b"peer");
    assert_eq!(file_bytes(&project, &*current, &paged_path(599)), b"edited");
    assert_eq!(
        file_bytes(&project, &*pinned, &paged_path(0)),
        b"historical bytes"
    );
}

#[test]
fn spec_lazy_008_recovery() {
    let (record, base, root) = paged_revision();
    let (before, edit) = sparse_edit(&base);
    let fixture = StoredConnector::new(record);
    let journal = Arc::new(EncodedJournal::default());
    let workspace = Workspace::open(fixture.project(), journal.clone(), "bob".into()).unwrap();
    assert!(matches!(
        fixture.storage.lock().unwrap().requests.as_slice(),
        [Request::List, Request::Suffix(1)]
    ));
    let path = paged_path(599);
    assert!(workspace.stage(&before, &edit.tree).unwrap().is_empty());
    let saved = journal.load().unwrap().unwrap();
    assert_eq!(saved.base.revision, 1);
    assert_eq!(saved.base.tree, before);
    assert_eq!(saved.local, edit.tree);
    assert!(saved.sparse_base.is_some());
    assert!(saved.attempt.is_none());
    assert_eq!(fixture.storage.lock().unwrap().records.len(), 1);
    drop(workspace);

    let reopened = Arc::new(journal.reopen());
    drop(journal);
    let writer = fixture.project();
    let workspace = Workspace::open(writer.clone(), reopened.clone(), "bob".into()).unwrap();
    writer.claim(None).unwrap();
    assert_eq!(
        workspace.view().get(&path).unwrap(),
        saved.local.get(&path).cloned()
    );
    assert_eq!(workspace.sync().unwrap(), 2);
    assert!(reopened.load().unwrap().is_none());
    drop(workspace);

    {
        let storage = fixture.storage.lock().unwrap();
        assert!(
            storage
                .requests
                .iter()
                .any(|request| matches!(request, Request::Put(2)))
        );
        let payload_size = root.payload_size() as usize;
        let end = root.pages()[0].offset() as usize + root.pages()[0].size() as usize;
        assert!(
            !storage.requests.iter().any(|request| matches!(
                request,
                Request::Range(1, range) if range.start < end && range.end > payload_size
            )),
            "staging and recovery must not read the first leaf for a last-leaf edit"
        );
    }
    let cold = fixture.project();
    let latest = index(cold.clone(), None);
    assert_eq!(latest.revision(), 2);
    assert_eq!(latest.len(), base.tree.len());
    assert_eq!(file_bytes(&cold, &*latest, &path), b"edited");
    assert_eq!(
        file_bytes(&cold, &*latest, &paged_path(0)),
        b"historical bytes"
    );
    let historical = index(cold.clone(), Some(1));
    assert_eq!(file_bytes(&cold, &*historical, &path), b"historical bytes");
}

#[test]
fn project_pins_exact_entries_until_the_last_guard_drops() {
    let mut candidate = paged_candidate();
    let parent = "0000";
    let path = "0000/edit";
    candidate.tree.insert(parent.into(), Entry::Directory);
    candidate
        .tree
        .insert(path.into(), local_file(b"original".to_vec()));
    let (record, stored, root) = encode_revision(&candidate, None).unwrap();
    let root = root.unwrap();
    let range = page_prefix(&record, &root.pages()[0]);
    let get = || {
        paged_get(
            1,
            record_get(record.len(), range.start, &record[range.clone()]),
        )
    };
    let failed_get = || {
        let mut get = get();
        get.reply.headers_mut().insert("etag", "\"changed\"");
        get
    };
    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        get(),
        failed_get(),
        failed_get(),
    ]);
    let project = Arc::new(project);
    let index = index(project.clone(), Some(1));
    let first = index.pin(path).unwrap().unwrap();
    let second = index.pin(path).unwrap().unwrap();
    drop(first);
    project.evict_index_pages();

    let Some(Entry::File {
        blob: Blob::Stored(span),
        ..
    }) = index.get(path).unwrap()
    else {
        panic!("expected a pinned stored file");
    };
    assert_eq!(span, stored_span(&stored, path));
    assert_eq!(index.get(parent).unwrap(), Some(Entry::Directory));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(
        index.get(&paged_path(0)).unwrap_err().kind(),
        ErrorKind::InvalidData,
    );
    assert_eq!(calls.load(Ordering::Relaxed), 3);

    drop(second);
    assert_eq!(
        index.get(parent).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}

#[test]
fn project_scan_retries_only_its_requested_page_after_read_ahead_fails() {
    let mut candidate = paged_candidate();
    let entry = local_file(b"added fixture file".to_vec());
    candidate
        .tree
        .extend((600..1000).map(|index| (paged_path(index), entry.clone())));
    let (record, stored, root) = encode_revision(&candidate, None).unwrap();
    let root = root.unwrap();
    let first = &root.pages()[0];
    let next = &root.pages()[1];
    let first_range = page_prefix(&record, first);
    let next_range = page_prefix(&record, next);
    let read_ahead = next_range.start..record.len() - SUFFIX;
    assert!(read_ahead.end > next_range.end);
    let request =
        |range: Range<usize>| paged_get(1, record_get(record.len(), range.start, &record[range]));
    let mut stale = request(read_ahead);
    stale.reply.headers_mut().insert("etag", "\"changed\"");
    let (project, calls) = project_requests([
        paged_get(1, suffix_get(&record)),
        request(first_range),
        stale,
        request(next_range),
    ]);
    let pinned = index(Arc::new(project), Some(1));
    assert!(pinned.get(first.last()).unwrap().is_some());
    let start = format!("{}\0", first.last());
    assert_eq!(
        pinned.scan(&start, 1).unwrap(),
        Tree::from([(next.first().to_owned(), stored.tree[next.first()].clone())])
    );
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}
