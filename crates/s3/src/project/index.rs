use std::{
    collections::HashMap,
    io,
    ops::Range,
    sync::{Arc, Mutex, Weak},
};

use nessa_storage_project::{
    Entry, IndexPin, IndexPublish, ProjectIndex, ProjectRoot, Snapshot, Tree,
};
use nessa_storage_records::{
    DecodedPage, PageDescriptor, PageRoot, PageSource, RevisionIndex, matches_spliced_revision,
    splice_revision,
};

use super::{
    Origin, RecordBody, RecordSuffix, S3Project, changed_origin, invalid_data, missing_revision,
};

const SCAN_BATCH_BYTES: u64 = 512 * 1024;
const SCAN_PREFETCH_ENTRIES: usize = 2048;

struct HistoricalSource {
    body: RecordBody,
    pages: HashMap<u64, PageSource>,
}

struct HistoricalPin {
    origin: Arc<Origin>,
    source: Option<Arc<HistoricalSource>>,
}

type RetainedEntries = Arc<Mutex<HashMap<String, RetainedEntry>>>;

struct RetainedEntry {
    entry: Entry,
    holders: usize,
}

struct EntryPin {
    retained: RetainedEntries,
    paths: Vec<String>,
}

impl IndexPin for EntryPin {}

impl Drop for EntryPin {
    fn drop(&mut self) {
        let mut retained = self.retained.lock().expect("pinned project entries");
        for path in &self.paths {
            let pinned = retained.get_mut(path).expect("active entry pin");
            pinned.holders -= 1;
            if pinned.holders == 0 {
                retained.remove(path);
            }
        }
    }
}

pub(super) struct S3Index {
    project: Arc<S3Project>,
    root: Arc<PageRoot>,
    body: RecordBody,
    history: Mutex<HashMap<u64, HistoricalPin>>,
    retained: RetainedEntries,
}

impl S3Project {
    pub(super) fn paged_index(
        self: &Arc<Self>,
        root: Arc<PageRoot>,
        mut body: RecordBody,
    ) -> io::Result<ProjectRoot> {
        let mut cache = self.cache.lock().expect("project cache");
        body.origin = cache.pin_origin(root.revision(), &body.origin)?;
        if let Some(index) = cache.indices.get(&root.revision()).and_then(Weak::upgrade) {
            if index.root.fingerprint() != root.fingerprint() || index.body.tail != body.tail {
                return Err(changed_origin());
            }
            return Ok(ProjectRoot::Paged(index));
        }
        let index = Arc::new(S3Index {
            project: self.clone(),
            root,
            body,
            history: Mutex::new(HashMap::new()),
            retained: Arc::default(),
        });
        cache.indices.retain(|_, root| root.strong_count() > 0);
        cache
            .indices
            .insert(index.revision(), Arc::downgrade(&index));
        Ok(ProjectRoot::Paged(index))
    }

    pub(super) fn reuse_index(
        &self,
        revision: u64,
        suffix: &RecordSuffix,
    ) -> io::Result<Option<ProjectRoot>> {
        let Some(index) = self
            .cache
            .lock()
            .expect("project cache")
            .indices
            .get(&revision)
            .and_then(Weak::upgrade)
        else {
            return Ok(None);
        };
        if index.body.origin.size != suffix.size
            || *index.body.origin.etag != suffix.etag
            || index.body.tail != suffix.bytes
        {
            return Err(changed_origin());
        }
        Ok(Some(ProjectRoot::Paged(index)))
    }
}

impl S3Index {
    fn origin(&self, revision: u64, observed: &Arc<Origin>) -> io::Result<Arc<Origin>> {
        if revision == self.revision() {
            return if *observed == self.body.origin {
                Ok(self.body.origin.clone())
            } else {
                Err(changed_origin())
            };
        }
        let mut history = self.history.lock().expect("project index history");
        if let Some(pin) = history.get(&revision) {
            return if pin.origin == *observed {
                Ok(pin.origin.clone())
            } else {
                Err(changed_origin())
            };
        }
        let origin = self
            .project
            .cache
            .lock()
            .expect("project cache")
            .pin_origin(revision, observed)?;
        history.insert(
            revision,
            HistoricalPin {
                origin: origin.clone(),
                source: None,
            },
        );
        Ok(origin)
    }

    fn historical_source(&self, revision: u64) -> io::Result<Arc<HistoricalSource>> {
        if let Some(source) = self
            .history
            .lock()
            .expect("project index history")
            .get(&revision)
            .and_then(|pin| pin.source.clone())
        {
            return Ok(source);
        }

        let record = self
            .project
            .load_index(revision)?
            .ok_or_else(missing_revision)?;
        let RevisionIndex::Paged(root) = record.index else {
            return Err(invalid_data("S3 project page source has no root"));
        };
        let pages = self
            .root
            .pages()
            .iter()
            .filter(|page| page.revision() == revision)
            .map(|page| root.page_source(page).map(|source| (page.offset(), source)))
            .collect::<io::Result<_>>()?;
        let mut body = record.body;
        body.origin = self.origin(revision, &body.origin)?;
        let source = Arc::new(HistoricalSource { body, pages });
        self.history
            .lock()
            .expect("project index history")
            .get_mut(&revision)
            .expect("project page source pinned")
            .source = Some(source.clone());
        Ok(source)
    }

    fn cached_page(&self, page: &PageDescriptor) -> io::Result<Option<DecodedPage>> {
        let cached = self
            .project
            .cache
            .lock()
            .expect("project cache")
            .get_page(page);
        if let Some((decoded, origin)) = cached {
            self.origin(page.revision(), &origin)?;
            return Ok(Some(decoded));
        }
        Ok(None)
    }

    fn page(&self, page: &PageDescriptor) -> io::Result<DecodedPage> {
        if let Some(decoded) = self.cached_page(page)? {
            return Ok(decoded);
        }
        let mut decoded = self.fetch_pages(std::slice::from_ref(page))?;
        Ok(decoded.pop().expect("one requested page"))
    }

    fn fetch_pages(&self, pages: &[PageDescriptor]) -> io::Result<Vec<DecodedPage>> {
        let first = pages.first().expect("nonempty page batch");
        let last = pages.last().expect("nonempty page batch");
        let revision = first.revision();
        let range = first.offset()..last.offset() + last.size();

        let source = if revision == self.revision() {
            None
        } else {
            Some(self.historical_source(revision)?)
        };
        let body = source.as_ref().map_or(&self.body, |source| &source.body);
        let bytes = self.project.page_batch(body, range)?;
        let decoded: Vec<_> = pages
            .iter()
            .map(|page| {
                let bytes = bytes.page(page)?;
                if let Some(source) = &source {
                    source
                        .pages
                        .get(&page.offset())
                        .ok_or_else(|| invalid_data("S3 project page lacks a source proof"))?
                        .decode(bytes)
                } else {
                    self.root.decode_page(page, bytes)
                }
            })
            .collect::<io::Result<_>>()?;
        let mut cache = self.project.cache.lock().expect("project cache");
        cache.check_origin(revision, &body.origin)?;
        for page in &decoded {
            cache.insert_page(page.clone(), &body.origin);
        }
        Ok(decoded)
    }

    fn scan_batch(
        &self,
        pages: &[PageDescriptor],
        first: usize,
        start: &str,
        limit: usize,
    ) -> (Range<usize>, Range<usize>) {
        let initial = &pages[first];
        let cache = self.project.cache.lock().expect("project cache");
        let sequential = first.checked_sub(1).is_some_and(|previous| {
            let previous = &pages[previous];
            start.strip_suffix('\0') == Some(previous.last()) && cache.pages.contains(previous)
        });
        let target = if sequential {
            limit.max(SCAN_PREFETCH_ENTRIES)
        } else {
            limit
        };
        let mut count = initial.entry_count();
        let mut end = initial.offset() + initial.size();
        let mut required = first + 1;
        let mut planned = required;
        for next in &pages[first + 1..] {
            let next_end = next.offset() + next.size();
            if count >= target
                || next.revision() != initial.revision()
                || next.offset() != end
                || next_end - initial.offset() > SCAN_BATCH_BYTES
                || cache.pages.contains(next)
            {
                break;
            }
            planned += 1;
            if count < limit {
                required = planned;
            }
            count += next.entry_count();
            end = next_end;
        }
        (first..required, first..planned)
    }

    fn scan_window(&self, start: &str, end: Option<&str>, limit: usize) -> io::Result<Tree> {
        let pages = self.root.pages();
        let pages = match end {
            Some(end) => &pages[..pages.partition_point(|page| page.first() < end)],
            None => pages,
        };
        let first = pages.partition_point(|page| page.last() < start);
        let Some(descriptor) = pages.get(first).filter(|_| limit > 0) else {
            return Ok(Tree::new());
        };
        let decoded = if let Some(cached) = self.cached_page(descriptor)? {
            vec![cached]
        } else {
            let (required, planned) = self.scan_batch(pages, first, start, limit);
            let added_read_ahead = planned.end > required.end;
            match self.fetch_pages(&pages[planned]) {
                Err(_) if added_read_ahead => self.fetch_pages(&pages[required])?,
                result => result?,
            }
        };
        Ok(decoded
            .iter()
            .flat_map(|page| {
                let entries = page.entries();
                let start = entries.partition_point(|(key, _)| key.as_str() < start);
                &entries[start..]
            })
            .take(limit)
            .cloned()
            .collect())
    }
}

impl ProjectIndex for S3Index {
    fn revision(&self) -> u64 {
        self.root.revision()
    }

    fn author(&self) -> &str {
        self.root.author()
    }

    fn fingerprint(&self) -> [u8; 32] {
        self.root.fingerprint()
    }

    fn len(&self) -> usize {
        self.root.len()
    }

    fn get(&self, path: &str) -> io::Result<Option<Entry>> {
        if let Some(pinned) = self
            .retained
            .lock()
            .expect("pinned project entries")
            .get(path)
        {
            return Ok(Some(pinned.entry.clone()));
        }
        let pages = self.root.pages();
        let first = pages.partition_point(|page| page.last() < path);
        let Some(descriptor) = pages.get(first).filter(|page| page.first() <= path) else {
            return Ok(None);
        };
        let page = self.page(descriptor)?;
        let entries = page.entries();
        Ok(entries
            .binary_search_by(|(key, _)| key.as_str().cmp(path))
            .ok()
            .map(|index| entries[index].1.clone()))
    }

    fn pin(&self, path: &str) -> io::Result<Option<Arc<dyn IndexPin>>> {
        let mut entries = Vec::new();
        for (separator, _) in path.match_indices('/') {
            let ancestor = &path[..separator];
            let Some(entry @ Entry::Directory) = self.get(ancestor)? else {
                return Ok(None);
            };
            entries.push((ancestor, entry));
        }
        let Some(entry) = self.get(path)? else {
            return Ok(None);
        };
        entries.push((path, entry));

        let mut retained = self.retained.lock().expect("pinned project entries");
        let mut paths = Vec::with_capacity(entries.len());
        for (path, entry) in entries {
            retained
                .entry(path.to_owned())
                .or_insert(RetainedEntry { entry, holders: 0 })
                .holders += 1;
            paths.push(path.to_owned());
        }
        Ok(Some(Arc::new(EntryPin {
            retained: self.retained.clone(),
            paths,
        })))
    }

    fn scan(&self, start: &str, limit: usize) -> io::Result<Tree> {
        self.scan_window(start, None, limit)
    }

    fn scan_before(&self, start: &str, end: &str, limit: usize) -> io::Result<Tree> {
        self.scan_window(start, Some(end), limit)
    }

    fn publish(&self, base: &Tree, candidate: &Snapshot) -> io::Result<IndexPublish> {
        let (bytes, root) = splice_revision(&self.root, base, candidate, |page| self.page(page))?;
        let Some(body) = self.project.put_paged(&root, bytes)? else {
            return Ok(IndexPublish::Occupied);
        };
        self.project
            .paged_index(Arc::new(root), body)
            .map(IndexPublish::Created)
    }

    fn matches(
        &self,
        base: &Tree,
        candidate: &Snapshot,
        observed: &ProjectRoot,
    ) -> io::Result<bool> {
        let ProjectRoot::Paged(observed) = observed else {
            return Ok(false);
        };
        if observed.revision() != candidate.revision || observed.author() != candidate.author {
            return Ok(false);
        }
        matches_spliced_revision(
            &self.root,
            base,
            candidate,
            observed.fingerprint(),
            |page| self.page(page),
        )
    }
}

#[cfg(test)]
impl S3Project {
    pub(crate) fn evict_index_pages(&self) {
        let mut cache = self.cache.lock().expect("project cache");
        cache.pages.clear();
        cache.page_sources.clear();
        cache.page_bytes = 0;
    }
}
