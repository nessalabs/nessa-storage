use std::{
    borrow::Cow,
    collections::HashMap,
    io::{self, ErrorKind},
    ops::Range,
    sync::{Arc, Mutex},
};

use aws_sdk_s3::primitives::ByteStream;
use lru::LruCache;
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, MAX_PENDING_BYTES, MAX_WHOLE_BYTES, Publish, Snapshot, Span, Store,
    verify_span,
};
use nessa_storage_records::{
    DecodedPage, MAX_PAGE_BYTES, MAX_RECORD_BYTES, PageDescriptor, PageRoot, RevisionIndex,
    decode_revision, encode_revision, index_size, is_paged,
};

use crate::aws::{
    AwsTransport, RequirePartialContent, S3Settings, invalid_data, is_strong_etag, range_body,
    request_error,
};

const REVISION_PREFIX: &str = "/.nessa/revisions/";
const REVISION_KEY_DIGITS: usize = 20;
const SUFFIX_BYTES: usize = 65_536;
const CACHE_BYTES: usize = 32 * 1024 * 1024;
const CACHED_SPANS: usize = 16_384;
const PAGE_CACHE_BYTES: usize = 16 * 1024 * 1024;
const CACHED_PAGES: usize = 1024;
const CACHED_ORIGINS: usize = 1024;
const SMALL_FILE_BYTES: u64 = 16 * 1024;
const BATCH_BYTES: u64 = 256 * 1024;
const CHUNK_BATCH_BYTES: u64 = 1024 * 1024;

pub fn validate_project_location(location: &ObjectLocation) -> io::Result<()> {
    let key = location.key();
    if key.contains(|character: char| character == '\\' || character.is_control())
        || key
            .split('/')
            .any(|part| matches!(part, "" | "." | ".." | ".nessa"))
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "invalid S3 project prefix",
        ));
    }
    let uri = format!(
        "s3://{}/{key}{REVISION_PREFIX}{:020}",
        location.bucket(),
        u64::MAX
    );
    uri.parse::<ObjectLocation>()
        .map(|_| ())
        .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))
}

pub struct S3Project {
    transport: AwsTransport,
    bucket: String,
    prefix: String,
    cache: Mutex<ProjectCache>,
}

impl S3Project {
    pub fn open(location: &ObjectLocation, settings: &S3Settings) -> io::Result<Self> {
        validate_project_location(location)?;
        Ok(Self::with_transport(
            location,
            AwsTransport::from_settings(settings)?,
        ))
    }

    pub(super) fn with_transport(location: &ObjectLocation, transport: AwsTransport) -> Self {
        Self {
            transport,
            bucket: location.bucket().to_owned(),
            prefix: format!("{}{REVISION_PREFIX}", location.key()),
            cache: Mutex::new(ProjectCache::new()),
        }
    }

    fn key(&self, revision: u64) -> String {
        format!("{}{:020}", self.prefix, u64::MAX - revision)
    }

    fn latest_revision(&self) -> io::Result<Option<u64>> {
        let request = self
            .transport
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(&self.prefix)
            .max_keys(1);
        let prefix = self.prefix.clone();

        self.transport.runtime.run(async move {
            let response = request
                .send()
                .await
                .map_err(|error| request_error("project LIST", error))?;
            match response.contents() {
                [] if response.is_truncated() != Some(true) => Ok(None),
                [object] => {
                    let revision = object
                        .key()
                        .and_then(|key| key.strip_prefix(&prefix))
                        .filter(|suffix| {
                            suffix.len() == REVISION_KEY_DIGITS
                                && suffix.bytes().all(|byte| byte.is_ascii_digit())
                        })
                        .and_then(|suffix| suffix.parse::<u64>().ok())
                        .map(|reversed| u64::MAX - reversed)
                        .filter(|revision| *revision != 0)
                        .ok_or_else(|| {
                            invalid_data("S3 returned an invalid project revision key")
                        })?;
                    Ok(Some(revision))
                }
                _ => Err(invalid_data("S3 returned an unexpected project listing")),
            }
        })
    }

    fn suffix(&self, key: &str) -> io::Result<Option<RecordSuffix>> {
        let request = self
            .transport
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(format!("bytes=-{SUFFIX_BYTES}"));

        self.transport.runtime.run(async move {
            let response = match request
                .customize()
                .interceptor(RequirePartialContent)
                .send()
                .await
            {
                Ok(response) => response,
                Err(error)
                    if error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 404)
                        && error
                            .as_service_error()
                            .is_some_and(|error| error.is_no_such_key()) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(request_error("project suffix GET", error)),
            };

            let content_range = response
                .content_range()
                .ok_or_else(|| invalid_data("S3 project suffix is missing Content-Range"))?;
            let size = content_range
                .rsplit_once('/')
                .and_then(|(_, size)| size.parse::<u64>().ok())
                .filter(|size| (size_of::<u64>() as u64..=MAX_RECORD_BYTES as u64).contains(size))
                .ok_or_else(|| invalid_data("S3 project suffix has invalid object size"))?;
            let length = size.min(SUFFIX_BYTES as u64);
            if content_range != format!("bytes {}-{}/{size}", size - length, size - 1) {
                return Err(invalid_data(
                    "S3 returned an unexpected project suffix range",
                ));
            }
            let etag = response
                .e_tag()
                .filter(|etag| is_strong_etag(etag))
                .ok_or_else(|| invalid_data("S3 project suffix is missing a strong ETag"))?
                .to_owned();
            let bytes =
                range_body(response.content_length(), response.body, length as usize).await?;
            Ok(Some(RecordSuffix { bytes, size, etag }))
        })
    }

    fn load_index(&self, revision: u64) -> io::Result<Option<RevisionRecord>> {
        let key = self.key(revision);
        let Some(RecordSuffix {
            bytes: mut tail,
            size,
            etag,
        }) = self.suffix(&key)?
        else {
            return Ok(None);
        };
        if self
            .cache
            .lock()
            .expect("project cache")
            .known_origin(revision)
            .is_some_and(|origin| origin.size != size || *origin.etag != etag)
        {
            return Err(changed_origin());
        }
        let metadata_size = index_size(&tail)?;
        let metadata_start = size
            .checked_sub(metadata_size as u64)
            .ok_or_else(|| invalid_data("S3 project index exceeds object size"))?;
        if !is_paged(&tail)? && metadata_start > MAX_PENDING_BYTES as u64 {
            return Err(invalid_data("S3 project index exceeds object size"));
        }
        if metadata_size > tail.len() {
            let mut prefix = self.transport.read_range(
                &self.bucket,
                &key,
                &etag,
                metadata_start..size - tail.len() as u64,
                size,
            )?;
            prefix
                .try_reserve_exact(tail.len())
                .map_err(io::Error::other)?;
            prefix.extend_from_slice(&tail);
            tail = prefix;
        }
        let index = decode_revision(&tail, size, revision)?;
        let payload_size = match &index {
            RevisionIndex::Flat(_) => metadata_start,
            RevisionIndex::Paged(root) => root.payload_size(),
        };
        Ok(Some(RevisionRecord {
            index,
            body: RecordBody {
                origin: Origin {
                    size,
                    payload_size,
                    etag: etag.into(),
                },
                key,
                tail,
            },
        }))
    }

    fn load_revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        let Some(record) = self.load_index(revision)? else {
            return Ok(None);
        };
        let mut pages = PageObservations::default();
        let (snapshot, root) = match record.index {
            RevisionIndex::Flat(snapshot) => (snapshot, None),
            RevisionIndex::Paged(root) => {
                let snapshot = self.load_pages(&record.body, &root, &mut pages)?;
                (snapshot, Some(root))
            }
        };
        let spans = record.body.observe_spans(&snapshot)?;
        let mut cache = self.cache.lock().expect("project cache");
        cache.check_origin(revision, &record.body.origin)?;
        for (revision, origin) in &pages.origins {
            cache.check_origin(*revision, origin)?;
        }
        cache.origins.put(revision, record.body.origin);
        for (revision, origin) in pages.origins {
            cache.origins.put(revision, origin);
        }
        for (page, origin) in pages.pages {
            cache.insert_page(page, &origin);
        }
        for (span, bytes) in spans {
            cache.insert(span, bytes);
        }
        if let Some(root) = root {
            cache.accept_root(root);
        }
        Ok(Some(snapshot))
    }

    fn load_pages(
        &self,
        body: &RecordBody,
        root: &PageRoot,
        observed: &mut PageObservations,
    ) -> io::Result<Snapshot> {
        let mut hits = {
            let mut cache = self.cache.lock().expect("project cache");
            root.pages()
                .iter()
                .map(|page| cache.get_page(page))
                .collect::<Vec<_>>()
        };
        let mut decoded = vec![None; hits.len()];
        let mut pages = root.pages().iter().enumerate().collect::<Vec<_>>();
        pages.sort_unstable_by_key(|(_, page)| (page.revision(), page.offset()));
        for source_pages in pages.chunk_by(|(_, a), (_, b)| a.revision() == b.revision()) {
            let (first, descriptor) = source_pages[0];
            let revision = descriptor.revision();
            let historical = if revision != root.revision()
                && source_pages.iter().any(|(index, _)| hits[*index].is_none())
            {
                Some(self.load_index(revision)?.ok_or_else(missing_revision)?)
            } else {
                None
            };
            let source = if revision == root.revision() {
                Some((root, body))
            } else if let Some(record) = &historical {
                let RevisionIndex::Paged(root) = &record.index else {
                    return Err(invalid_data("S3 project page source has no root"));
                };
                Some((root, &record.body))
            } else {
                None
            };
            let origin = match source {
                Some((_, body)) => body.origin.clone(),
                None => hits[first]
                    .as_ref()
                    .map(|(_, origin)| origin.clone())
                    .ok_or_else(|| invalid_data("S3 project page is missing"))?,
            };
            let mut missing = Vec::new();
            for &(index, page) in source_pages {
                if source.is_some_and(|(root, _)| !root.contains_local_page(page)) {
                    return Err(invalid_data(
                        "S3 project page is missing from its source root",
                    ));
                }
                if let Some((cached, cached_origin)) = hits[index].take() {
                    if cached_origin != origin {
                        return Err(changed_origin());
                    }
                    decoded[index] = Some(cached);
                } else {
                    missing.push((index, page));
                }
            }
            if let Some((root, body)) = source {
                self.load_source_pages(root, body, &missing, &mut decoded, observed)?;
            }
            if revision != root.revision() {
                observed.origins.push((revision, origin));
            }
        }
        let decoded = decoded
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid_data("S3 project page is missing"))?;
        root.assemble(decoded)
    }

    fn load_source_pages(
        &self,
        root: &PageRoot,
        body: &RecordBody,
        mut missing: &[(usize, &PageDescriptor)],
        decoded: &mut [Option<DecodedPage>],
        observed: &mut PageObservations,
    ) -> io::Result<()> {
        while let Some(((_, first), rest)) = missing.split_first() {
            let start = first.offset();
            let mut end = start + first.size();
            let adjacent = rest
                .iter()
                .take_while(|(_, next)| {
                    let next_end = next.offset() + next.size();
                    if next.offset() != end || next_end - start > MAX_PAGE_BYTES as u64 {
                        return false;
                    }
                    end = next_end;
                    true
                })
                .count();
            let (batch, remaining) = missing.split_at(1 + adjacent);
            let bytes = self.page_bytes(body, start..end)?;
            for &(index, page) in batch {
                let offset = (page.offset() - start) as usize;
                let page_bytes = &bytes[offset..offset + page.size() as usize];
                let page = root.decode_page(page, page_bytes)?;
                observed.pages.push((page.clone(), body.origin.clone()));
                decoded[index] = Some(page);
            }
            missing = remaining;
        }
        Ok(())
    }

    fn page_bytes<'a>(&self, body: &'a RecordBody, range: Range<u64>) -> io::Result<Cow<'a, [u8]>> {
        let tail_start = body.tail_start();
        if range.start >= tail_start {
            return Ok(Cow::Borrowed(body.tail_range(range)?));
        }
        let fetch_end = range.end.min(tail_start);
        let mut bytes = self.transport.read_range(
            &self.bucket,
            &body.key,
            &body.origin.etag,
            range.start..fetch_end,
            body.origin.size,
        )?;
        if fetch_end < range.end {
            bytes.extend_from_slice(body.tail_range(fetch_end..range.end)?);
        }
        Ok(Cow::Owned(bytes))
    }

    fn payload_origin(&self, span: Span, end: u64) -> io::Result<Origin> {
        let record = self
            .load_index(span.revision)?
            .ok_or_else(missing_revision)?;
        let body = record.body;
        let spans = match &record.index {
            RevisionIndex::Flat(snapshot) => body.observe_spans(snapshot)?,
            RevisionIndex::Paged(_)
                if span.offset >= body.tail_start() && end <= body.origin.payload_size =>
            {
                let bytes = body.tail_range(span.offset..end)?;
                verify_span(span, bytes)?;
                vec![(span, Arc::from(bytes))]
            }
            RevisionIndex::Paged(_) => Vec::new(),
        };
        let mut cache = self.cache.lock().expect("project cache");
        cache.check_origin(span.revision, &body.origin)?;
        cache.origins.put(span.revision, body.origin.clone());
        for (span, bytes) in spans {
            cache.insert(span, bytes);
        }
        Ok(body.origin)
    }

    fn cached_span(&self, span: Span, hit: Option<CacheHit>) -> io::Result<Option<Arc<[u8]>>> {
        let file: Arc<[u8]> = match hit {
            Some(CacheHit::Verified(bytes)) => return Ok(Some(bytes)),
            Some(CacheHit::Batch { bytes, range }) => {
                let file = &bytes[range];
                verify_span(span, file)?;
                Arc::from(file)
            }
            None => return Ok(None),
        };
        self.cache
            .lock()
            .expect("project cache")
            .insert(span, file.clone());
        Ok(Some(file))
    }
}

impl Store for S3Project {
    fn latest(&self) -> io::Result<Snapshot> {
        match self.latest_revision()? {
            Some(revision) => self.revision(revision)?.ok_or_else(missing_revision),
            None => Ok(Snapshot::empty()),
        }
    }

    fn revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        if revision == 0 {
            return Ok(None);
        }
        self.load_revision(revision)
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        let previous = self
            .cache
            .lock()
            .expect("project cache")
            .accepted_root
            .clone()
            .filter(|root| root.revision() < candidate.revision);
        let (bytes, stored, root) = encode_revision(candidate, previous.as_deref())?;
        let request = self
            .transport
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(candidate.revision))
            .if_none_match("*")
            .body(ByteStream::from(bytes));

        let created = self.transport.runtime.run(async move {
            match request.send().await {
                Ok(_) => Ok(true),
                Err(error) => {
                    let status = error
                        .raw_response()
                        .map(|response| response.status().as_u16());
                    if status == Some(412) {
                        return Ok(false);
                    }
                    Err(request_error("project PUT", error))
                }
            }
        })?;
        if !created {
            return Ok(Publish::Occupied);
        }

        let mut cache = self.cache.lock().expect("project cache");
        for (path, entry) in &candidate.tree {
            let (Entry::File { blob: local, .. }, Some(Entry::File { blob: stored, .. })) =
                (entry, stored.tree.get(path))
            else {
                continue;
            };
            for (part, published) in local.parts().iter().zip(stored.parts()) {
                if let (Blob::Local { data, .. }, Blob::Stored(span)) = (part, published) {
                    cache.insert(*span, data.clone());
                }
            }
        }
        if let Some(root) = root {
            cache.accept_root(root);
        }
        Ok(Publish::Created(stored))
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        let end = span
            .offset
            .checked_add(span.size)
            .filter(|end| {
                span.revision != 0
                    && span.size <= MAX_WHOLE_BYTES as u64
                    && *end <= MAX_PENDING_BYTES as u64
            })
            .ok_or_else(|| invalid_data("invalid S3 project span"))?;
        let (hit, read_ahead) = {
            let mut cache = self.cache.lock().expect("project cache");
            (cache.get(span), cache.observe_read(span))
        };
        if let Some(bytes) = self.cached_span(span, hit)? {
            return Ok(bytes);
        }
        let origin = {
            let mut cache = self.cache.lock().expect("project cache");
            cache.origins.get(&span.revision).cloned().or_else(|| {
                cache
                    .page_sources
                    .get(&span.revision)
                    .map(|source| source.origin.clone())
            })
        };

        let origin = match origin {
            Some(origin) => origin,
            None => {
                let origin = self.payload_origin(span, end)?;
                let hit = self.cache.lock().expect("project cache").get(span);
                if let Some(bytes) = self.cached_span(span, hit)? {
                    return Ok(bytes);
                }
                origin
            }
        };
        if end > origin.payload_size {
            return Err(invalid_data("S3 project span extends into the index"));
        }

        let (fetch_size, max_span_size) = if read_ahead {
            (CHUNK_BATCH_BYTES, CHUNK_BYTES as u64)
        } else if (1..=SMALL_FILE_BYTES).contains(&span.size) {
            (BATCH_BYTES, SMALL_FILE_BYTES)
        } else {
            (span.size, span.size)
        };
        let fetch_end = (span.offset + fetch_size).min(origin.payload_size);
        let bytes = if span.offset == fetch_end {
            Vec::new()
        } else {
            self.transport.read_range(
                &self.bucket,
                &self.key(span.revision),
                &origin.etag,
                span.offset..fetch_end,
                origin.size,
            )?
        };

        let file = &bytes[..span.size as usize];
        verify_span(span, file)?;
        let (file, batch): (Arc<[u8]>, _) = if file.len() == bytes.len() {
            (bytes.into(), None)
        } else {
            (
                Arc::from(file),
                Some(ReadBatch {
                    revision: span.revision,
                    offset: span.offset,
                    max_span_size,
                    bytes: bytes.into(),
                }),
            )
        };
        let mut cache = self.cache.lock().expect("project cache");
        if let Some(batch) = batch {
            cache.set_batch(batch);
        }
        cache.insert(span, file.clone());
        Ok(file)
    }

    fn read_verified(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.read(span)
    }
}

fn missing_revision() -> io::Error {
    io::Error::new(ErrorKind::NotFound, "S3 project revision is missing")
}

fn changed_origin() -> io::Error {
    invalid_data("S3 project revision has a changed origin")
}

struct RecordSuffix {
    bytes: Vec<u8>,
    size: u64,
    etag: String,
}

#[derive(Clone, Eq, PartialEq)]
struct Origin {
    size: u64,
    payload_size: u64,
    etag: Arc<str>,
}

struct RevisionRecord {
    index: RevisionIndex,
    body: RecordBody,
}

struct RecordBody {
    origin: Origin,
    key: String,
    tail: Vec<u8>,
}

impl RecordBody {
    fn tail_start(&self) -> u64 {
        self.origin.size - self.tail.len() as u64
    }

    fn tail_range(&self, range: Range<u64>) -> io::Result<&[u8]> {
        let offset = self.tail_start();
        let start = range
            .start
            .checked_sub(offset)
            .ok_or_else(|| invalid_data("S3 project range precedes the suffix"))?;
        self.tail
            .get(start as usize..(range.end - offset) as usize)
            .ok_or_else(|| invalid_data("S3 project range exceeds the suffix"))
    }

    fn observe_spans(&self, snapshot: &Snapshot) -> io::Result<Vec<(Span, Arc<[u8]>)>> {
        let mut observed = Vec::new();
        let mut remaining = SUFFIX_BYTES;
        for entry in snapshot.tree.values() {
            let Entry::File { blob, .. } = entry else {
                continue;
            };
            for part in blob.parts() {
                let Blob::Stored(span) = part else {
                    continue;
                };
                if span.revision != snapshot.revision
                    || span.offset < self.tail_start()
                    || span.size > remaining as u64
                {
                    continue;
                }
                let bytes = self.tail_range(span.offset..span.offset + span.size)?;
                verify_span(*span, bytes)?;
                observed.push((*span, Arc::from(bytes)));
                remaining -= bytes.len();
            }
        }
        Ok(observed)
    }
}

#[derive(Default)]
struct PageObservations {
    pages: Vec<(DecodedPage, Origin)>,
    origins: Vec<(u64, Origin)>,
}

struct ReadBatch {
    revision: u64,
    offset: u64,
    max_span_size: u64,
    bytes: Arc<[u8]>,
}

impl ReadBatch {
    fn range(&self, span: Span) -> Option<Range<usize>> {
        if span.revision != self.revision || span.size > self.max_span_size {
            return None;
        }
        let start = span.offset.checked_sub(self.offset)?;
        let end = start + span.size;
        (end <= self.bytes.len() as u64).then_some(start as usize..end as usize)
    }
}

enum CacheHit {
    Verified(Arc<[u8]>),
    Batch {
        bytes: Arc<[u8]>,
        range: Range<usize>,
    },
}

struct ChunkScan {
    last: Span,
    adjacent: bool,
}

struct PageSource {
    origin: Origin,
    pages: usize,
}

struct ProjectCache {
    origins: LruCache<u64, Origin>,
    spans: LruCache<Span, Arc<[u8]>>,
    batch: Option<ReadBatch>,
    chunk_scan: Option<ChunkScan>,
    span_bytes: usize,
    accepted_root: Option<Arc<PageRoot>>,
    pages: LruCache<PageDescriptor, DecodedPage>,
    page_sources: HashMap<u64, PageSource>,
    page_bytes: usize,
}

impl ProjectCache {
    fn new() -> Self {
        Self {
            origins: LruCache::new(CACHED_ORIGINS.try_into().expect("positive cache capacity")),
            spans: LruCache::unbounded(),
            batch: None,
            chunk_scan: None,
            span_bytes: 0,
            accepted_root: None,
            pages: LruCache::unbounded(),
            page_sources: HashMap::new(),
            page_bytes: 0,
        }
    }

    fn accept_root(&mut self, root: PageRoot) {
        if self
            .accepted_root
            .as_ref()
            .is_none_or(|current| current.revision() <= root.revision())
        {
            self.accepted_root = Some(Arc::new(root));
        }
    }

    fn known_origin(&self, revision: u64) -> Option<&Origin> {
        self.page_sources
            .get(&revision)
            .map(|source| &source.origin)
            .or_else(|| self.origins.peek(&revision))
    }

    fn check_origin(&self, revision: u64, origin: &Origin) -> io::Result<()> {
        if self
            .known_origin(revision)
            .is_some_and(|known| known != origin)
        {
            return Err(changed_origin());
        }
        Ok(())
    }

    fn get_page(&mut self, descriptor: &PageDescriptor) -> Option<(DecodedPage, Origin)> {
        let page = self.pages.get(descriptor)?;
        let source = &self.page_sources[&descriptor.revision()];
        Some((page.clone(), source.origin.clone()))
    }

    fn insert_page(&mut self, page: DecodedPage, origin: &Origin) {
        let bytes = cached_page_bytes(&page, page.descriptor(), origin);
        if bytes > PAGE_CACHE_BYTES || self.pages.get(page.descriptor()).is_some() {
            return;
        }
        while self.page_bytes + bytes > PAGE_CACHE_BYTES || self.pages.len() >= CACHED_PAGES {
            let (descriptor, evicted) = self
                .pages
                .pop_lru()
                .expect("page cache has evictable bytes");
            let revision = descriptor.revision();
            let source = self
                .page_sources
                .get_mut(&revision)
                .expect("cached page source");
            self.page_bytes -= cached_page_bytes(&evicted, &descriptor, &source.origin);
            source.pages -= 1;
            if source.pages == 0 {
                self.page_sources.remove(&revision);
            }
        }
        self.page_bytes += bytes;
        let descriptor = page.descriptor().clone();
        self.page_sources
            .entry(descriptor.revision())
            .or_insert_with(|| PageSource {
                origin: origin.clone(),
                pages: 0,
            })
            .pages += 1;
        self.pages.put(descriptor, page);
    }

    fn observe_read(&mut self, span: Span) -> bool {
        if span.size != CHUNK_BYTES as u64 {
            self.chunk_scan = None;
            return false;
        }
        if self
            .chunk_scan
            .as_ref()
            .is_some_and(|scan| scan.last == span)
        {
            return false;
        }
        let adjacent = self.chunk_scan.as_ref().is_some_and(|scan| {
            scan.last.revision == span.revision && scan.last.offset + scan.last.size == span.offset
        });
        let read_ahead = adjacent && self.chunk_scan.as_ref().is_some_and(|scan| scan.adjacent);
        self.chunk_scan = Some(ChunkScan {
            last: span,
            adjacent,
        });
        read_ahead
    }

    fn get(&mut self, span: Span) -> Option<CacheHit> {
        if let Some(bytes) = self.spans.get(&span) {
            return Some(CacheHit::Verified(bytes.clone()));
        }
        let batch = self.batch.as_ref()?;
        Some(CacheHit::Batch {
            range: batch.range(span)?,
            bytes: batch.bytes.clone(),
        })
    }

    fn set_batch(&mut self, batch: ReadBatch) {
        self.batch = Some(batch);
        self.reserve(0);
    }

    fn insert(&mut self, span: Span, bytes: Arc<[u8]>) {
        if self.spans.get(&span).is_some() {
            return;
        }
        self.reserve(bytes.len());
        self.span_bytes += bytes.len();
        self.spans.put(span, bytes);
    }

    fn reserve(&mut self, bytes: usize) {
        let batch_size = self.batch.as_ref().map_or(0, |batch| batch.bytes.len());
        while self.span_bytes + batch_size + bytes > CACHE_BYTES || self.spans.len() >= CACHED_SPANS
        {
            let (_, evicted) = self
                .spans
                .pop_lru()
                .expect("project cache contains evictable bytes");
            self.span_bytes -= evicted.len();
        }
    }
}

fn cached_page_bytes(page: &DecodedPage, descriptor: &PageDescriptor, origin: &Origin) -> usize {
    page.retained_bytes()
        + descriptor.retained_bytes()
        + size_of::<PageSource>()
        + origin.etag.len()
}
