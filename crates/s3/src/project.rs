use std::{
    borrow::Cow,
    collections::HashMap,
    fmt,
    io::{self, ErrorKind},
    ops::Range,
    str::FromStr,
    sync::{Arc, Mutex, OnceLock, Weak},
};

use aws_sdk_s3::primitives::ByteStream;
use lru::LruCache;
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, IndexPublish, MAX_PENDING_BYTES, ProjectRoot, Publish, ReadMode,
    Snapshot, Span, Store, verify_span,
};
use nessa_storage_records::{
    DecodedPage, MAX_PAGE_BYTES, MAX_RECORD_BYTES, PageDescriptor, PageRoot, RevisionIndex,
    decode_revision, encode_revision, index_size, is_paged,
};

use crate::aws::{
    AwsTransport, RequirePartialContent, S3Settings, invalid_data, is_strong_etag, range_body,
    request_error,
};

mod claim;
mod fetch;
mod fork;
mod index;

#[cfg(test)]
mod tests;

use claim::{CLAIM_BYTES, CLAIM_SUFFIX};
use fork::ForkHistory;

pub use fork::Fork;

const REVISION_PREFIX: &str = "/.nessa/revisions/";
const REVISION_KEY_DIGITS: usize = 20;
const SUFFIX_BYTES: usize = 65_536;
const CACHED_SPANS: usize = 16_384;
const CACHED_PAGES: usize = 1024;
const CACHED_ORIGINS: usize = 1024;
const SMALL_FILE_BYTES: u64 = 16 * 1024;
const SMALL_WINDOW_BYTES: u64 = 256 * 1024;
const SMALL_WINDOWS: usize = 8;
const CHUNK_BATCH_BYTES: u64 = 1024 * 1024;

const BYTES_PER_MIB: usize = 1024 * 1024;
const MAX_CACHE_MIB: u16 = 1024;

/// Retained S3 project index pages and payload, configured in MiB.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProjectCacheBudget(u16);

impl Default for ProjectCacheBudget {
    fn default() -> Self {
        Self(48)
    }
}

impl FromStr for ProjectCacheBudget {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        value
            .parse::<u16>()
            .ok()
            .filter(|&mib| mib <= MAX_CACHE_MIB)
            .map(Self)
            .ok_or("cache size must be an integer from 0 to 1024 MiB")
    }
}

impl fmt::Display for ProjectCacheBudget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl ProjectCacheBudget {
    fn partition_bytes(self) -> (usize, usize) {
        let total = usize::from(self.0) * BYTES_PER_MIB;
        let pages = total / 3;
        (pages, total - pages)
    }
}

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
    validate_revision_key(location)
}

fn validate_revision_key(location: &ObjectLocation) -> io::Result<()> {
    let uri = format!(
        "s3://{}/{}{REVISION_PREFIX}{:020}",
        location.bucket(),
        location.key(),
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
    history: Option<ForkHistory>,
    claim_key: String,
    admitted: OnceLock<[u8; CLAIM_BYTES]>,
    cache: Mutex<ProjectCache>,
    payload_gets: fetch::PayloadGets,
}

impl S3Project {
    pub fn open(location: &ObjectLocation, settings: &S3Settings) -> io::Result<Self> {
        Self::open_with_cache_budget(location, settings, ProjectCacheBudget::default())
    }

    /// Opens an S3 project with the supplied read cache budget.
    pub fn open_with_cache_budget(
        location: &ObjectLocation,
        settings: &S3Settings,
        budget: ProjectCacheBudget,
    ) -> io::Result<Self> {
        validate_project_location(location)?;
        Ok(Self::with_transport(
            location,
            AwsTransport::from_settings(settings, location.bucket())?,
            budget,
        ))
    }

    pub(super) fn with_transport(
        location: &ObjectLocation,
        transport: AwsTransport,
        budget: ProjectCacheBudget,
    ) -> Self {
        Self {
            transport,
            bucket: location.bucket().to_owned(),
            prefix: format!("{}{REVISION_PREFIX}", location.key()),
            history: None,
            claim_key: format!("{}{CLAIM_SUFFIX}", location.key()),
            admitted: OnceLock::new(),
            cache: Mutex::new(ProjectCache::new(budget)),
            payload_gets: fetch::PayloadGets::default(),
        }
    }

    fn key(&self, revision: u64) -> String {
        let prefix = match &self.history {
            Some(history) if revision <= history.base.get() => &history.prefix,
            _ => &self.prefix,
        };
        format!("{prefix}{:020}", u64::MAX - revision)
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
        let base = self.history.as_ref().map(|history| history.base.get());

        self.transport.runtime.run(async move {
            let response = request
                .send()
                .await
                .map_err(|error| request_error("project LIST", error))?;
            match response.contents() {
                [] if response.is_truncated() != Some(true) => Ok(base),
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
                        .filter(|revision| *revision > base.unwrap_or(0))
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
        self.suffix(&key)?
            .map(|suffix| self.decode_index(revision, key, suffix))
            .transpose()
    }

    fn decode_index(
        &self,
        revision: u64,
        key: String,
        suffix: RecordSuffix,
    ) -> io::Result<RevisionRecord> {
        let RecordSuffix {
            bytes: tail,
            size,
            etag,
        } = suffix;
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
        let metadata = if metadata_size > tail.len() {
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
            Cow::Owned(prefix)
        } else {
            Cow::Borrowed(tail.as_slice())
        };
        let index = decode_revision(&metadata, size, revision)?;
        let payload_size = match &index {
            RevisionIndex::Flat(_) => metadata_start,
            RevisionIndex::Paged(root) => root.payload_size(),
        };
        Ok(RevisionRecord {
            index,
            body: RecordBody {
                origin: Arc::new(Origin {
                    size,
                    payload_size,
                    etag: etag.into(),
                }),
                key,
                tail,
            },
        })
    }

    fn load_revision(&self, revision: u64) -> io::Result<Option<Snapshot>> {
        let Some(record) = self.load_index(revision)? else {
            return Ok(None);
        };
        let mut pages = PageObservations::default();
        let (snapshot, root) = match record.index {
            RevisionIndex::Flat(snapshot) => (snapshot, None),
            RevisionIndex::Paged(root) => {
                root.check_materializable()?;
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
            cache.accept_root(Arc::new(root));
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
            let bytes = self.page_batch(body, start..end)?;
            for &(index, page) in batch {
                let page = root.decode_page(page, bytes.page(page)?)?;
                observed.pages.push((page.clone(), body.origin.clone()));
                decoded[index] = Some(page);
            }
            missing = remaining;
        }
        Ok(())
    }

    fn page_batch<'a>(&self, body: &'a RecordBody, range: Range<u64>) -> io::Result<PageBatch<'a>> {
        let tail_start = body.tail_start();
        let start = range.start;
        let bytes = if start >= tail_start {
            Cow::Borrowed(body.tail_range(range)?)
        } else {
            let fetch_end = range.end.min(tail_start);
            let mut bytes = self.transport.read_range(
                &self.bucket,
                &body.key,
                &body.origin.etag,
                start..fetch_end,
                body.origin.size,
            )?;
            if fetch_end < range.end {
                bytes.extend_from_slice(body.tail_range(fetch_end..range.end)?);
            }
            Cow::Owned(bytes)
        };
        Ok(PageBatch { start, bytes })
    }

    fn payload_origin(
        &self,
        revision: u64,
        demands: impl IntoIterator<Item = (Span, u64)>,
    ) -> io::Result<Arc<Origin>> {
        let record = self.load_index(revision)?.ok_or_else(missing_revision)?;
        let body = record.body;
        let spans = match &record.index {
            RevisionIndex::Flat(snapshot) => body.observe_spans(snapshot)?,
            RevisionIndex::Paged(_) => {
                let mut spans = Vec::new();
                let mut remaining = SUFFIX_BYTES;
                for (span, end) in demands {
                    if span.offset < body.tail_start()
                        || end > body.origin.payload_size
                        || span.size > remaining as u64
                    {
                        continue;
                    }
                    let bytes = body.tail_range(span.offset..end)?;
                    verify_span(span, bytes)?;
                    spans.push((span, Arc::from(bytes)));
                    remaining -= bytes.len();
                }
                spans
            }
        };
        let mut cache = self.cache.lock().expect("project cache");
        cache.check_origin(revision, &body.origin)?;
        cache.origins.put(revision, body.origin.clone());
        for (span, bytes) in spans {
            cache.insert(span, bytes);
        }
        Ok(body.origin)
    }

    fn verify_cached_span<'a>(
        &self,
        span: Span,
        bytes: &[u8],
        sources: impl Iterator<Item = &'a Arc<[u8]>> + Clone,
    ) -> io::Result<()> {
        verify_span(span, bytes).inspect_err(|_| {
            self.cache
                .lock()
                .expect("project cache")
                .invalidate_batches(sources);
        })
    }

    fn cached_span(&self, span: Span, hit: Option<CacheHit>) -> io::Result<Option<Arc<[u8]>>> {
        let file: Arc<[u8]> = match hit {
            Some(CacheHit::Verified(bytes)) => return Ok(Some(bytes)),
            Some(CacheHit::Batch { bytes, range }) => {
                let file = &bytes[range];
                self.verify_cached_span(span, file, std::iter::once(&bytes))?;
                Arc::from(file)
            }
            Some(CacheHit::Joined {
                left,
                start,
                right,
                end,
            }) => {
                let file = [&left[start..], &right[..end]].concat();
                self.verify_cached_span(span, &file, [&left, &right].into_iter())?;
                file.into()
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

impl S3Project {
    fn put_record(&self, revision: u64, bytes: Vec<u8>) -> io::Result<Option<String>> {
        if self
            .history
            .as_ref()
            .is_some_and(|history| revision <= history.base.get())
        {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "fork revision must be newer than its base",
            ));
        }
        if self.admitted.get().is_none() {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "claim the project before publishing a revision",
            ));
        }
        let request = self
            .transport
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.key(revision))
            .if_none_match("*")
            .body(ByteStream::from(bytes));
        self.transport.runtime.run(async move {
            match request.send().await {
                Ok(response) => response
                    .e_tag()
                    .filter(|etag| is_strong_etag(etag))
                    .map(|etag| Some(etag.to_owned()))
                    .ok_or_else(|| invalid_data("S3 project PUT is missing a strong ETag")),
                Err(error)
                    if error
                        .raw_response()
                        .is_some_and(|response| response.status().as_u16() == 412) =>
                {
                    Ok(None)
                }
                Err(error) => Err(request_error("project PUT", error)),
            }
        })
    }

    fn put_paged(&self, root: &PageRoot, bytes: Vec<u8>) -> io::Result<Option<RecordBody>> {
        let revision = root.revision();
        let size = bytes.len() as u64;
        let tail = bytes[bytes.len().saturating_sub(SUFFIX_BYTES)..].to_vec();
        let Some(etag) = self.put_record(revision, bytes)? else {
            return Ok(None);
        };
        Ok(Some(RecordBody {
            origin: Arc::new(Origin {
                size,
                payload_size: root.payload_size(),
                etag: etag.into(),
            }),
            key: self.key(revision),
            tail,
        }))
    }

    fn publish_full(&self, candidate: &Snapshot) -> io::Result<Option<WrittenRevision>> {
        let previous = self
            .cache
            .lock()
            .expect("project cache")
            .accepted_root
            .clone()
            .filter(|root| root.revision() < candidate.revision);
        let (bytes, stored, root) = encode_revision(candidate, previous.as_deref())?;
        let root = root.map(Arc::new);
        let body = match root.as_ref() {
            Some(root) => match self.put_paged(root, bytes)? {
                Some(body) => Some(body),
                None => return Ok(None),
            },
            None => {
                if self.put_record(candidate.revision, bytes)?.is_none() {
                    return Ok(None);
                }
                None
            }
        };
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
        if let Some(root) = &root {
            cache.accept_root(root.clone());
        }
        Ok(Some(WrittenRevision {
            stored,
            paged: root.zip(body),
        }))
    }
}

impl Store for S3Project {
    fn claim(&self, owner_id: Option<[u8; 32]>) -> io::Result<()> {
        self.claim_writes(owner_id)
    }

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
        match self.publish_full(candidate)? {
            Some(written) => Ok(Publish::Created(written.stored)),
            None => Ok(Publish::Occupied),
        }
    }

    fn publish_root(self: Arc<Self>, candidate: &Snapshot) -> io::Result<IndexPublish> {
        match self.publish_full(candidate)? {
            Some(written) => {
                let root = match written.paged {
                    Some((root, body)) => self.paged_index(root, body)?,
                    None => ProjectRoot::Flat(written.stored),
                };
                Ok(IndexPublish::Created(root))
            }
            None => Ok(IndexPublish::Occupied),
        }
    }

    fn open_index(self: Arc<Self>, revision: Option<u64>) -> io::Result<Option<ProjectRoot>> {
        let (revision, latest) = match revision {
            Some(0) => return Ok(None),
            Some(revision) => (revision, false),
            None => match self.latest_revision()? {
                Some(revision) => (revision, true),
                None => return Ok(Some(ProjectRoot::Flat(Snapshot::empty()))),
            },
        };
        let key = self.key(revision);
        let Some(suffix) = self.suffix(&key)? else {
            return if latest {
                Err(missing_revision())
            } else {
                Ok(None)
            };
        };
        if let Some(root) = self.reuse_index(revision, &suffix)? {
            return Ok(Some(root));
        }
        let record = self.decode_index(revision, key, suffix)?;
        let body = record.body;
        match record.index {
            RevisionIndex::Paged(root) => self.paged_index(Arc::new(root), body).map(Some),
            RevisionIndex::Flat(snapshot) => {
                let spans = body.observe_spans(&snapshot)?;
                let mut cache = self.cache.lock().expect("project cache");
                cache.check_origin(revision, &body.origin)?;
                cache.origins.put(revision, body.origin);
                for (span, bytes) in spans {
                    cache.insert(span, bytes);
                }
                Ok(Some(ProjectRoot::Flat(snapshot)))
            }
        }
    }

    fn read(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.read_span(span, ReadMode::Adaptive)
    }

    fn independent_reads(&self, left: Span, right: Span) -> bool {
        if left.size == CHUNK_BYTES as u64 || right.size == CHUNK_BYTES as u64 {
            return false;
        }
        left.revision != right.revision
            || (!small_window_intersects(left, right) && !small_window_intersects(right, left))
    }

    fn read_verified(&self, span: Span) -> io::Result<Arc<[u8]>> {
        self.read(span)
    }

    fn read_verified_batch(&self, spans: &[Span], mode: ReadMode) -> io::Result<Vec<Arc<[u8]>>> {
        self.read_spans(spans, mode)
    }

    fn estimate_search_read(
        &self,
        span: Span,
        following: &[Span],
        complete: bool,
    ) -> Option<ReadMode> {
        let origin = self.cached_origin(span.revision)?;
        fetch::estimate_search_read(span, following, complete, origin.payload_size)
    }

    fn can_merge_search(&self, spans: &[Span]) -> bool {
        fetch::can_merge_search(spans)
    }

    fn read_search_batch(&self, spans: &[Span]) -> io::Result<Vec<Arc<[u8]>>> {
        self.read_search_spans(spans)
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

struct WrittenRevision {
    stored: Snapshot,
    paged: Option<(Arc<PageRoot>, RecordBody)>,
}

struct RevisionRecord {
    index: RevisionIndex,
    body: RecordBody,
}

struct RecordBody {
    origin: Arc<Origin>,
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
    pages: Vec<(DecodedPage, Arc<Origin>)>,
    origins: Vec<(u64, Arc<Origin>)>,
}

struct PageBatch<'a> {
    start: u64,
    bytes: Cow<'a, [u8]>,
}

impl PageBatch<'_> {
    fn page(&self, page: &PageDescriptor) -> io::Result<&[u8]> {
        let offset = page
            .offset()
            .checked_sub(self.start)
            .ok_or_else(|| invalid_data("S3 project page precedes its batch"))?
            as usize;
        self.bytes
            .get(offset..offset + page.size() as usize)
            .ok_or_else(|| invalid_data("S3 project page exceeds its batch"))
    }
}

fn small_window_offset(offset: u64) -> u64 {
    offset / SMALL_WINDOW_BYTES * SMALL_WINDOW_BYTES
}

fn small_window_start(span: Span, end: u64) -> Option<u64> {
    let start = small_window_offset(span.offset);
    ((1..=SMALL_FILE_BYTES).contains(&span.size) && end.checked_sub(start)? <= SMALL_WINDOW_BYTES)
        .then_some(start)
}

fn small_window_intersects(span: Span, demand: Span) -> bool {
    let Some(start) = span
        .offset
        .checked_add(span.size)
        .and_then(|end| small_window_start(span, end))
    else {
        return false;
    };
    demand.offset < start.saturating_add(SMALL_WINDOW_BYTES)
        && demand.offset.saturating_add(demand.size) > start
}

struct ReadBatch {
    revision: u64,
    offset: u64,
    max_span_size: u64,
    bytes: Arc<[u8]>,
}

impl ReadBatch {
    fn hit(&self, span: Span) -> Option<CacheHit> {
        if span.revision != self.revision || span.size > self.max_span_size {
            return None;
        }
        let start = span.offset.checked_sub(self.offset)?;
        let end = start.checked_add(span.size)?;
        (end <= self.bytes.len() as u64).then(|| CacheHit::Batch {
            bytes: self.bytes.clone(),
            range: start as usize..end as usize,
        })
    }
}

struct CachedBatch {
    batch: ReadBatch,
    origin: Arc<Origin>,
}

enum CacheHit {
    Verified(Arc<[u8]>),
    Batch {
        bytes: Arc<[u8]>,
        range: Range<usize>,
    },
    Joined {
        left: Arc<[u8]>,
        start: usize,
        right: Arc<[u8]>,
        end: usize,
    },
}

struct ChunkScan {
    last: Span,
    adjacent: u32,
}

struct PageSource {
    origin: Arc<Origin>,
    pages: usize,
}

struct ProjectCache {
    page_byte_limit: usize,
    payload_byte_limit: usize,
    origins: LruCache<u64, Arc<Origin>>,
    pins: HashMap<u64, Weak<Origin>>,
    indices: HashMap<u64, Weak<index::S3Index>>,
    spans: LruCache<Span, Arc<[u8]>>,
    chunk_batch: Option<CachedBatch>,
    chunk_scan: Option<ChunkScan>,
    small_windows: LruCache<(u64, u64), CachedBatch>,
    window_bytes: usize,
    span_bytes: usize,
    accepted_root: Option<Arc<PageRoot>>,
    pages: LruCache<PageDescriptor, DecodedPage>,
    page_sources: HashMap<u64, PageSource>,
    page_bytes: usize,
}

impl ProjectCache {
    fn new(budget: ProjectCacheBudget) -> Self {
        let (page_byte_limit, payload_byte_limit) = budget.partition_bytes();
        Self {
            page_byte_limit,
            payload_byte_limit,
            origins: LruCache::new(CACHED_ORIGINS.try_into().expect("positive cache capacity")),
            pins: HashMap::new(),
            indices: HashMap::new(),
            spans: LruCache::unbounded(),
            chunk_batch: None,
            chunk_scan: None,
            small_windows: LruCache::new(
                SMALL_WINDOWS.try_into().expect("positive window capacity"),
            ),
            window_bytes: 0,
            span_bytes: 0,
            accepted_root: None,
            pages: LruCache::unbounded(),
            page_sources: HashMap::new(),
            page_bytes: 0,
        }
    }

    fn accept_root(&mut self, root: Arc<PageRoot>) {
        if self
            .accepted_root
            .as_ref()
            .is_none_or(|current| current.revision() <= root.revision())
        {
            self.accepted_root = Some(root);
        }
    }

    fn known_origin(&self, revision: u64) -> Option<Arc<Origin>> {
        self.pins
            .get(&revision)
            .and_then(Weak::upgrade)
            .or_else(|| {
                self.page_sources
                    .get(&revision)
                    .map(|source| source.origin.clone())
            })
            .or_else(|| self.origins.peek(&revision).cloned())
            .or_else(|| {
                self.chunk_batch
                    .as_ref()
                    .filter(|batch| batch.batch.revision == revision)
                    .map(|batch| batch.origin.clone())
            })
            .or_else(|| {
                self.small_windows
                    .iter()
                    .find(|((source, _), _)| *source == revision)
                    .map(|(_, window)| window.origin.clone())
            })
    }

    fn pin_origin(&mut self, revision: u64, origin: &Arc<Origin>) -> io::Result<Arc<Origin>> {
        self.check_origin(revision, origin)?;
        if let Some(pinned) = self.pins.get(&revision).and_then(Weak::upgrade) {
            return Ok(pinned);
        }
        self.pins.retain(|_, pin| pin.strong_count() > 0);
        self.pins.insert(revision, Arc::downgrade(origin));
        self.origins.put(revision, origin.clone());
        Ok(origin.clone())
    }

    fn check_origin(&self, revision: u64, origin: &Origin) -> io::Result<()> {
        if self
            .known_origin(revision)
            .is_some_and(|known| known.as_ref() != origin)
        {
            return Err(changed_origin());
        }
        Ok(())
    }

    fn get_page(&mut self, descriptor: &PageDescriptor) -> Option<(DecodedPage, Arc<Origin>)> {
        let page = self.pages.get(descriptor)?;
        let source = &self.page_sources[&descriptor.revision()];
        Some((page.clone(), source.origin.clone()))
    }

    fn insert_page(&mut self, page: DecodedPage, origin: &Arc<Origin>) {
        let bytes = cached_page_bytes(&page, page.descriptor(), origin);
        if bytes > self.page_byte_limit || self.pages.get(page.descriptor()).is_some() {
            return;
        }
        while self.page_bytes + bytes > self.page_byte_limit || self.pages.len() >= CACHED_PAGES {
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

    fn observe_read(&mut self, span: Span) -> u64 {
        if self.payload_byte_limit == 0 {
            return 0;
        }
        if span.size != CHUNK_BYTES as u64 {
            self.chunk_scan = None;
            return 0;
        }
        if self
            .chunk_scan
            .as_ref()
            .is_some_and(|scan| scan.last == span)
        {
            return 0;
        }
        let adjacent = self
            .chunk_scan
            .as_ref()
            .filter(|scan| {
                scan.last.revision == span.revision
                    && scan.last.offset + scan.last.size == span.offset
            })
            .map_or(0, |scan| (scan.adjacent + 1).min(4));
        self.chunk_scan = Some(ChunkScan {
            last: span,
            adjacent,
        });
        let read_ahead = match adjacent {
            0 | 1 => 0,
            2 => CHUNK_BATCH_BYTES / 4,
            3 => CHUNK_BATCH_BYTES / 2,
            _ => CHUNK_BATCH_BYTES,
        };
        let available = self.payload_byte_limit - self.window_bytes;
        if read_ahead <= available as u64 {
            read_ahead
        } else {
            0
        }
    }

    fn get(&mut self, span: Span) -> Option<CacheHit> {
        if let Some(bytes) = self.spans.get(&span) {
            return Some(CacheHit::Verified(bytes.clone()));
        }
        if let Some(hit) = self
            .chunk_batch
            .as_ref()
            .and_then(|batch| batch.batch.hit(span))
        {
            return Some(hit);
        }
        if span.size == 0 {
            return None;
        }
        let start = small_window_offset(span.offset);
        let boundary = start.checked_add(SMALL_WINDOW_BYTES)?;
        let end = span.offset.checked_add(span.size)?;
        let left = self.small_windows.get(&(span.revision, start))?;
        if end <= boundary {
            return left.batch.hit(span);
        }
        if span.size > CHUNK_BYTES as u64 || left.batch.bytes.len() as u64 != SMALL_WINDOW_BYTES {
            return None;
        }
        let left_bytes = left.batch.bytes.clone();
        let origin = left.origin.clone();
        let right = self.small_windows.get(&(span.revision, boundary))?;
        let end = (end - boundary) as usize;
        if origin != right.origin || end > right.batch.bytes.len() {
            return None;
        }
        Some(CacheHit::Joined {
            left: left_bytes,
            start: (span.offset - start) as usize,
            right: right.batch.bytes.clone(),
            end,
        })
    }

    fn invalidate_batches<'a>(&mut self, sources: impl Iterator<Item = &'a Arc<[u8]>> + Clone) {
        let contributed = |batch: &CachedBatch| {
            sources
                .clone()
                .any(|bytes| Arc::ptr_eq(bytes, &batch.batch.bytes))
        };
        if self.chunk_batch.as_ref().is_some_and(contributed) {
            self.chunk_batch = None;
        }
        let invalid: Vec<_> = self
            .small_windows
            .iter()
            .filter(|(_, batch)| contributed(batch))
            .map(|(key, _)| *key)
            .collect();
        for key in invalid {
            let batch = self.small_windows.pop(&key).expect("invalid cache window");
            self.window_bytes -= batch.batch.bytes.len();
        }
    }

    fn set_chunk_batch(&mut self, batch: ReadBatch, origin: Arc<Origin>) -> io::Result<()> {
        self.check_origin(batch.revision, &origin)?;
        let buffered = self.window_bytes + batch.bytes.len();
        if self.reserve(buffered, 0) {
            self.chunk_batch = Some(CachedBatch { batch, origin });
        }
        Ok(())
    }

    fn available_window_bytes(&self) -> usize {
        self.payload_byte_limit - Self::batch_bytes(self.chunk_batch.as_ref())
    }

    fn set_small_window(&mut self, batch: ReadBatch, origin: Arc<Origin>) -> io::Result<()> {
        self.check_origin(batch.revision, &origin)?;
        let available = self.available_window_bytes();
        if self.payload_byte_limit == 0 || batch.bytes.len() > available {
            return Ok(());
        }
        let remaining = available - batch.bytes.len();
        let key = (batch.revision, batch.offset);
        if let Some(replaced) = self.small_windows.pop(&key) {
            self.window_bytes -= replaced.batch.bytes.len();
        }
        while self.window_bytes > remaining || self.small_windows.len() >= SMALL_WINDOWS {
            let (_, evicted) = self.small_windows.pop_lru().expect("evictable window");
            self.window_bytes -= evicted.batch.bytes.len();
        }
        self.window_bytes += batch.bytes.len();
        let buffered = self.window_bytes + Self::batch_bytes(self.chunk_batch.as_ref());
        self.reserve(buffered, 0);
        self.small_windows.put(key, CachedBatch { batch, origin });
        Ok(())
    }

    fn insert(&mut self, span: Span, bytes: Arc<[u8]>) {
        let buffered = self.window_bytes + Self::batch_bytes(self.chunk_batch.as_ref());
        if self.spans.get(&span).is_some() || !self.reserve(buffered, bytes.len()) {
            return;
        }
        self.span_bytes += bytes.len();
        self.spans.put(span, bytes);
    }

    fn batch_bytes(batch: Option<&CachedBatch>) -> usize {
        batch.map_or(0, |entry| entry.batch.bytes.len())
    }

    fn reserve(&mut self, buffered: usize, incoming_span: usize) -> bool {
        if self.payload_byte_limit == 0 {
            return false;
        }
        let Some(remaining) = self
            .payload_byte_limit
            .checked_sub(buffered + incoming_span)
        else {
            return false;
        };
        while self.span_bytes > remaining || self.spans.len() >= CACHED_SPANS {
            let (_, evicted) = self
                .spans
                .pop_lru()
                .expect("project cache contains evictable bytes");
            self.span_bytes -= evicted.len();
        }
        true
    }
}

fn cached_page_bytes(page: &DecodedPage, descriptor: &PageDescriptor, origin: &Origin) -> usize {
    page.retained_bytes()
        + descriptor.retained_bytes()
        + size_of::<PageSource>()
        + origin.etag.len()
}
