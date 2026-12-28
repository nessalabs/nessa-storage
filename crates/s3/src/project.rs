use std::{
    io::{self, ErrorKind},
    ops::Range,
    sync::{Arc, Mutex},
};

use aws_sdk_s3::primitives::ByteStream;
use lru::LruCache;
use nessa_storage_core::ObjectLocation;
use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, MAX_ENTRIES, MAX_PENDING_BYTES, MAX_WHOLE_BYTES, Publish, Snapshot,
    Span, Store, verify_span,
};
use nessa_storage_records::{MAX_INDEX_BYTES, decode, encode, index_size};

use crate::aws::{
    AwsTransport, RequirePartialContent, S3Settings, invalid_data, is_strong_etag, range_body,
    request_error,
};

const REVISION_PREFIX: &str = "/.nessa/revisions/";
const REVISION_KEY_DIGITS: usize = 20;
const SUFFIX_BYTES: usize = 65_536;
const MAX_RECORD_BYTES: u64 = (MAX_PENDING_BYTES + MAX_INDEX_BYTES + size_of::<u64>()) as u64;
const CACHE_BYTES: usize = 32 * 1024 * 1024;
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
                .filter(|size| (size_of::<u64>() as u64..=MAX_RECORD_BYTES).contains(size))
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

    fn load_revision(&self, revision: u64) -> io::Result<Option<(Snapshot, Origin)>> {
        let key = self.key(revision);
        let Some(RecordSuffix {
            bytes: mut tail,
            size,
            etag,
        }) = self.suffix(&key)?
        else {
            return Ok(None);
        };
        let metadata_size = index_size(&tail)?;
        let payload_size = size
            .checked_sub(metadata_size as u64)
            .filter(|size| *size <= MAX_PENDING_BYTES as u64)
            .ok_or_else(|| invalid_data("S3 project index exceeds object size"))?;
        if metadata_size > tail.len() {
            let tail_start = size - tail.len() as u64;
            let mut prefix = self.transport.read_range(
                &self.bucket,
                &key,
                &etag,
                payload_size..tail_start,
                size,
            )?;
            prefix
                .try_reserve_exact(tail.len())
                .map_err(io::Error::other)?;
            prefix.extend_from_slice(&tail);
            tail = prefix;
        }
        let snapshot = decode(&tail, size, revision)?;
        let tail_start = size - tail.len() as u64;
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
                if span.revision != revision
                    || span.offset < tail_start
                    || span.size > remaining as u64
                {
                    continue;
                }
                let start = (span.offset - tail_start) as usize;
                let bytes = tail
                    .get(start..start + span.size as usize)
                    .ok_or_else(|| invalid_data("S3 project span exceeds the suffix"))?;
                verify_span(*span, bytes)?;
                observed.push((*span, Arc::from(bytes)));
                remaining -= bytes.len();
            }
        }
        let mut cache = self.cache.lock().expect("project cache");
        let origin = Origin {
            size,
            payload_size,
            etag,
        };
        cache.origins.put(revision, origin.clone());
        for (span, bytes) in observed {
            cache.insert(span, bytes);
        }
        Ok(Some((snapshot, origin)))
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
        Ok(self.load_revision(revision)?.map(|(snapshot, _)| snapshot))
    }

    fn publish(&self, candidate: &Snapshot) -> io::Result<Publish> {
        let (bytes, stored) = encode(candidate)?;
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
        let origin = self
            .cache
            .lock()
            .expect("project cache")
            .origins
            .get(&span.revision)
            .cloned();

        let origin = match origin {
            Some(origin) => origin,
            None => {
                let (_, origin) = self
                    .load_revision(span.revision)?
                    .ok_or_else(missing_revision)?;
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

struct RecordSuffix {
    bytes: Vec<u8>,
    size: u64,
    etag: String,
}

#[derive(Clone)]
struct Origin {
    size: u64,
    payload_size: u64,
    etag: String,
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

struct ProjectCache {
    origins: LruCache<u64, Origin>,
    spans: LruCache<Span, Arc<[u8]>>,
    batch: Option<ReadBatch>,
    chunk_scan: Option<ChunkScan>,
    span_bytes: usize,
}

impl ProjectCache {
    fn new() -> Self {
        Self {
            origins: LruCache::new(CACHED_ORIGINS.try_into().expect("positive cache capacity")),
            spans: LruCache::unbounded(),
            batch: None,
            chunk_scan: None,
            span_bytes: 0,
        }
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
        while self.span_bytes + batch_size + bytes > CACHE_BYTES || self.spans.len() >= MAX_ENTRIES
        {
            let (_, evicted) = self
                .spans
                .pop_lru()
                .expect("project cache contains evictable bytes");
            self.span_bytes -= evicted.len();
        }
    }
}
