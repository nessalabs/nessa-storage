use nessa_storage_project::{
    Blob, CHUNK_BYTES, Entry, MAX_AUTHOR_BYTES, MAX_CHUNKS, MAX_ENTRIES, MAX_FILE_BYTES,
    MAX_PATH_BYTES, MAX_PENDING_BYTES, MAX_WHOLE_BYTES, Pending, Snapshot, Span, Tree, chunks_blob,
    digest, validate_author, validate_tree,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::io::{self, Write};
use std::sync::Arc;

mod delta;
mod pages;
pub use delta::{decode_delta, encode_delta};
pub use pages::{
    DecodedPage, MAX_PAGE_BYTES, MAX_RECORD_BYTES, MAX_ROOT_BYTES, PageDescriptor, PageRoot,
    PageSource, RevisionIndex, decode_revision, encode_revision, index_size, is_paged,
    matches_spliced_revision, splice_revision,
};

pub const MAX_INDEX_BYTES: usize = MAX_ENTRIES * MAX_ENTRY_JSON_BYTES
    + MAX_CHUNKS * MAX_CHUNK_SPAN_JSON_BYTES
    + SNAPSHOT_JSON_BYTES;
pub const MAX_JOURNAL_BYTES: usize = MAX_JOURNAL_PAYLOAD + MAX_JOURNAL_INDEX + TRAILER_BYTES;

const TRAILER_BYTES: usize = size_of::<u64>();
const MAX_FLAT_RECORD_BYTES: usize = MAX_PENDING_BYTES + MAX_INDEX_BYTES + TRAILER_BYTES;
const MAX_JOURNAL_PAYLOAD: usize = 3 * MAX_PENDING_BYTES;
const MAX_JOURNAL_INDEX: usize = 3 * MAX_INDEX_BYTES + JOURNAL_JSON_BYTES;
const JSON_ESCAPE_BYTES: usize = br"\u0000".len();
const U64_JSON_BYTES: usize = u64::MAX.ilog10() as usize + 1;
const DIGEST_JSON_BYTES: usize = 64;
const MAX_IDENTITY_BYTES: usize = 256;
const MAX_FILE_CHUNKS: usize = MAX_FILE_BYTES / CHUNK_BYTES;
const MAX_SPAN_JSON_BYTES: usize = br#"{"revision":,"offset":,"size":,"digest":""},"#.len()
    + 3 * U64_JSON_BYTES
    + DIGEST_JSON_BYTES;
const MAX_CHUNK_SPAN_JSON_BYTES: usize =
    br#"[,,,""],"#.len() + 3 * U64_JSON_BYTES + DIGEST_JSON_BYTES;
const MAX_ENTRY_JSON_BYTES: usize = MAX_PATH_BYTES * JSON_ESCAPE_BYTES
    + br#"["",{"chunks":{"spans":[],"executable":false}}],"#.len()
    + MAX_SPAN_JSON_BYTES;
const SNAPSHOT_JSON_BYTES: usize =
    br#"{"revision":,"author":"","entries":[]}"#.len() + U64_JSON_BYTES + MAX_AUTHOR_BYTES;
const JOURNAL_JSON_BYTES: usize = br#"{"identity":"","base":,"local":[],"attempt":}"#.len()
    + MAX_IDENTITY_BYTES * JSON_ESCAPE_BYTES
    + br#","sparse_base":"""#.len()
    + DIGEST_JSON_BYTES;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSnapshot {
    revision: u64,
    author: String,
    #[serde(deserialize_with = "read_entries")]
    entries: WireTree,
}

type WireTree = Vec<(String, WireEntry)>;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum WireEntry {
    Directory,
    File {
        span: WireSpan,
        executable: bool,
    },
    Chunks {
        #[serde(deserialize_with = "read_spans")]
        spans: Vec<WireChunkSpan>,
        executable: bool,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSpan {
    revision: u64,
    offset: u64,
    size: u64,
    #[serde(with = "hex_digest")]
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct WireChunkSpan(u64, u64, u64, #[serde(with = "hex_digest")] [u8; 32]);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WirePending {
    identity: String,
    base: WireSnapshot,
    #[serde(deserialize_with = "read_entries")]
    local: WireTree,
    attempt: Option<WireSnapshot>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "read_sparse_tag"
    )]
    sparse_base: Option<WireRootFingerprint>,
}

#[derive(Serialize, Deserialize)]
struct WireRootFingerprint(#[serde(with = "hex_digest")] [u8; 32]);

fn read_sparse_tag<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn check_sparse_base(revision: u64, sparse: bool, kind: io::ErrorKind) -> io::Result<()> {
    if sparse && revision == 0 {
        return Err(io::Error::new(
            kind,
            "sparse journal requires a published base",
        ));
    }
    Ok(())
}

pub fn encode(snapshot: &Snapshot) -> io::Result<(Vec<u8>, Snapshot)> {
    let (mut pack, index) = pack_revision(snapshot)?;
    append_index(&mut pack.data, &index, MAX_INDEX_BYTES)?;
    let normalized = decode_snapshot(index, false, |span| Ok(Blob::Stored(span)))?;
    Ok((pack.data, normalized))
}

fn pack_revision(snapshot: &Snapshot) -> io::Result<(Pack, WireSnapshot)> {
    let mut pack = Pack::new(MAX_PENDING_BYTES);
    let index = encode_snapshot(snapshot, false, |tree| {
        pack.prioritize_small_files(snapshot.revision, tree.values())?;
        encode_tree(tree, |blob| pack.revision_span(blob, snapshot.revision))
    })?;
    Ok((pack, index))
}

pub fn decode(tail: &[u8], object_size: u64, revision: u64) -> io::Result<Snapshot> {
    let size = read_index_size(tail, MAX_INDEX_BYTES)?;
    if revision == 0
        || object_size > MAX_FLAT_RECORD_BYTES as u64
        || object_size < tail.len() as u64
    {
        return Err(invalid_data("invalid revision record size or number"));
    }
    let payload_size = object_size
        .checked_sub(size as u64)
        .filter(|size| *size <= MAX_PENDING_BYTES as u64)
        .ok_or_else(|| invalid_data("invalid revision payload size"))?;
    let index: WireSnapshot = read_index(tail, size)?;
    if index.revision != revision {
        return Err(invalid_data("revision record number mismatch"));
    }
    decode_snapshot(index, false, |span| {
        revision_span(span, revision, payload_size)
    })
}

fn revision_span(span: Span, revision: u64, payload_size: u64) -> io::Result<Blob> {
    if span.revision == 0 || span.revision > revision {
        return Err(invalid_data("invalid file span revision"));
    }
    let limit = if span.revision == revision {
        payload_size
    } else {
        MAX_PENDING_BYTES as u64
    };
    if span
        .offset
        .checked_add(span.size)
        .is_none_or(|end| end > limit)
    {
        return Err(invalid_data("file span exceeds revision payload"));
    }
    Ok(Blob::Stored(span))
}

pub fn encode_pending(identity: &str, pending: &Pending) -> io::Result<Vec<u8>> {
    if identity.len() > MAX_IDENTITY_BYTES {
        return Err(invalid_input("project identity exceeds size limit"));
    }
    check_sparse_base(
        pending.base.revision,
        pending.sparse_base.is_some(),
        io::ErrorKind::InvalidInput,
    )?;
    let mut pack = Pack::new(MAX_JOURNAL_PAYLOAD);
    let base = encode_snapshot(&pending.base, true, |tree| {
        encode_tree(tree, |blob| pack.journal_span(blob, pending.base.revision))
    })?;
    let attempt = pending
        .attempt
        .as_ref()
        .map(|snapshot| {
            encode_snapshot(snapshot, false, |tree| {
                encode_tree(tree, |blob| pack.journal_span(blob, snapshot.revision))
            })
        })
        .transpose()?;
    let latest = latest_pending_revision(&base, attempt.as_ref());
    validate_tree(&pending.local)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let local = encode_tree(&pending.local, |blob| pack.journal_span(blob, latest))?;
    let index = WirePending {
        identity: identity.to_owned(),
        base,
        local,
        attempt,
        sparse_base: pending.sparse_base.map(WireRootFingerprint),
    };
    append_index(&mut pack.data, &index, MAX_JOURNAL_INDEX)?;
    Ok(pack.data)
}

pub fn decode_pending(identity: &str, bytes: &[u8]) -> io::Result<Pending> {
    if bytes.len() > MAX_JOURNAL_BYTES {
        return Err(invalid_data("journal record exceeds size limit"));
    }
    let size = read_index_size(bytes, MAX_JOURNAL_INDEX)?;
    let data = bytes
        .len()
        .checked_sub(size)
        .filter(|size| *size <= MAX_JOURNAL_PAYLOAD)
        .map(|size| &bytes[..size])
        .ok_or_else(|| invalid_data("invalid journal payload size"))?;
    let index: WirePending = read_index(bytes, size)?;
    if index.identity != identity || identity.len() > MAX_IDENTITY_BYTES {
        return Err(invalid_data("journal belongs to another project"));
    }
    check_sparse_base(
        index.base.revision,
        index.sparse_base.is_some(),
        io::ErrorKind::InvalidData,
    )?;
    let mut reader = LocalData {
        data,
        consumed: 0,
        files: HashMap::new(),
    };
    let latest = latest_pending_revision(&index.base, index.attempt.as_ref());
    let base_revision = index.base.revision;
    let base = decode_snapshot(index.base, true, |span| reader.read(span, base_revision))?;
    let attempt = index
        .attempt
        .map(|snapshot| {
            let revision = snapshot.revision;
            decode_snapshot(snapshot, false, |span| reader.read(span, revision))
        })
        .transpose()?;
    let local = decode_tree(index.local, |span| reader.read(span, latest))?;
    if reader.consumed != data.len() as u64 {
        return Err(invalid_data("journal payload has unreferenced bytes"));
    }
    Ok(Pending {
        base,
        local,
        attempt,
        sparse_base: index.sparse_base.map(|fingerprint| fingerprint.0),
    })
}

fn latest_pending_revision(base: &WireSnapshot, attempt: Option<&WireSnapshot>) -> u64 {
    attempt.map_or(base.revision, |attempt| attempt.revision.max(base.revision))
}

fn same_entry(left: &Entry, right: &Entry) -> bool {
    match (left, right) {
        (Entry::Directory, Entry::Directory) => true,
        (
            Entry::File {
                blob: left,
                executable: left_mode,
            },
            Entry::File {
                blob: right,
                executable: right_mode,
            },
        ) => left_mode == right_mode && same_blob(left, right),
        _ => false,
    }
}

fn same_blob(left: &Blob, right: &Blob) -> bool {
    match (left, right) {
        (Blob::Stored(left), Blob::Stored(right)) => left == right,
        (
            Blob::Local {
                data: left,
                digest: left_digest,
            },
            Blob::Local {
                data: right,
                digest: right_digest,
            },
        ) => left_digest == right_digest && (Arc::ptr_eq(left, right) || *left == *right),
        (
            Blob::Chunks {
                parts: left_parts, ..
            },
            Blob::Chunks {
                parts: right_parts, ..
            },
        ) => {
            left.digest() == right.digest()
                && (Arc::ptr_eq(left_parts, right_parts)
                    || (left_parts.len() == right_parts.len()
                        && left_parts
                            .iter()
                            .zip(right_parts.iter())
                            .all(|(left, right)| same_blob(left, right))))
        }
        _ => false,
    }
}

fn encode_snapshot(
    snapshot: &Snapshot,
    allow_empty: bool,
    encode_entries: impl FnOnce(&Tree) -> io::Result<WireTree>,
) -> io::Result<WireSnapshot> {
    check_snapshot(
        snapshot.revision,
        &snapshot.author,
        snapshot.tree.is_empty(),
        allow_empty,
    )
    .map_err(invalid_input)?;
    validate_tree(&snapshot.tree)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    Ok(WireSnapshot {
        revision: snapshot.revision,
        author: snapshot.author.clone(),
        entries: encode_entries(&snapshot.tree)?,
    })
}

fn encode_tree(
    tree: &Tree,
    mut encode_blob: impl FnMut(&Blob) -> io::Result<Span>,
) -> io::Result<WireTree> {
    tree.iter()
        .map(|(path, entry)| Ok((path.clone(), encode_entry(entry, &mut encode_blob)?)))
        .collect()
}

fn encode_entry(
    entry: &Entry,
    mut encode_blob: impl FnMut(&Blob) -> io::Result<Span>,
) -> io::Result<WireEntry> {
    let Entry::File { blob, executable } = entry else {
        return Ok(WireEntry::Directory);
    };
    let executable = *executable;
    if let Blob::Chunks {
        parts,
        size,
        digest,
    } = blob
    {
        let canonical = chunks_blob(parts.to_vec())?;
        if canonical.size() != *size || canonical.digest() != *digest {
            return Err(invalid_input("invalid chunk aggregate"));
        }
        let spans = parts
            .iter()
            .map(|part| encode_blob(part).map(WireChunkSpan::from))
            .collect::<io::Result<_>>()?;
        Ok(WireEntry::Chunks { spans, executable })
    } else {
        Ok(WireEntry::File {
            span: encode_blob(blob)?.into(),
            executable,
        })
    }
}

fn decode_snapshot(
    index: WireSnapshot,
    allow_empty: bool,
    decode_blob: impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Snapshot> {
    check_snapshot(
        index.revision,
        &index.author,
        index.entries.is_empty(),
        allow_empty,
    )
    .map_err(invalid_data)?;
    Ok(Snapshot {
        revision: index.revision,
        author: index.author,
        tree: decode_tree(index.entries, decode_blob)?,
    })
}

fn check_snapshot(
    revision: u64,
    author: &str,
    empty: bool,
    allow_empty: bool,
) -> Result<(), &'static str> {
    if revision == 0 {
        if allow_empty && empty && author.is_empty() {
            return Ok(());
        }
        return Err("revision zero must be the empty project");
    }
    validate_author(author).map_err(|_| "invalid revision author")
}

fn decode_tree(
    entries: WireTree,
    mut decode_blob: impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Tree> {
    let mut tree = Tree::new();
    for (path, entry) in entries {
        let entry = decode_entry(entry, &mut decode_blob)?;
        if tree.insert(path, entry).is_some() {
            return Err(invalid_data("duplicate project path"));
        }
    }
    validate_tree(&tree).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(tree)
}

fn decode_entry(
    entry: WireEntry,
    mut decode_blob: impl FnMut(Span) -> io::Result<Blob>,
) -> io::Result<Entry> {
    match entry {
        WireEntry::Directory => Ok(Entry::Directory),
        WireEntry::File { span, executable } => {
            if span.size > MAX_WHOLE_BYTES as u64 {
                return Err(invalid_data("whole file span exceeds size limit"));
            }
            Ok(Entry::File {
                blob: decode_blob(span.into())?,
                executable,
            })
        }
        WireEntry::Chunks { spans, executable } => {
            let Some((WireChunkSpan(_, _, last_size, _), prefix)) = spans.split_last() else {
                return Err(invalid_data("missing chunk spans"));
            };
            if !(2..=MAX_FILE_CHUNKS).contains(&spans.len())
                || *last_size == 0
                || *last_size > CHUNK_BYTES as u64
                || prefix
                    .iter()
                    .any(|WireChunkSpan(_, _, size, _)| *size != CHUNK_BYTES as u64)
            {
                return Err(invalid_data("invalid chunk layout"));
            }
            let parts = spans
                .into_iter()
                .map(|span| decode_blob(span.into()))
                .collect::<io::Result<_>>()?;
            let blob = chunks_blob(parts)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            Ok(Entry::File { blob, executable })
        }
    }
}

struct Pack {
    data: Vec<u8>,
    limit: usize,
    offsets: HashMap<([u8; 32], usize), usize>,
}

impl Pack {
    fn new(limit: usize) -> Self {
        Self {
            data: Vec::new(),
            limit,
            offsets: HashMap::new(),
        }
    }

    fn push(&mut self, data: &[u8], hash: [u8; 32], revision: u64) -> io::Result<Span> {
        let size = data.len();
        let offset = match self.offsets.get(&(hash, size)) {
            Some(&offset) if &self.data[offset..offset + size] == data => offset,
            Some(_) => return Err(invalid_input("conflicting bytes for local file digest")),
            None => {
                let offset = self.data.len();
                if size > self.limit - offset {
                    return Err(invalid_input("packed file bytes exceed size limit"));
                }
                if digest(data) != hash {
                    return Err(invalid_input("invalid local file digest"));
                }
                self.data.extend_from_slice(data);
                self.offsets.insert((hash, size), offset);
                offset
            }
        };
        Ok(Span {
            revision,
            offset: offset as u64,
            size: size as u64,
            digest: hash,
        })
    }

    fn prioritize_small_files<'a>(
        &mut self,
        revision: u64,
        entries: impl IntoIterator<Item = &'a Entry>,
    ) -> io::Result<()> {
        for entry in entries {
            if let Entry::File {
                blob: Blob::Local { data, digest },
                ..
            } = entry
                && data.len() <= CHUNK_BYTES
            {
                self.push(data, *digest, revision)?;
            }
        }
        Ok(())
    }

    fn revision_span(&mut self, blob: &Blob, revision: u64) -> io::Result<Span> {
        match blob {
            Blob::Local { data, digest } => self.push(data, *digest, revision),
            _ => preceding_span(blob, revision),
        }
    }

    fn journal_span(&mut self, blob: &Blob, latest: u64) -> io::Result<Span> {
        match blob {
            Blob::Local { data, digest } => self.push(data, *digest, 0),
            Blob::Stored(span) if span.revision <= latest => Ok(*span),
            Blob::Stored(_) => Err(invalid_input("journal span references a future revision")),
            Blob::Chunks { .. } => Err(invalid_input("unexpected nested chunks")),
        }
    }
}

fn preceding_span(blob: &Blob, revision: u64) -> io::Result<Span> {
    match blob {
        Blob::Stored(span) if span.revision < revision => Ok(*span),
        _ => Err(invalid_input("stored span must precede its new revision")),
    }
}

struct LocalData<'a> {
    data: &'a [u8],
    consumed: u64,
    files: HashMap<(u64, u64), Blob>,
}

impl LocalData<'_> {
    fn read(&mut self, span: Span, latest: u64) -> io::Result<Blob> {
        if span.revision != 0 {
            if span.revision > latest {
                return Err(invalid_data("journal span references a future revision"));
            }
            return Ok(Blob::Stored(span));
        }
        let key = (span.offset, span.size);
        if let Some(blob) = self.files.get(&key) {
            if span.digest != blob.digest() {
                return Err(invalid_data("conflicting digests for journal file"));
            }
            return Ok(blob.clone());
        }
        if span.offset != self.consumed {
            return Err(invalid_data("invalid journal file span"));
        }
        let end = span
            .offset
            .checked_add(span.size)
            .filter(|end| *end <= self.data.len() as u64)
            .ok_or_else(|| invalid_data("truncated journal file"))?;
        let data = self
            .data
            .get(span.offset as usize..end as usize)
            .ok_or_else(|| invalid_data("truncated journal file"))?;
        if digest(data) != span.digest {
            return Err(invalid_data("invalid journal file digest"));
        }
        let blob = Blob::Local {
            data: Arc::from(data),
            digest: span.digest,
        };
        self.files.insert(key, blob.clone());
        self.consumed = end;
        Ok(blob)
    }
}

impl From<Span> for WireSpan {
    fn from(span: Span) -> Self {
        Self {
            revision: span.revision,
            offset: span.offset,
            size: span.size,
            digest: span.digest,
        }
    }
}

impl From<WireSpan> for Span {
    fn from(span: WireSpan) -> Self {
        Self {
            revision: span.revision,
            offset: span.offset,
            size: span.size,
            digest: span.digest,
        }
    }
}

impl From<Span> for WireChunkSpan {
    fn from(span: Span) -> Self {
        Self(span.revision, span.offset, span.size, span.digest)
    }
}

impl From<WireChunkSpan> for Span {
    fn from(WireChunkSpan(revision, offset, size, digest): WireChunkSpan) -> Self {
        Self {
            revision,
            offset,
            size,
            digest,
        }
    }
}

fn append_index(data: &mut Vec<u8>, index: &impl Serialize, limit: usize) -> io::Result<()> {
    let offset = data.len();
    write_metadata(data, index, limit)?;
    let size = (data.len() - offset) as u64;
    data.extend_from_slice(&size.to_le_bytes());
    Ok(())
}

fn write_metadata(
    data: &mut Vec<u8>,
    value: &(impl Serialize + ?Sized),
    limit: usize,
) -> io::Result<()> {
    serde_json::to_writer(
        IndexWriter {
            data,
            remaining: limit,
        },
        value,
    )
    .map_err(|error| {
        if error.is_io() {
            error.into()
        } else {
            io::Error::new(io::ErrorKind::InvalidInput, error)
        }
    })
}

#[derive(Debug)]
struct LayoutLimit(&'static str);

impl fmt::Display for LayoutLimit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for LayoutLimit {}

struct IndexWriter<'a> {
    data: &'a mut Vec<u8>,
    remaining: usize,
}

impl Write for IndexWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                LayoutLimit("project index exceeds size limit"),
            ));
        }
        self.data.extend_from_slice(bytes);
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn read_index_size(tail: &[u8], limit: usize) -> io::Result<usize> {
    let length = index_trailer(tail)?;
    if length == 0 || length > limit as u64 {
        return Err(invalid_data("invalid project index length"));
    }
    Ok(length as usize + TRAILER_BYTES)
}

fn index_trailer(tail: &[u8]) -> io::Result<u64> {
    let (_, trailer) = tail
        .split_last_chunk::<TRAILER_BYTES>()
        .ok_or_else(|| invalid_data("missing project index length"))?;
    Ok(u64::from_le_bytes(*trailer))
}

fn read_index<T: for<'a> Deserialize<'a>>(tail: &[u8], size: usize) -> io::Result<T> {
    let start = tail
        .len()
        .checked_sub(size)
        .ok_or_else(|| invalid_data("truncated project index"))?;
    serde_json::from_slice(&tail[start..tail.len() - TRAILER_BYTES])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

fn invalid_data(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn read_entries<'a, D: serde::Deserializer<'a>>(deserializer: D) -> Result<WireTree, D::Error> {
    read_entries_bounded::<MAX_ENTRIES, D>(deserializer)
}

fn read_entries_bounded<'a, const LIMIT: usize, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<WireTree, D::Error> {
    struct Entries<const LIMIT: usize>;

    impl<'a, const LIMIT: usize> serde::de::Visitor<'a> for Entries<LIMIT> {
        type Value = WireTree;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "a list of up to {LIMIT} project entries")
        }

        fn visit_seq<A: serde::de::SeqAccess<'a>>(self, mut seq: A) -> Result<WireTree, A::Error> {
            let mut entries = Vec::new();
            let mut chunks = 0;
            while let Some(entry) = seq.next_element::<(String, WireEntry)>()? {
                if entries.len() == LIMIT {
                    return Err(serde::de::Error::invalid_length(entries.len() + 1, &self));
                }
                if entry.0.len() > MAX_PATH_BYTES {
                    return Err(serde::de::Error::custom("project path exceeds size limit"));
                }
                if let WireEntry::Chunks { spans, .. } = &entry.1 {
                    chunks += spans.len();
                    if chunks > MAX_CHUNKS {
                        return Err(serde::de::Error::custom("project exceeds chunk limit"));
                    }
                }
                entries.push(entry);
            }
            Ok(entries)
        }
    }

    deserializer.deserialize_seq(Entries::<LIMIT>)
}

fn read_spans<'a, D: serde::Deserializer<'a>>(
    deserializer: D,
) -> Result<Vec<WireChunkSpan>, D::Error> {
    struct Spans;

    impl<'a> serde::de::Visitor<'a> for Spans {
        type Value = Vec<WireChunkSpan>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "a list of up to {MAX_FILE_CHUNKS} chunk spans")
        }

        fn visit_seq<A: serde::de::SeqAccess<'a>>(
            self,
            mut seq: A,
        ) -> Result<Vec<WireChunkSpan>, A::Error> {
            let mut spans = Vec::new();
            while let Some(span) = seq.next_element()? {
                if spans.len() == MAX_FILE_CHUNKS {
                    return Err(serde::de::Error::invalid_length(spans.len() + 1, &self));
                }
                spans.push(span);
            }
            Ok(spans)
        }
    }

    deserializer.deserialize_seq(Spans)
}

mod hex_digest {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(digest: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut text = [0; 64];
        let (digits, _) = text.as_chunks_mut::<2>();
        for (byte, digits) in digest.iter().zip(digits) {
            digits[0] = HEX[(byte >> 4) as usize];
            digits[1] = HEX[(byte & 15) as usize];
        }
        let value = str::from_utf8(&text).map_err(serde::ser::Error::custom)?;
        serializer.serialize_str(value)
    }

    pub fn deserialize<'a, D: Deserializer<'a>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let text = <&str>::deserialize(deserializer)?;
        let mut digest = [0; 32];
        if text.len() != 64 {
            return Err(serde::de::Error::custom("invalid file digest length"));
        }
        let (digits, _) = text.as_bytes().as_chunks::<2>();
        for (byte, digits) in digest.iter_mut().zip(digits) {
            let high = (digits[0] as char).to_digit(16);
            let low = (digits[1] as char).to_digit(16);
            let (Some(high), Some(low)) = (high, low) else {
                return Err(serde::de::Error::custom("invalid file digest digit"));
            };
            *byte = ((high << 4) | low) as u8;
        }
        Ok(digest)
    }
}

#[cfg(test)]
mod tests;
