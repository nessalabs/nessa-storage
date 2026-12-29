use std::io::{self, ErrorKind};
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::{
    Blob, CHUNK_BYTES, MAX_FILE_BYTES, MAX_PENDING_BYTES, ProjectError, ReadMode, Span, Store,
    Workspace, validate_blob,
};

pub fn local_blob(data: Vec<u8>) -> Blob {
    let digest = digest(&data);
    Blob::Local {
        data: data.into(),
        digest,
    }
}

pub fn digest(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// Builds a canonical file from its ordered leaf descriptors.
pub fn chunks_blob(mut parts: Vec<Blob>) -> io::Result<Blob> {
    let blob = match parts.len() {
        0 => local_blob(Vec::new()),
        1 => {
            let part = parts.pop().expect("one part");
            if matches!(part, Blob::Chunks { .. }) {
                return Err(io::Error::new(
                    ErrorKind::InvalidInput,
                    "nested file chunks",
                ));
            }
            part
        }
        _ => {
            let size = parts
                .iter()
                .try_fold(0u64, |sum, part| sum.checked_add(part.size()))
                .ok_or_else(file_too_large)?;
            let digest = chunk_digest(size, &parts);
            Blob::Chunks {
                parts: parts.into(),
                size,
                digest,
            }
        }
    };
    validate_blob(&blob).map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
    Ok(blob)
}

pub(crate) fn chunk_digest(size: u64, parts: &[Blob]) -> [u8; 32] {
    let mut root = Sha256::new();
    root.update(b"nessa-storage/file-chunks/v1\0");
    root.update(size.to_le_bytes());
    for part in parts {
        root.update(part.size().to_le_bytes());
        root.update(part.digest());
    }
    root.finalize().into()
}

/// An immutable file layout checked once for repeated range reads.
#[derive(Debug)]
pub struct ReadView {
    blob: Blob,
}

impl ReadView {
    /// Checks the layout without reading any payload bytes.
    pub fn new(blob: &Blob) -> io::Result<Self> {
        validate_read_layout(blob)?;
        Ok(Self { blob: blob.clone() })
    }

    pub(crate) fn blob(&self) -> &Blob {
        &self.blob
    }

    /// Reads a byte range up to EOF, verifying every leaf it touches.
    pub fn read_range(&self, store: &dyn Store, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        read_checked_range(store, &self.blob, offset, length, ReadMode::Adaptive)
    }
}

/// Reads a byte range up to EOF, verifying every leaf it touches.
pub fn read_range(
    store: &dyn Store,
    blob: &Blob,
    offset: u64,
    length: usize,
) -> io::Result<Vec<u8>> {
    if length == 0 || offset >= blob.size() {
        return Ok(Vec::new());
    }
    validate_read_layout(blob)?;
    read_checked_range(store, blob, offset, length, ReadMode::Adaptive)
}

fn validate_read_layout(blob: &Blob) -> io::Result<()> {
    validate_blob(blob).map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
    if blob.size() == 0 {
        verify_digest(blob.digest(), &[])?;
    }
    Ok(())
}

fn read_checked_range(
    store: &dyn Store,
    blob: &Blob,
    offset: u64,
    length: usize,
    mode: ReadMode,
) -> io::Result<Vec<u8>> {
    if length == 0 || offset >= blob.size() {
        return Ok(Vec::new());
    }
    let start = offset as usize;
    let end = start + length.min(blob.size() as usize - start);
    let Blob::Chunks { parts, .. } = blob else {
        return Ok(read_leaf(store, blob, mode)?[start..end].to_vec());
    };
    let first = start / CHUNK_BYTES;
    let last = (end - 1) / CHUNK_BYTES;
    let parts = &parts[first..=last];
    let mut spans = parts.iter().filter_map(|part| match part {
        Blob::Stored(span) => Some(*span),
        _ => None,
    });
    let mut fetched = match (spans.next(), spans.next()) {
        (Some(a), Some(b)) => {
            let spans: Vec<_> = [a, b].into_iter().chain(spans).collect();
            Some(read_stored_batch(store, &spans, mode)?.into_iter())
        }
        _ => None,
    };
    let mut bytes = Vec::with_capacity(end - start);
    for (index, part) in parts.iter().enumerate() {
        let chunk_start = (first + index) * CHUNK_BYTES;
        let data = match (part, fetched.as_mut()) {
            (Blob::Stored(span), Some(fetched)) => {
                let data = fetched.next().expect("one result for each stored span");
                verify_size(span.size, data.len())?;
                data
            }
            _ => read_leaf(store, part, mode)?,
        };
        bytes.extend_from_slice(
            &data[start.saturating_sub(chunk_start)..(end - chunk_start).min(data.len())],
        );
    }
    Ok(bytes)
}

impl Workspace {
    /// Reads a byte range up to EOF.
    pub fn read_range(&self, blob: &Blob, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        read_range(self.store.as_ref(), blob, offset, length)
    }

    /// Reads through an already checked immutable file layout.
    pub fn read_view(&self, view: &ReadView, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        view.read_range(self.store.as_ref(), offset, length)
    }

    /// Reads a checked view without requesting speculative payload ranges.
    pub fn read_view_exact(
        &self,
        view: &ReadView,
        offset: u64,
        length: usize,
    ) -> io::Result<Vec<u8>> {
        read_checked_range(
            self.store.as_ref(),
            &view.blob,
            offset,
            length,
            ReadMode::Exact,
        )
    }

    /// Overwrites bytes and fills any gap beyond EOF with zeros.
    pub fn write_range(&self, blob: &Blob, offset: u64, data: &[u8]) -> io::Result<Blob> {
        if data.is_empty() {
            return Ok(blob.clone());
        }
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(file_too_large)?;
        self.edit_content(blob, end.max(blob.size()), offset, data)
    }

    /// Truncates the file or extends it with zeros.
    pub fn resize(&self, blob: &Blob, size: u64) -> io::Result<Blob> {
        self.edit_content(blob, size, 0, &[])
    }

    fn edit_content(&self, blob: &Blob, size: u64, offset: u64, data: &[u8]) -> io::Result<Blob> {
        if size > MAX_FILE_BYTES as u64 {
            return Err(file_too_large());
        }
        if size.saturating_sub(blob.size()) > MAX_PENDING_BYTES as u64 {
            return Err(pending_too_large());
        }
        if data.is_empty() && size == blob.size() {
            return Ok(blob.clone());
        }
        if size == 0 {
            return Ok(local_blob(Vec::new()));
        }
        validate_blob(blob).map_err(|error| io::Error::new(ErrorKind::InvalidData, error))?;
        let size = size as usize;
        let old_size = blob.size() as usize;
        let offset = offset as usize;
        let write_end = offset + data.len();
        let legacy = !matches!(blob, Blob::Chunks { .. }) && old_size > CHUNK_BYTES;
        let mut legacy_bytes = None;
        if legacy && size == old_size {
            if data.len() == size {
                if digest(data) == blob.digest() {
                    return Ok(blob.clone());
                }
            } else {
                let bytes = read_leaf(self.store.as_ref(), blob, ReadMode::Adaptive)?;
                if bytes[offset..write_end] == *data {
                    return Ok(blob.clone());
                }
                legacy_bytes = Some(bytes);
            }
        }

        let mut parts = Vec::with_capacity(size.div_ceil(CHUNK_BYTES));
        let mut pending = 0;
        for start in (0..size).step_by(CHUNK_BYTES) {
            let end = (start + CHUNK_BYTES).min(size);
            let patch_start = start.max(offset);
            let patch_end = end.min(write_end);
            let patch = patch_start < patch_end;
            let prior = if legacy {
                None
            } else {
                blob.parts().get(start / CHUNK_BYTES)
            };
            let part = if !patch && prior.is_some_and(|part| part.size() as usize == end - start) {
                prior.expect("unchanged part").clone()
            } else {
                let mut bytes = vec![0; end - start];
                let keep_end = end.min(old_size);
                if start < keep_end && (patch_start > start || patch_end < keep_end) {
                    if legacy {
                        if legacy_bytes.is_none() {
                            legacy_bytes =
                                Some(read_leaf(self.store.as_ref(), blob, ReadMode::Adaptive)?);
                        }
                        let old = legacy_bytes.as_ref().expect("legacy bytes loaded");
                        bytes[..keep_end - start].copy_from_slice(&old[start..keep_end]);
                    } else if let Some(prior) = prior {
                        let old = read_leaf(self.store.as_ref(), prior, ReadMode::Adaptive)?;
                        bytes[..keep_end - start].copy_from_slice(&old[..keep_end - start]);
                    }
                }
                if patch {
                    bytes[patch_start - start..patch_end - start]
                        .copy_from_slice(&data[patch_start - offset..patch_end - offset]);
                }
                let replacement = local_blob(bytes);
                match prior {
                    Some(part) if *part == replacement => part.clone(),
                    _ => replacement,
                }
            };
            if let Blob::Local { data, .. } = &part {
                pending += data.len();
                if pending > MAX_PENDING_BYTES {
                    return Err(pending_too_large());
                }
            }
            parts.push(part);
        }
        chunks_blob(parts)
    }
}

/// Checks that a payload matches the span's length and digest.
pub fn verify_span(span: Span, data: &[u8]) -> io::Result<()> {
    verify_size(span.size, data.len())?;
    verify_digest(span.digest, data)
}

fn read_stored_batch(
    store: &dyn Store,
    spans: &[Span],
    mode: ReadMode,
) -> io::Result<Vec<Arc<[u8]>>> {
    check_batch_size(spans, store.read_verified_batch(spans, mode)?)
}

pub(crate) fn read_search_batch(store: &dyn Store, spans: &[Span]) -> io::Result<Vec<Arc<[u8]>>> {
    check_batch_size(spans, store.read_search_batch(spans)?)
}

fn check_batch_size(spans: &[Span], data: Vec<Arc<[u8]>>) -> io::Result<Vec<Arc<[u8]>>> {
    if data.len() != spans.len() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid project file batch size",
        ));
    }
    Ok(data)
}

fn read_leaf(store: &dyn Store, blob: &Blob, mode: ReadMode) -> io::Result<Arc<[u8]>> {
    match blob {
        Blob::Local { data, digest } => {
            verify_digest(*digest, data)?;
            Ok(data.clone())
        }
        Blob::Stored(span) => {
            let data = match mode {
                ReadMode::Adaptive => store.read_verified(*span)?,
                ReadMode::Exact => read_stored_batch(store, std::slice::from_ref(span), mode)?
                    .pop()
                    .expect("one result for the stored span"),
            };
            verify_size(span.size, data.len())?;
            Ok(data)
        }
        Blob::Chunks { .. } => Err(io::Error::new(ErrorKind::InvalidData, "nested file chunks")),
    }
}

pub(crate) fn verify_size(expected: u64, actual: usize) -> io::Result<()> {
    if (actual as u64) < expected {
        return Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "short project file span",
        ));
    }
    if actual as u64 != expected {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid project file span size",
        ));
    }
    Ok(())
}

fn verify_digest(expected: [u8; 32], data: &[u8]) -> io::Result<()> {
    if digest(data) != expected {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "invalid project file span digest",
        ));
    }
    Ok(())
}

fn file_too_large() -> io::Error {
    io::Error::new(
        ErrorKind::FileTooLarge,
        "project file exceeds the size limit",
    )
}

fn pending_too_large() -> io::Error {
    io::Error::new(ErrorKind::StorageFull, ProjectError::PendingTooLarge)
}
