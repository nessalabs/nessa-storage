use std::{io, os::unix::net::UnixStream, str, time::Instant};

use nessa_storage_core::project::{MAX_PATH_BYTES, validate_path};
use nessa_storage_project::coordinated::{
    Fault, MAX_IO,
    direct::{DirectRequest, Item, MAX_NEEDLE_BYTES, MAX_SEARCH_PATHS},
};

use super::super::{
    codec::{MAX_FRAME, Reader, Writer, decode_fault, invalid_frame},
    frame,
};

const LIST: u8 = 1;
const CAT: u8 = 2;
const SEARCH: u8 = 3;
const PUT: u8 = 4;
pub(super) const DONE: u8 = 128;
pub(super) const FAULT: u8 = 129;
pub(super) const ROWS: u8 = 130;
pub(super) const MATCHES: u8 = 131;
pub(super) const BYTES: u8 = 132;
pub(super) const PROGRESS: u8 = 133;
const ACKNOWLEDGED: u8 = 134;
pub(super) const PATH_BATCH: usize = 32 * 1024;
pub(super) const MAX_REPLY: usize = 1 + MAX_IO;

const PATH_FRAME: usize = 4 + MAX_PATH_BYTES;
const MAX_REQUEST: usize = 1 + 4 + MAX_NEEDLE_BYTES + 4 + MAX_SEARCH_PATHS * PATH_FRAME;
const _: () = assert!(PATH_BATCH > 1 + PATH_FRAME + 10);
const _: () = assert!(MAX_REPLY <= MAX_FRAME && MAX_REQUEST <= MAX_FRAME);

pub(super) fn acknowledgment(sequence: u64) -> [u8; 9] {
    let mut body = [ACKNOWLEDGED; 9];
    body[1..].copy_from_slice(&sequence.to_be_bytes());
    body
}

pub(super) fn encode_request(request: &DirectRequest) -> io::Result<Vec<u8>> {
    request.validate().map_err(super::fault_error)?;
    let mut body = Writer(Vec::new());
    match request {
        DirectRequest::List { path } => {
            body.byte(LIST);
            body.bytes(path.as_bytes(), MAX_PATH_BYTES)?;
        }
        DirectRequest::Cat {
            path,
            offset,
            length,
        } => {
            body.byte(CAT);
            body.bytes(path.as_bytes(), MAX_PATH_BYTES)?;
            body.u64(*offset);
            body.option(*length, |body, length| {
                body.u64(length);
                Ok(())
            })?;
        }
        DirectRequest::Search { needle, paths } => {
            body.byte(SEARCH);
            body.bytes(needle, MAX_NEEDLE_BYTES)?;
            body.length(paths.len(), MAX_SEARCH_PATHS)?;
            for path in paths {
                body.bytes(path.as_bytes(), MAX_PATH_BYTES)?;
            }
        }
        DirectRequest::Put {
            path, create_only, ..
        } => {
            body.byte(PUT);
            body.bytes(path.as_bytes(), MAX_PATH_BYTES)?;
            body.flag(*create_only);
        }
    }
    Ok(body.0)
}

#[cfg(test)]
pub(super) fn read_request(stream: &UnixStream, deadline: Instant) -> io::Result<DirectRequest> {
    let mut request = read_header(stream, deadline)?;
    complete_request(stream, deadline, &mut request)?;
    Ok(request)
}

pub(super) fn read_header(stream: &UnixStream, deadline: Instant) -> io::Result<DirectRequest> {
    let body = frame::read_frame_bounded(stream, deadline, MAX_REQUEST)?;
    let mut reader = Reader(&body);
    let request = match reader.byte()? {
        LIST => DirectRequest::List {
            path: read_path(&mut reader)?.to_owned(),
        },
        CAT => DirectRequest::Cat {
            path: read_path(&mut reader)?.to_owned(),
            offset: reader.u64()?,
            length: reader.option(Reader::u64)?,
        },
        SEARCH => DirectRequest::Search {
            needle: reader.bytes(MAX_NEEDLE_BYTES)?.to_vec(),
            paths: (0..reader.length(MAX_SEARCH_PATHS)?)
                .map(|_| read_path(&mut reader).map(str::to_owned))
                .collect::<io::Result<_>>()?,
        },
        PUT => DirectRequest::Put {
            path: read_path(&mut reader)?.to_owned(),
            create_only: reader.flag()?,
            data: Vec::new(),
        },
        _ => return Err(invalid_frame()),
    };
    reader.finish()?;
    Ok(request)
}

pub(super) fn complete_request(
    stream: &UnixStream,
    deadline: Instant,
    request: &mut DirectRequest,
) -> io::Result<()> {
    if let DirectRequest::Put { data, .. } = request {
        *data = frame::read_frame_bounded(stream, deadline, MAX_IO)?;
    }
    request.validate().map_err(|_| invalid_frame())
}

fn read_path<'a>(reader: &mut Reader<'a>) -> io::Result<&'a str> {
    str::from_utf8(reader.bytes(MAX_PATH_BYTES)?).map_err(|_| invalid_frame())
}

pub(super) fn write_item(body: &mut Writer, item: Item<'_>) -> io::Result<()> {
    match item {
        Item::Listing {
            path,
            kind,
            size,
            executable,
        } => {
            body.bytes(path.as_bytes(), MAX_PATH_BYTES)?;
            body.kind(kind);
            body.u64(size);
            body.flag(executable);
        }
        Item::Match(path) => body.bytes(path.as_bytes(), MAX_PATH_BYTES)?,
        Item::Bytes(_) => return Err(invalid_frame()),
    }
    Ok(())
}

pub(super) enum Reply<'a> {
    Done,
    Progress,
    Fault(Fault),
    Bytes(&'a [u8]),
    Items(Vec<Item<'a>>),
}

pub(super) fn read_reply<'a>(
    body: &'a [u8],
    request: &DirectRequest,
    last_path: &mut String,
) -> io::Result<Reply<'a>> {
    let mut reader = Reader(body);
    match reader.byte()? {
        DONE => {
            reader.finish()?;
            Ok(Reply::Done)
        }
        PROGRESS if !matches!(request, DirectRequest::Put { .. }) => {
            reader.finish()?;
            Ok(Reply::Progress)
        }
        FAULT => {
            let fault = decode_fault(reader.byte()?)?;
            reader.finish()?;
            Ok(Reply::Fault(fault))
        }
        BYTES
            if matches!(request, DirectRequest::Cat { .. })
                && !reader.0.is_empty()
                && reader.0.len() <= MAX_IO =>
        {
            Ok(Reply::Bytes(reader.0))
        }
        tag if body.len() <= PATH_BATCH
            && matches!(
                (tag, request),
                (ROWS, DirectRequest::List { .. }) | (MATCHES, DirectRequest::Search { .. })
            )
            && !reader.0.is_empty() =>
        {
            let mut items = Vec::new();
            let mut last_in_batch = None;
            while !reader.0.is_empty() {
                let path = read_path(&mut reader)?;
                validate_path(path).map_err(|_| invalid_frame())?;
                let increasing = last_in_batch
                    .map_or_else(|| path > last_path.as_str(), |previous| path > previous);
                if !increasing || !in_scope(path, request) {
                    return Err(invalid_frame());
                }
                let item = if tag == ROWS {
                    let kind = reader.kind()?;
                    let size = reader.u64()?;
                    let executable = reader.flag()?;
                    if !kind.valid_metadata(size, executable) {
                        return Err(invalid_frame());
                    }
                    Item::Listing {
                        path,
                        kind,
                        size,
                        executable,
                    }
                } else {
                    Item::Match(path)
                };
                items.push(item);
                last_in_batch = Some(path);
            }
            if let Some(path) = last_in_batch {
                last_path.clear();
                last_path.push_str(path);
            }
            Ok(Reply::Items(items))
        }
        _ => Err(invalid_frame()),
    }
}

fn in_scope(path: &str, request: &DirectRequest) -> bool {
    match request {
        DirectRequest::List { path: directory } => {
            let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
            parent == directory
        }
        DirectRequest::Search { paths, .. } => {
            paths.is_empty()
                || paths.iter().any(|root| {
                    path == root
                        || path
                            .strip_prefix(root)
                            .is_some_and(|tail| tail.starts_with('/'))
                })
        }
        _ => false,
    }
}
