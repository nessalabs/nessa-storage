use std::io;
use std::str;

use nessa_storage_core::{MAX_FILENAME_BYTES, validate_filename};
use nessa_storage_project::coordinated::{
    Access, Attr, BrowseWindow, Fault, HandleOperation, Kind, Lock, MAX_HANDLE_BATCH, MAX_IO,
    Request, Response, Row, WINDOW, valid_handle_batch,
};

const ID_BYTES: usize = size_of::<u64>();
const LENGTH_BYTES: usize = size_of::<u32>();
const HEADER_BYTES: usize = ID_BYTES + 1;
const ATTR_BYTES: usize = 3 * ID_BYTES + 3;
const MAX_WRITE_FRAME: usize = HEADER_BYTES + 3 * ID_BYTES + 2 + LENGTH_BYTES + MAX_IO;
const MAX_DATA_FRAME: usize = HEADER_BYTES + 2 * ID_BYTES + 2 + LENGTH_BYTES + MAX_IO;
const MAX_ROWS_FRAME: usize =
    HEADER_BYTES + LENGTH_BYTES + WINDOW * (ID_BYTES + 1 + LENGTH_BYTES + MAX_FILENAME_BYTES);
const MAX_DIRECTORY_FRAME: usize = MAX_ROWS_FRAME + ATTR_BYTES + ID_BYTES + 1;
const MAX_BROWSE_REQUEST: usize = 1 + ID_BYTES + LENGTH_BYTES + MAX_FILENAME_BYTES;
const _: () = assert!(2 + MAX_HANDLE_BATCH * (1 + 2 * ID_BYTES) <= MAX_BROWSE_REQUEST);
const _: () = assert!(MAX_HANDLE_BATCH <= u8::MAX as usize);
const MAX_BROWSE_REPLY: usize = MAX_DIRECTORY_FRAME - ID_BYTES;
const _: () = assert!(2 + MAX_HANDLE_BATCH * (2 + ATTR_BYTES + ID_BYTES) <= MAX_BROWSE_REPLY);
const MAX_BROWSED_FRAME: usize = HEADER_BYTES + 1 + ID_BYTES + 1 + LENGTH_BYTES + MAX_BROWSE_REPLY;
pub(super) const MAX_FRAME: usize = if MAX_WRITE_FRAME > MAX_BROWSED_FRAME {
    MAX_WRITE_FRAME
} else {
    MAX_BROWSED_FRAME
};
const _: () = assert!(MAX_DATA_FRAME <= MAX_FRAME);

mod request_tag {
    pub(super) const LOOKUP: u8 = 1;
    pub(super) const FORGET: u8 = 2;
    pub(super) const ATTR: u8 = 3;
    pub(super) const CREATE: u8 = 4;
    pub(super) const MKDIR: u8 = 5;
    pub(super) const OPEN: u8 = 6;
    pub(super) const WRITE: u8 = 8;
    pub(super) const SET_ATTR: u8 = 9;
    pub(super) const REMOVE: u8 = 10;
    pub(super) const RENAME: u8 = 11;
    pub(super) const LOCK: u8 = 12;
    pub(super) const SYNC: u8 = 13;
    pub(super) const CLOSE: u8 = 14;
    pub(super) const OPEN_DIR: u8 = 15;
    pub(super) const READ_DIR: u8 = 16;
    pub(super) const STAT: u8 = 17;
    pub(super) const READ: u8 = 18;
    pub(super) const YIELD_READ: u8 = 19;
    pub(super) const BROWSE: u8 = 20;
    pub(super) const HANDLE_BATCH: u8 = 21;
}

mod response_tag {
    pub(super) const FAULT: u8 = 128;
    pub(super) const DONE: u8 = 129;
    pub(super) const ATTR: u8 = 130;
    pub(super) const OPENED: u8 = 131;
    pub(super) const WRITTEN: u8 = 133;
    pub(super) const ROWS: u8 = 134;
    pub(super) const STAT: u8 = 135;
    pub(super) const DATA: u8 = 136;
    pub(super) const DIRECTORY: u8 = 137;
    pub(super) const BROWSED: u8 = 138;
    pub(super) const HANDLES: u8 = 139;
    pub(super) const MISSING_CHILD: u8 = 140;
}

pub(super) fn encode_request(sequence: u64, value: &Request) -> io::Result<Vec<u8>> {
    let mut writer = Writer::new(sequence)?;
    if let Request::Browse(window, request) = value {
        if !request.browsable() {
            return Err(invalid_message());
        }
        writer.byte(request_tag::BROWSE);
        writer.browse_window(*window);
        writer.payload(MAX_BROWSE_REQUEST, |writer| write_request(writer, request))?;
    } else {
        write_request(&mut writer, value)?;
    }
    Ok(writer.0)
}

fn write_request(writer: &mut Writer, value: &Request) -> io::Result<()> {
    use Request::*;
    match value {
        Lookup { parent, name } => {
            writer.byte(request_tag::LOOKUP);
            writer.id(*parent)?;
            writer.name(name, true)?;
        }
        Forget { ino, count } => {
            writer.byte(request_tag::FORGET);
            writer.id(*ino)?;
            writer.u64(*count);
        }
        Attr { ino, handle } => {
            writer.byte(request_tag::ATTR);
            writer.id(*ino)?;
            writer.option(*handle, Writer::id)?;
        }
        Create {
            parent,
            name,
            executable,
            exclusive,
            access,
        } => {
            writer.byte(request_tag::CREATE);
            writer.id(*parent)?;
            writer.name(name, false)?;
            writer.flag(*executable);
            writer.flag(*exclusive);
            writer.access(*access);
        }
        Mkdir { parent, name } => {
            writer.byte(request_tag::MKDIR);
            writer.id(*parent)?;
            writer.name(name, false)?;
        }
        Open { ino, access } => {
            writer.byte(request_tag::OPEN);
            writer.id(*ino)?;
            writer.access(*access);
        }
        Read {
            ino,
            handle,
            offset,
            size,
            known,
            delegate,
        } => {
            if *delegate && known.is_none() {
                return Err(invalid_message());
            }
            writer.byte(request_tag::READ);
            writer.id(*ino)?;
            writer.id(*handle)?;
            writer.u64(*offset);
            writer.length(*size as usize, MAX_IO)?;
            writer.option(*known, |writer, generation| {
                writer.u64(generation);
                Ok(())
            })?;
            writer.flag(*delegate);
        }
        Write {
            ino,
            handle,
            offset,
            data,
            append,
            sync,
        } => {
            writer.byte(request_tag::WRITE);
            writer.id(*ino)?;
            writer.id(*handle)?;
            writer.u64(*offset);
            writer.flag(*append);
            writer.flag(*sync);
            writer.bytes(data, MAX_IO)?;
        }
        SetAttr {
            ino,
            handle,
            size,
            executable,
        } => {
            writer.byte(request_tag::SET_ATTR);
            writer.id(*ino)?;
            writer.option(*handle, Writer::id)?;
            writer.option(*size, |writer, size| {
                writer.u64(size);
                Ok(())
            })?;
            writer.option(*executable, |writer, executable| {
                writer.flag(executable);
                Ok(())
            })?;
        }
        Remove {
            parent,
            name,
            directory,
        } => {
            writer.byte(request_tag::REMOVE);
            writer.id(*parent)?;
            writer.name(name, false)?;
            writer.flag(*directory);
        }
        Rename {
            parent,
            name,
            new_parent,
            new_name,
            exclusive,
        } => {
            writer.byte(request_tag::RENAME);
            writer.id(*parent)?;
            writer.name(name, false)?;
            writer.id(*new_parent)?;
            writer.name(new_name, false)?;
            writer.flag(*exclusive);
        }
        Lock { ino, handle, lock } => {
            writer.byte(request_tag::LOCK);
            writer.id(*ino)?;
            writer.id(*handle)?;
            writer.byte(match lock {
                self::Lock::Shared => 0,
                self::Lock::Exclusive => 1,
                self::Lock::Unlock => 2,
            });
        }
        Sync { ino, handle } => {
            writer.byte(request_tag::SYNC);
            writer.id(*ino)?;
            writer.id(*handle)?;
        }
        Close { ino, handle } => {
            writer.byte(request_tag::CLOSE);
            writer.id(*ino)?;
            writer.id(*handle)?;
        }
        OpenDir { ino } => {
            writer.byte(request_tag::OPEN_DIR);
            writer.id(*ino)?;
        }
        ReadDir {
            ino,
            handle,
            offset,
        } => {
            writer.byte(request_tag::READ_DIR);
            writer.id(*ino)?;
            writer.id(*handle)?;
            writer.u64(*offset);
        }
        Stat => writer.byte(request_tag::STAT),
        YieldRead => writer.byte(request_tag::YIELD_READ),
        HandleBatch(operations) => {
            writer.byte(request_tag::HANDLE_BATCH);
            write_batch_count(writer, operations.len())?;
            for operation in operations {
                match operation {
                    HandleOperation::Open { ino } => {
                        writer.byte(request_tag::OPEN);
                        writer.id(*ino)?;
                    }
                    HandleOperation::Close { ino, handle } => {
                        writer.byte(request_tag::CLOSE);
                        writer.id(*ino)?;
                        writer.id(*handle)?;
                    }
                }
            }
        }
        Browse(..) => return Err(invalid_message()),
    }
    Ok(())
}

pub(super) fn decode_request(body: &[u8]) -> io::Result<(u64, Request)> {
    let (mut reader, sequence, tag) = Reader::new(body)?;
    let request = if tag == request_tag::BROWSE {
        let window = reader.browse_window()?;
        let mut payload = Reader(reader.bytes(MAX_BROWSE_REQUEST)?);
        let tag = payload.byte()?;
        let request = read_request(&mut payload, tag)?;
        payload.finish()?;
        if !request.browsable() {
            return Err(invalid_frame());
        }
        Request::Browse(window, Box::new(request))
    } else {
        read_request(&mut reader, tag)?
    };
    reader.finish()?;
    Ok((sequence, request))
}

fn read_request(reader: &mut Reader<'_>, tag: u8) -> io::Result<Request> {
    use Request::*;
    Ok(match tag {
        request_tag::LOOKUP => Lookup {
            parent: reader.id()?,
            name: reader.name(true)?,
        },
        request_tag::FORGET => Forget {
            ino: reader.id()?,
            count: reader.u64()?,
        },
        request_tag::ATTR => Attr {
            ino: reader.id()?,
            handle: reader.option(Reader::id)?,
        },
        request_tag::CREATE => Create {
            parent: reader.id()?,
            name: reader.name(false)?,
            executable: reader.flag()?,
            exclusive: reader.flag()?,
            access: reader.access()?,
        },
        request_tag::MKDIR => Mkdir {
            parent: reader.id()?,
            name: reader.name(false)?,
        },
        request_tag::OPEN => Open {
            ino: reader.id()?,
            access: reader.access()?,
        },
        request_tag::READ => {
            let ino = reader.id()?;
            let handle = reader.id()?;
            let offset = reader.u64()?;
            let size = reader.length(MAX_IO)? as u32;
            let known = reader.option(Reader::u64)?;
            let delegate = reader.flag()?;
            if delegate && known.is_none() {
                return Err(invalid_frame());
            }
            Read {
                ino,
                handle,
                offset,
                size,
                known,
                delegate,
            }
        }
        request_tag::WRITE => {
            let ino = reader.id()?;
            let handle = reader.id()?;
            let offset = reader.u64()?;
            let append = reader.flag()?;
            let sync = reader.flag()?;
            Write {
                ino,
                handle,
                offset,
                data: reader.bytes(MAX_IO)?.to_vec(),
                append,
                sync,
            }
        }
        request_tag::SET_ATTR => SetAttr {
            ino: reader.id()?,
            handle: reader.option(Reader::id)?,
            size: reader.option(Reader::u64)?,
            executable: reader.option(Reader::flag)?,
        },
        request_tag::REMOVE => Remove {
            parent: reader.id()?,
            name: reader.name(false)?,
            directory: reader.flag()?,
        },
        request_tag::RENAME => Rename {
            parent: reader.id()?,
            name: reader.name(false)?,
            new_parent: reader.id()?,
            new_name: reader.name(false)?,
            exclusive: reader.flag()?,
        },
        request_tag::LOCK => Lock {
            ino: reader.id()?,
            handle: reader.id()?,
            lock: match reader.byte()? {
                0 => self::Lock::Shared,
                1 => self::Lock::Exclusive,
                2 => self::Lock::Unlock,
                _ => return Err(invalid_frame()),
            },
        },
        request_tag::SYNC => Sync {
            ino: reader.id()?,
            handle: reader.id()?,
        },
        request_tag::CLOSE => Close {
            ino: reader.id()?,
            handle: reader.id()?,
        },
        request_tag::OPEN_DIR => OpenDir { ino: reader.id()? },
        request_tag::READ_DIR => ReadDir {
            ino: reader.id()?,
            handle: reader.id()?,
            offset: reader.u64()?,
        },
        request_tag::STAT => Stat,
        request_tag::YIELD_READ => YieldRead,
        request_tag::HANDLE_BATCH => {
            let count = read_batch_count(reader)?;
            let operations = (0..count)
                .map(|_| {
                    Ok(match reader.byte()? {
                        request_tag::OPEN => HandleOperation::Open { ino: reader.id()? },
                        request_tag::CLOSE => HandleOperation::Close {
                            ino: reader.id()?,
                            handle: reader.id()?,
                        },
                        _ => return Err(invalid_frame()),
                    })
                })
                .collect::<io::Result<_>>()?;
            HandleBatch(operations)
        }
        _ => return Err(invalid_frame()),
    })
}

pub(super) fn encode_response(
    sequence: u64,
    value: &Result<Response, Fault>,
) -> io::Result<Vec<u8>> {
    let mut writer = Writer::new(sequence)?;
    match value {
        Err(fault) => {
            writer.byte(response_tag::FAULT);
            writer.byte(fault_tag(*fault));
        }
        Ok(Response::Browsed {
            window,
            epoch,
            delegated,
            reply,
        }) => {
            if !browse_reply(reply, *delegated) {
                return Err(invalid_message());
            }
            writer.byte(response_tag::BROWSED);
            writer.browse_window(*window);
            writer.u64(*epoch);
            writer.flag(*delegated);
            writer.payload(MAX_BROWSE_REPLY, |writer| match reply.as_ref() {
                Response::MissingChild => {
                    writer.byte(response_tag::MISSING_CHILD);
                    Ok(())
                }
                reply => write_response(writer, reply),
            })?;
        }
        Ok(response) => write_response(&mut writer, response)?,
    }
    Ok(writer.0)
}

fn write_response(writer: &mut Writer, value: &Response) -> io::Result<()> {
    use Response::*;
    match value {
        Done => writer.byte(response_tag::DONE),
        Attr(attr) => {
            writer.byte(response_tag::ATTR);
            writer.attr(attr)?;
        }
        Opened { attr, handle } => {
            writer.byte(response_tag::OPENED);
            writer.attr(attr)?;
            writer.id(*handle)?;
        }
        Directory { attr, handle, rows } => {
            writer.byte(response_tag::DIRECTORY);
            writer.attr(attr)?;
            writer.id(*handle)?;
            writer.option(rows.as_deref(), Writer::rows)?;
        }
        Data {
            generation,
            file_size,
            bytes,
            delegated,
        } => {
            if *delegated && bytes.is_some() {
                return Err(invalid_message());
            }
            writer.byte(response_tag::DATA);
            writer.u64(*generation);
            writer.u64(*file_size);
            writer.flag(*delegated);
            writer.option(bytes.as_deref(), |writer, bytes| {
                writer.bytes(bytes, MAX_IO)
            })?;
        }
        Written(count) => {
            writer.byte(response_tag::WRITTEN);
            writer.length(*count as usize, MAX_IO)?;
        }
        Rows(rows) => {
            writer.byte(response_tag::ROWS);
            writer.rows(rows)?;
        }
        Stat { entries, capacity } => {
            writer.byte(response_tag::STAT);
            writer.u64(*entries);
            writer.u64(*capacity);
        }
        Handles(replies) => {
            writer.byte(response_tag::HANDLES);
            write_batch_count(writer, replies.len())?;
            for (ordinal, reply) in replies.iter().enumerate() {
                writer.byte(ordinal as u8);
                match reply {
                    Ok(response @ (Response::Done | Response::Opened { .. })) => {
                        write_response(writer, response)?;
                    }
                    Err(fault) if *fault != Fault::Disconnected => {
                        writer.byte(response_tag::FAULT);
                        writer.byte(fault_tag(*fault));
                    }
                    _ => return Err(invalid_message()),
                }
            }
        }
        MissingChild | Browsed { .. } => return Err(invalid_message()),
    }
    Ok(())
}

pub(super) fn decode_response(body: &[u8]) -> io::Result<(u64, Result<Response, Fault>)> {
    let (mut reader, sequence, tag) = Reader::new(body)?;
    let response = match tag {
        response_tag::FAULT => Err(decode_fault(reader.byte()?)?),
        response_tag::BROWSED => {
            let window = reader.browse_window()?;
            let epoch = reader.u64()?;
            let delegated = reader.flag()?;
            let mut payload = Reader(reader.bytes(MAX_BROWSE_REPLY)?);
            let tag = payload.byte()?;
            let reply = match tag {
                response_tag::MISSING_CHILD => Response::MissingChild,
                _ => read_response(&mut payload, tag)?,
            };
            payload.finish()?;
            if !browse_reply(&reply, delegated) {
                return Err(invalid_frame());
            }
            Ok(Response::Browsed {
                window,
                epoch,
                delegated,
                reply: Box::new(reply),
            })
        }
        _ => Ok(read_response(&mut reader, tag)?),
    };
    reader.finish()?;
    Ok((sequence, response))
}

fn browse_reply(reply: &Response, delegated: bool) -> bool {
    matches!(
        reply,
        Response::Done
            | Response::Attr(_)
            | Response::Opened { .. }
            | Response::Directory { .. }
            | Response::Rows(_)
            | Response::Handles(_)
    ) || (delegated && matches!(reply, Response::MissingChild))
}

fn read_response(reader: &mut Reader<'_>, tag: u8) -> io::Result<Response> {
    use Response::*;
    Ok(match tag {
        response_tag::DONE => Done,
        response_tag::ATTR => Attr(reader.attr()?),
        response_tag::OPENED => Opened {
            attr: reader.attr()?,
            handle: reader.id()?,
        },
        response_tag::DIRECTORY => Directory {
            attr: reader.attr()?,
            handle: reader.id()?,
            rows: reader.option(Reader::rows)?,
        },
        response_tag::DATA => {
            let generation = reader.u64()?;
            let file_size = reader.u64()?;
            let delegated = reader.flag()?;
            let bytes = reader.option(|reader| reader.bytes(MAX_IO))?;
            if delegated && bytes.is_some() {
                return Err(invalid_frame());
            }
            Data {
                generation,
                file_size,
                bytes: bytes.map(<[u8]>::to_vec),
                delegated,
            }
        }
        response_tag::WRITTEN => Written(reader.length(MAX_IO)? as u32),
        response_tag::ROWS => Rows(reader.rows()?),
        response_tag::HANDLES => {
            let count = read_batch_count(reader)?;
            let replies = (0..count)
                .map(|ordinal| {
                    if reader.byte()? != ordinal {
                        return Err(invalid_frame());
                    }
                    let tag = reader.byte()?;
                    match tag {
                        response_tag::DONE | response_tag::OPENED => {
                            read_response(reader, tag).map(Ok)
                        }
                        response_tag::FAULT => {
                            let fault = decode_fault(reader.byte()?)?;
                            if fault == Fault::Disconnected {
                                return Err(invalid_frame());
                            }
                            Ok(Err(fault))
                        }
                        _ => Err(invalid_frame()),
                    }
                })
                .collect::<io::Result<_>>()?;
            Handles(replies)
        }
        response_tag::STAT => Stat {
            entries: reader.u64()?,
            capacity: reader.u64()?,
        },
        _ => return Err(invalid_frame()),
    })
}

fn write_batch_count(writer: &mut Writer, count: usize) -> io::Result<()> {
    if !valid_handle_batch(count) {
        return Err(invalid_message());
    }
    writer.byte(count as u8);
    Ok(())
}

fn read_batch_count(reader: &mut Reader<'_>) -> io::Result<u8> {
    let count = reader.byte()?;
    if !valid_handle_batch(usize::from(count)) {
        return Err(invalid_frame());
    }
    Ok(count)
}

fn dot_entry(name: &str) -> bool {
    matches!(name, "." | "..")
}

fn valid_name(name: &str, allow_dot: bool) -> bool {
    (allow_dot && dot_entry(name)) || validate_filename(name).is_ok()
}

fn invalid_message() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid coordination message")
}

pub(super) fn invalid_frame() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid coordination frame")
}

fn encode_length(length: usize, limit: usize) -> io::Result<[u8; LENGTH_BYTES]> {
    if length > limit {
        return Err(invalid_message());
    }
    Ok(u32::try_from(length)
        .map_err(|_| invalid_message())?
        .to_be_bytes())
}

pub(super) struct Writer(pub(super) Vec<u8>);

impl Writer {
    fn new(sequence: u64) -> io::Result<Self> {
        let mut writer = Self(Vec::new());
        writer.id(sequence)?;
        Ok(writer)
    }

    pub(super) fn byte(&mut self, value: u8) {
        self.0.push(value);
    }

    pub(super) fn u64(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_be_bytes());
    }

    fn id(&mut self, value: u64) -> io::Result<()> {
        if value == 0 {
            return Err(invalid_message());
        }
        self.u64(value);
        Ok(())
    }

    pub(super) fn length(&mut self, length: usize, limit: usize) -> io::Result<()> {
        self.0.extend_from_slice(&encode_length(length, limit)?);
        Ok(())
    }

    fn payload(
        &mut self,
        limit: usize,
        encode: impl FnOnce(&mut Self) -> io::Result<()>,
    ) -> io::Result<()> {
        let length_at = self.0.len();
        self.0.extend_from_slice(&[0; LENGTH_BYTES]);
        let payload_at = self.0.len();
        encode(self)?;
        let length = encode_length(self.0.len() - payload_at, limit)?;
        self.0[length_at..payload_at].copy_from_slice(&length);
        Ok(())
    }

    pub(super) fn bytes(&mut self, bytes: &[u8], limit: usize) -> io::Result<()> {
        self.length(bytes.len(), limit)?;
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn name(&mut self, name: &str, allow_dot: bool) -> io::Result<()> {
        if !valid_name(name, allow_dot) {
            return Err(invalid_message());
        }
        self.bytes(name.as_bytes(), MAX_FILENAME_BYTES)
    }

    pub(super) fn flag(&mut self, value: bool) {
        self.byte(u8::from(value));
    }

    pub(super) fn option<T>(
        &mut self,
        value: Option<T>,
        encode: impl FnOnce(&mut Self, T) -> io::Result<()>,
    ) -> io::Result<()> {
        self.flag(value.is_some());
        if let Some(value) = value {
            encode(self, value)?;
        }
        Ok(())
    }

    fn access(&mut self, access: Access) {
        self.byte(
            u8::from(access.read) | u8::from(access.write) << 1 | u8::from(access.truncate) << 2,
        );
    }

    fn browse_window(&mut self, window: BrowseWindow) {
        self.byte(match window {
            BrowseWindow::Short => 0,
            BrowseWindow::Long => 1,
        });
    }

    pub(super) fn kind(&mut self, kind: Kind) {
        self.byte(match kind {
            Kind::File => 0,
            Kind::Directory => 1,
        });
    }

    fn attr(&mut self, attr: &Attr) -> io::Result<()> {
        self.id(attr.ino)?;
        self.kind(attr.kind);
        self.u64(attr.size);
        self.flag(attr.executable);
        self.flag(attr.linked);
        self.u64(attr.generation);
        Ok(())
    }

    fn rows(&mut self, rows: &[Row]) -> io::Result<()> {
        self.length(rows.len(), WINDOW)?;
        for row in rows {
            self.id(row.ino)?;
            self.kind(row.kind);
            self.name(&row.name, true)?;
        }
        Ok(())
    }
}

pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    fn new(body: &'a [u8]) -> io::Result<(Self, u64, u8)> {
        if body.len() > MAX_FRAME {
            return Err(invalid_frame());
        }
        let mut reader = Self(body);
        let sequence = reader.id()?;
        let tag = reader.byte()?;
        Ok((reader, sequence, tag))
    }

    pub(super) fn finish(self) -> io::Result<()> {
        if !self.0.is_empty() {
            return Err(invalid_frame());
        }
        Ok(())
    }

    fn fixed<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let (value, rest) = self.0.split_first_chunk().ok_or_else(invalid_frame)?;
        self.0 = rest;
        Ok(*value)
    }

    pub(super) fn byte(&mut self) -> io::Result<u8> {
        Ok(self.fixed::<1>()?[0])
    }

    pub(super) fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }

    fn id(&mut self) -> io::Result<u64> {
        let value = self.u64()?;
        if value == 0 {
            return Err(invalid_frame());
        }
        Ok(value)
    }

    pub(super) fn length(&mut self, limit: usize) -> io::Result<usize> {
        let length = u32::from_be_bytes(self.fixed()?) as usize;
        if length > limit {
            return Err(invalid_frame());
        }
        Ok(length)
    }

    pub(super) fn bytes(&mut self, limit: usize) -> io::Result<&'a [u8]> {
        let length = self.length(limit)?;
        let (value, rest) = self.0.split_at_checked(length).ok_or_else(invalid_frame)?;
        self.0 = rest;
        Ok(value)
    }

    pub(super) fn flag(&mut self) -> io::Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid_frame()),
        }
    }

    pub(super) fn option<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> io::Result<Option<T>> {
        self.flag()?.then(|| decode(self)).transpose()
    }

    fn name(&mut self, allow_dot: bool) -> io::Result<String> {
        let name = str::from_utf8(self.bytes(MAX_FILENAME_BYTES)?).map_err(|_| invalid_frame())?;
        if !valid_name(name, allow_dot) {
            return Err(invalid_frame());
        }
        Ok(name.to_owned())
    }

    fn access(&mut self) -> io::Result<Access> {
        let flags = self.byte()?;
        if flags & !0b111 != 0 {
            return Err(invalid_frame());
        }
        Ok(Access {
            read: flags & 1 != 0,
            write: flags & 2 != 0,
            truncate: flags & 4 != 0,
        })
    }

    fn browse_window(&mut self) -> io::Result<BrowseWindow> {
        match self.byte()? {
            0 => Ok(BrowseWindow::Short),
            1 => Ok(BrowseWindow::Long),
            _ => Err(invalid_frame()),
        }
    }

    pub(super) fn kind(&mut self) -> io::Result<Kind> {
        match self.byte()? {
            0 => Ok(Kind::File),
            1 => Ok(Kind::Directory),
            _ => Err(invalid_frame()),
        }
    }

    fn attr(&mut self) -> io::Result<Attr> {
        Ok(Attr {
            ino: self.id()?,
            kind: self.kind()?,
            size: self.u64()?,
            executable: self.flag()?,
            linked: self.flag()?,
            generation: self.u64()?,
        })
    }

    fn rows(&mut self) -> io::Result<Vec<Row>> {
        let count = self.length(WINDOW)?;
        if self.0.len() < count * (ID_BYTES + 1 + LENGTH_BYTES + 1) {
            return Err(invalid_frame());
        }
        (0..count)
            .map(|_| {
                Ok(Row {
                    ino: self.id()?,
                    kind: self.kind()?,
                    name: self.name(true)?,
                })
            })
            .collect()
    }
}

pub(super) fn fault_tag(fault: Fault) -> u8 {
    use Fault::*;
    match fault {
        Missing => 1,
        Exists => 2,
        NotDirectory => 3,
        IsDirectory => 4,
        NotEmpty => 5,
        Invalid => 6,
        BadHandle => 7,
        Stale => 8,
        TooLarge => 9,
        Full => 10,
        Busy => 11,
        Denied => 12,
        Unsupported => 13,
        Io => 14,
        Disconnected => 15,
    }
}

pub(super) fn decode_fault(tag: u8) -> io::Result<Fault> {
    use Fault::*;
    match tag {
        1 => Ok(Missing),
        2 => Ok(Exists),
        3 => Ok(NotDirectory),
        4 => Ok(IsDirectory),
        5 => Ok(NotEmpty),
        6 => Ok(Invalid),
        7 => Ok(BadHandle),
        8 => Ok(Stale),
        9 => Ok(TooLarge),
        10 => Ok(Full),
        11 => Ok(Busy),
        12 => Ok(Denied),
        13 => Ok(Unsupported),
        14 => Ok(Io),
        15 => Ok(Disconnected),
        _ => Err(invalid_frame()),
    }
}

#[cfg(test)]
mod tests;
