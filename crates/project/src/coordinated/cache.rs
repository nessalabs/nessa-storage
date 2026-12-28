use std::{ops::Range, sync::Arc, time::Duration};

use super::{CLIENT_WINDOW, Fault, LeaseClock, MAX_IO, Request, Response};

/// The single retained read window on a serialized coordinator connection.
pub struct ReadCache {
    entry: Option<Entry>,
    deadline: Option<Duration>,
    clock: Option<Arc<dyn LeaseClock>>,
    last: Duration,
}

impl ReadCache {
    pub fn new(clock: Option<Arc<dyn LeaseClock>>) -> Self {
        Self {
            entry: None,
            deadline: None,
            clock,
            last: Duration::ZERO,
        }
    }

    pub fn clear(&mut self) {
        self.entry = None;
        self.deadline = None;
    }

    /// Serve an unconditional caller read or exchange a wire request.
    /// The exchange validates replies against the wire request.
    pub fn call(
        &mut self,
        request: &Request,
        exchange: impl FnOnce(&Request) -> Result<Response, Fault>,
    ) -> Result<Response, Fault> {
        let Request::Read {
            ino,
            handle,
            offset,
            size,
            ..
        } = *request
        else {
            self.deadline = None;
            if let Request::Close { ino, handle } = *request
                && self
                    .entry
                    .as_ref()
                    .is_some_and(|entry| entry.window.ino == ino && entry.window.handle == handle)
            {
                self.entry = None;
            }
            return exchange(request);
        };
        let window = Window::new(ino, handle, offset, size);
        let cached = self.entry.take().and_then(|entry| {
            let slice = entry.slice(window?)?;
            Some((entry, slice))
        });
        let now = cached.as_ref().and_then(|_| self.now());
        let deadline = self.deadline.take();
        if let Some((entry, slice)) = &cached
            && now.zip(deadline).is_some_and(|(now, end)| now < end)
        {
            let response = entry.response(slice.clone());
            self.entry = cached.map(|(entry, _)| entry);
            self.deadline = deadline;
            return Ok(response);
        }
        let until = now.and_then(|time| time.checked_add(CLIENT_WINDOW));
        let response = exchange(&Request::Read {
            ino,
            handle,
            offset,
            size,
            known: cached.as_ref().map(|(entry, _)| entry.generation),
            delegate: until.is_some(),
        })?;
        let Response::Data {
            generation,
            file_size,
            bytes,
            delegated,
        } = response
        else {
            return Err(Fault::Disconnected);
        };
        if let Some(bytes) = bytes {
            drop(cached);
            self.entry = window.map(|window| Entry {
                window,
                generation,
                file_size,
                bytes: bytes.clone(),
            });
            return Ok(data(generation, file_size, bytes));
        }
        let (entry, slice) = cached.ok_or(Fault::Disconnected)?;
        if file_size != entry.file_size {
            return Err(Fault::Disconnected);
        }
        if delegated
            && let Some(end) = until
            && self.now().is_some_and(|now| now < end)
        {
            self.deadline = Some(end);
        }
        let response = entry.response(slice);
        self.entry = Some(entry);
        Ok(response)
    }

    fn now(&mut self) -> Option<Duration> {
        match self.clock.as_ref()?.now() {
            Ok(now) if now >= self.last => {
                self.last = now;
                Some(now)
            }
            _ => {
                self.clock = None;
                self.deadline = None;
                None
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Window {
    ino: u64,
    handle: u64,
    start: u64,
    end: u64,
}

impl Window {
    fn new(ino: u64, handle: u64, offset: u64, size: u32) -> Option<Self> {
        if size as usize > MAX_IO {
            return None;
        }
        Some(Self {
            ino,
            handle,
            start: offset,
            end: offset.checked_add(u64::from(size))?,
        })
    }
}

struct Entry {
    window: Window,
    generation: u64,
    file_size: u64,
    bytes: Vec<u8>,
}

impl Entry {
    fn slice(&self, requested: Window) -> Option<Range<usize>> {
        let window = self.window;
        if requested.ino != window.ino
            || requested.handle != window.handle
            || requested.start < window.start
            || requested.end > window.end
        {
            return None;
        }
        let start = (requested.start - window.start) as usize;
        let end = (requested.end - window.start) as usize;
        Some(start.min(self.bytes.len())..end.min(self.bytes.len()))
    }

    fn response(&self, slice: Range<usize>) -> Response {
        data(self.generation, self.file_size, self.bytes[slice].to_vec())
    }
}

fn data(generation: u64, file_size: u64, bytes: Vec<u8>) -> Response {
    Response::Data {
        generation,
        file_size,
        bytes: Some(bytes),
        delegated: false,
    }
}
