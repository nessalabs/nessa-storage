mod browse;
mod listing;
mod stream;

#[cfg(test)]
mod tests;

use std::{ops::Range, sync::Arc, time::Duration};

use self::stream::{Stream, Window};
use super::{CLIENT_WINDOW, Fault, LeaseClock, Request, Response};

/// The retained read and directory windows on a serialized coordinator connection.
pub struct ReadCache {
    entry: Option<Entry>,
    browse: browse::Browse,
    listing: listing::Listing,
    stream: Stream,
    grant: Option<Grant>,
    clock: Option<Arc<dyn LeaseClock>>,
    last: Duration,
}

impl ReadCache {
    pub fn new(clock: Option<Arc<dyn LeaseClock>>) -> Self {
        Self {
            entry: None,
            browse: browse::Browse::default(),
            listing: listing::Listing::default(),
            stream: Stream::default(),
            grant: None,
            clock,
            last: Duration::ZERO,
        }
    }

    pub fn clear(&mut self) {
        self.clear_read();
        self.browse.clear();
        self.listing.clear();
    }

    /// Reports whether a local permission deadline is installed.
    pub fn has_grant(&self) -> bool {
        self.grant.is_some()
    }

    /// Serve an unconditional caller request or send a wire request.
    /// The exchange validates replies against the wire request.
    pub fn call(
        &mut self,
        request: &Request,
        exchange: impl FnOnce(&Request) -> Result<Response, Fault>,
    ) -> Result<Response, Fault> {
        if matches!(request, Request::Browse(_)) {
            return Err(Fault::Invalid);
        }
        if let Some(rows) = self.listing.hit(request) {
            return Ok(rows);
        }
        let Request::Read {
            ino,
            handle,
            offset,
            size,
            ..
        } = *request
        else {
            return self.metadata(request, exchange);
        };

        let Some(demand) = Window::new(ino, handle, offset, size) else {
            self.clear_read();
            return exchange(&Request::Read {
                ino,
                handle,
                offset,
                size,
                known: None,
                delegate: false,
            });
        };
        let result = self.read(demand, exchange);
        if result.is_err() {
            self.clear_read();
        }
        result
    }

    fn metadata(
        &mut self,
        request: &Request,
        exchange: impl FnOnce(&Request) -> Result<Response, Fault>,
    ) -> Result<Response, Fault> {
        if let Some(Grant::Browse(end)) = self.grant
            && matches!(
                request,
                Request::Lookup { .. } | Request::Attr { handle: None, .. }
            )
            && self.now().is_some_and(|now| now < end)
            && let Some(response) = self.browse.hit(request)
        {
            return Ok(response);
        }
        if let Request::Forget { ino, count } = *request {
            let count = self.browse.forget(ino, count);
            if count == 0 {
                return Ok(Response::Done);
            }
            self.grant = None;
            return exchange(&Request::Forget { ino, count });
        }

        self.grant = None;
        if let Request::Close { ino, handle } = *request
            && self
                .entry
                .as_ref()
                .is_some_and(|entry| entry.window.ino == ino && entry.window.handle == handle)
        {
            self.clear_read();
        }

        self.listing.before_exchange(request);
        let until = if request.browsable() {
            self.now().and_then(|now| now.checked_add(CLIENT_WINDOW))
        } else {
            None
        };
        let mut response = if let Some(end) = until {
            let Response::Browsed {
                epoch,
                delegated,
                reply,
            } = exchange(&Request::Browse(Box::new(request.clone())))?
            else {
                return Err(Fault::Disconnected);
            };
            if delegated && self.now().is_some_and(|now| now < end) {
                self.grant = Some(Grant::Browse(end));
            }
            if self.clock.is_some() {
                self.browse.observe(epoch, request, &reply);
            }
            *reply
        } else {
            exchange(request)?
        };
        self.listing.observe(request, &mut response);
        Ok(response)
    }

    fn read(
        &mut self,
        demand: Window,
        exchange: impl FnOnce(&Request) -> Result<Response, Fault>,
    ) -> Result<Response, Fault> {
        let adjacent = self.stream.observe(demand);
        let previous = self.entry.take();
        let cached = previous
            .as_ref()
            .and_then(|entry| entry.slice(demand).map(|slice| (entry, slice)));
        let now = cached.as_ref().and_then(|_| self.now());
        let grant = self.grant.take();
        if let Some((entry, slice)) = &cached
            && let Some(Grant::File(end)) = grant
            && now.is_some_and(|now| now < end)
        {
            let response = entry.response(slice.clone());
            self.entry = previous;
            self.grant = grant;
            return Ok(response);
        }

        let until = now.and_then(|time| time.checked_add(CLIENT_WINDOW));
        let known = cached.as_ref().map(|(entry, _)| entry.generation);
        let mut fetch = demand;
        if adjacent
            && known.is_none()
            && let Some(entry) = &previous
            && entry.window.same_handle(demand)
        {
            fetch = self.stream.expand(demand, entry.file_size);
        }
        let response = exchange(&fetch.request(known, until.is_some()))?;

        let Response::Data {
            generation,
            file_size,
            bytes,
            delegated,
        } = response
        else {
            return Err(Fault::Disconnected);
        };
        if let Some(mut bytes) = bytes {
            if let Some(entry) = previous
                && entry.window.same_handle(demand)
                && generation != entry.generation
            {
                self.stream.reset_growth();
                bytes.truncate(demand.len());
                fetch = demand;
            }
            let response = data(
                generation,
                file_size,
                bytes[..bytes.len().min(demand.len())].to_vec(),
            );
            self.entry = Some(Entry {
                window: fetch,
                generation,
                file_size,
                bytes,
            });
            return Ok(response);
        }

        let (entry, slice) = cached.ok_or(Fault::Disconnected)?;
        if file_size != entry.file_size {
            return Err(Fault::Disconnected);
        }
        if delegated
            && let Some(end) = until
            && self.now().is_some_and(|now| now < end)
        {
            self.grant = Some(Grant::File(end));
        }
        let response = entry.response(slice);
        self.entry = previous;
        Ok(response)
    }

    fn clear_read(&mut self) {
        self.entry = None;
        self.stream = Stream::default();
        self.grant = None;
    }

    fn now(&mut self) -> Option<Duration> {
        match self.clock.as_ref()?.now() {
            Ok(now) if now >= self.last => {
                self.last = now;
                Some(now)
            }
            _ => {
                self.clock = None;
                self.grant = None;
                self.browse.clear();
                None
            }
        }
    }
}

enum Grant {
    File(Duration),
    Browse(Duration),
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
        if !window.same_handle(requested) || requested.start < window.start {
            return None;
        }
        if requested.end > window.end
            && (requested.start >= self.file_size || self.file_size > window.end)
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
