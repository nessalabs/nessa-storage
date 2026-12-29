mod admission;
mod browse;
mod listing;
mod stream;

#[cfg(test)]
mod tests;

use std::{ops::Range, sync::Arc, time::Duration};

pub use self::admission::ByteAdmission;

use self::stream::{Stream, Window};
use super::{CLIENT_WINDOW, Fault, LeaseClock, Request, Response};

/// A verified byte window and the file state it was fetched from.
pub struct Page {
    pub generation: u64,
    pub file_size: u64,
    pub bytes: Vec<u8>,
}

/// Optional byte windows retained for one coordinator connection.
pub trait PageCache: Send {
    fn get(&mut self, ino: u64, offset: u64, size: u32) -> Option<Page>;
    fn insert(&mut self, ino: u64, offset: u64, size: u32, page: &Page);
    fn clear(&mut self);
}

/// The retained read and directory windows on a serialized coordinator connection.
pub struct ReadCache {
    entry: Option<Entry>,
    pages: Option<Box<dyn PageCache>>,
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
            pages: None,
            browse: browse::Browse::default(),
            listing: listing::Listing::default(),
            stream: Stream::default(),
            grant: None,
            clock,
            last: Duration::ZERO,
        }
    }

    pub fn with_pages(clock: Option<Arc<dyn LeaseClock>>, pages: Box<dyn PageCache>) -> Self {
        Self {
            pages: Some(pages),
            ..Self::new(clock)
        }
    }

    pub fn clear(&mut self) {
        self.clear_read();
        if let Some(pages) = &mut self.pages {
            pages.clear();
        }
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
        let result = self.dispatch(request, exchange);
        if result == Err(Fault::Disconnected) {
            self.clear();
        } else if result.is_err() && matches!(request, Request::Read { .. }) {
            self.clear_read();
        }
        result
    }

    fn dispatch(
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
        self.read(demand, exchange)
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
        let secondary = if cached.is_none() {
            self.pages
                .as_mut()
                .and_then(|pages| pages.get(demand.ino, demand.start, demand.len() as u32))
                .filter(|page| {
                    let expected =
                        (demand.len() as u64).min(page.file_size.saturating_sub(demand.start));
                    page.bytes.len() as u64 == expected
                })
                .map(|page| Entry {
                    window: demand,
                    page,
                })
        } else {
            None
        };
        let cached = cached.or_else(|| {
            secondary
                .as_ref()
                .map(|entry| (entry, 0..entry.page.bytes.len()))
        });
        let known = cached.as_ref().map(|(entry, _)| entry.page.generation);
        let mut fetch = demand;
        if adjacent
            && known.is_none()
            && let Some(entry) = &previous
            && entry.window.same_handle(demand)
        {
            fetch = self.stream.expand(demand, entry.page.file_size);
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
                && generation != entry.page.generation
            {
                self.stream.reset_growth();
                bytes.truncate(demand.len());
                fetch = demand;
            }
            let page = Page {
                generation,
                file_size,
                bytes,
            };
            let entry = Entry {
                window: fetch,
                page,
            };
            let response = entry.response(0..entry.page.bytes.len().min(demand.len()));
            if let Some(pages) = &mut self.pages {
                pages.insert(fetch.ino, fetch.start, fetch.len() as u32, &entry.page);
            }
            self.entry = Some(entry);
            return Ok(response);
        }

        let (entry, slice) = cached.ok_or(Fault::Disconnected)?;
        if generation != entry.page.generation || file_size != entry.page.file_size {
            return Err(Fault::Disconnected);
        }
        if delegated
            && let Some(end) = until
            && self.now().is_some_and(|now| now < end)
        {
            self.grant = Some(Grant::File(end));
        }
        let response = entry.response(slice);
        self.entry = secondary.or(previous);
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
    page: Page,
}

impl Entry {
    fn slice(&self, requested: Window) -> Option<Range<usize>> {
        let window = self.window;
        if !window.same_handle(requested) || requested.start < window.start {
            return None;
        }
        if requested.end > window.end
            && (requested.start >= self.page.file_size || self.page.file_size > window.end)
        {
            return None;
        }
        let start = (requested.start - window.start) as usize;
        let end = (requested.end - window.start) as usize;
        Some(start.min(self.page.bytes.len())..end.min(self.page.bytes.len()))
    }

    fn response(&self, slice: Range<usize>) -> Response {
        data(
            self.page.generation,
            self.page.file_size,
            self.page.bytes[slice].to_vec(),
        )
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
