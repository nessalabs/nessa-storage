use super::super::{Request, Response, Row, WINDOW};

#[derive(Default)]
pub(super) struct Listing {
    entry: Option<Entry>,
}

struct Entry {
    ino: u64,
    handle: u64,
    start: u64,
    rows: Vec<Row>,
    eof: bool,
}

impl Listing {
    pub(super) fn clear(&mut self) {
        self.entry = None;
    }

    pub(super) fn hit(&self, request: &Request) -> Option<Response> {
        let Request::ReadDir {
            ino,
            handle,
            offset,
        } = *request
        else {
            return None;
        };
        let entry = self.entry.as_ref()?;
        if !entry.matches(ino, handle) {
            return None;
        }
        let index = offset.checked_sub(entry.start)?;
        let rows = if index < entry.rows.len() as u64 {
            entry.rows[index as usize..].to_vec()
        } else {
            entry.eof.then(Vec::new)?
        };
        Some(Response::Rows(rows))
    }

    pub(super) fn before_exchange(&mut self, request: &Request) {
        let (ino, handle) = match *request {
            Request::Close { ino, handle } | Request::ReadDir { ino, handle, .. } => (ino, handle),
            _ => return,
        };
        if self
            .entry
            .as_ref()
            .is_some_and(|entry| entry.matches(ino, handle))
        {
            self.clear();
        }
    }

    pub(super) fn observe(&mut self, request: &Request, response: &mut Response) {
        match (request, response) {
            (Request::OpenDir { ino }, Response::Directory { handle, rows, .. }) => {
                if let Some(rows) = rows.take() {
                    self.install(*ino, *handle, 0, rows);
                }
            }
            (
                Request::ReadDir {
                    ino,
                    handle,
                    offset,
                },
                Response::Rows(rows),
            ) => self.install(*ino, *handle, *offset, rows.clone()),
            _ => {}
        }
    }

    fn install(&mut self, ino: u64, handle: u64, start: u64, rows: Vec<Row>) {
        let eof = rows.is_empty() || (start.is_multiple_of(WINDOW as u64) && rows.len() < WINDOW);
        self.entry = Some(Entry {
            ino,
            handle,
            start,
            rows,
            eof,
        });
    }
}

impl Entry {
    fn matches(&self, ino: u64, handle: u64) -> bool {
        self.ino == ino && self.handle == handle
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use nessa_storage_core::identity::INODE_HINT_BIT;

    use super::super::super::{Attr, BrowseWindow, Fault, Kind, LeaseClock, ROOT};
    use super::super::ReadCache;
    use super::{Request, Response, Row, WINDOW};

    fn rows(ino: u64, start: u64, count: usize) -> Vec<Row> {
        (start..start + count as u64)
            .map(|offset| match offset {
                0 => Row {
                    ino,
                    name: ".".to_owned(),
                    kind: Kind::Directory,
                },
                1 => Row {
                    ino: ROOT,
                    name: "..".to_owned(),
                    kind: Kind::Directory,
                },
                _ => Row {
                    ino: INODE_HINT_BIT | offset,
                    name: format!("child-{offset:020}"),
                    kind: Kind::File,
                },
            })
            .collect()
    }

    fn exchange(
        cache: &mut ReadCache,
        request: Request,
        reply: Result<Response, Fault>,
    ) -> Result<Response, Fault> {
        let wrapped = cache.clock.is_some() && request.browsable();
        let expected = if wrapped {
            Request::Browse(BrowseWindow::Short, Box::new(request.clone()))
        } else {
            request.clone()
        };
        let mut reply = Some(reply);
        let result = cache.call(&request, |wire| {
            assert_eq!(*wire, expected);
            let response = reply
                .take()
                .expect("one exchange per request")
                .map(|response| {
                    if wrapped {
                        Response::Browsed {
                            window: BrowseWindow::Short,
                            epoch: 0,
                            delegated: true,
                            reply: Box::new(response),
                        }
                    } else {
                        response
                    }
                });
            if let Ok(response) = &response {
                assert!(wire.accepts(response), "invalid fixture reply for {wire:?}");
            }
            response
        });
        assert!(reply.is_none(), "{request:?} unexpectedly hit the cache");
        result
    }

    fn open(cache: &mut ReadCache, ino: u64, handle: u64, count: usize) {
        let attr = Attr {
            ino,
            kind: Kind::Directory,
            size: 0,
            executable: true,
            linked: true,
            generation: 0,
        };
        let response = exchange(
            cache,
            Request::OpenDir { ino },
            Ok(Response::Directory {
                attr,
                handle,
                rows: Some(rows(ino, 0, count)),
            }),
        );
        assert_eq!(
            response,
            Ok(Response::Directory {
                attr,
                handle,
                rows: None,
            })
        );
    }

    fn read(ino: u64, handle: u64, offset: u64) -> Request {
        Request::ReadDir {
            ino,
            handle,
            offset,
        }
    }

    fn local(cache: &mut ReadCache, ino: u64, handle: u64, offset: u64, count: usize) {
        let response = cache.call(&read(ino, handle, offset), |_| {
            panic!("covered offset {offset} fetched from the coordinator")
        });
        assert_eq!(response, Ok(Response::Rows(rows(ino, offset, count))));
    }

    fn fetch(cache: &mut ReadCache, ino: u64, handle: u64, offset: u64, count: usize) {
        let response = Response::Rows(rows(ino, offset, count));
        assert_eq!(
            exchange(cache, read(ino, handle, offset), Ok(response.clone())),
            Ok(response)
        );
    }

    #[test]
    fn spec_meta_002_offsets() {
        let mut cache = ReadCache::new(None);
        let handle = 1;
        let width = WINDOW as u64;
        open(&mut cache, ROOT, handle, WINDOW);
        local(&mut cache, ROOT, handle, 0, WINDOW);
        local(&mut cache, ROOT, handle, 1, WINDOW - 1);
        local(&mut cache, ROOT, handle, width - 1, 1);
        fetch(&mut cache, ROOT, handle, width, WINDOW);

        let suffix = 2 * width - 2;
        fetch(&mut cache, ROOT, handle, 2 * width, 2);
        fetch(&mut cache, ROOT, handle, suffix, 2);
        local(&mut cache, ROOT, handle, suffix + 1, 1);
        fetch(&mut cache, ROOT, handle, 2 * width, 2);
        let end = 2 * width + 2;
        local(&mut cache, ROOT, handle, end - 1, 1);
        local(&mut cache, ROOT, handle, end, 0);
        fetch(&mut cache, ROOT, handle, suffix, 2);
        fetch(&mut cache, ROOT, handle, end, 0);
        local(&mut cache, ROOT, handle, end, 0);
        local(&mut cache, ROOT, handle, u64::MAX, 0);
        fetch(&mut cache, ROOT, handle, end - 1, 1);

        let short = 2;
        open(&mut cache, ROOT, short, 3);
        local(&mut cache, ROOT, short, 2, 1);
        local(&mut cache, ROOT, short, 3, 0);
        local(&mut cache, ROOT, short, u64::MAX, 0);

        let full_tail = 3;
        open(&mut cache, ROOT, full_tail, WINDOW);
        fetch(&mut cache, ROOT, full_tail, width, WINDOW);
        local(&mut cache, ROOT, full_tail, 2 * width - 1, 1);
        fetch(&mut cache, ROOT, full_tail, 2 * width, 0);
        local(&mut cache, ROOT, full_tail, 2 * width, 0);
    }

    #[test]
    fn spec_meta_002_handles() {
        let mut cache = ReadCache::new(None);
        let first = 1;
        let second = 2;
        open(&mut cache, ROOT, first, 3);
        open(&mut cache, ROOT, second, 4);
        local(&mut cache, ROOT, second, 2, 2);
        fetch(&mut cache, ROOT, first, 2, 1);
        assert_eq!(
            exchange(&mut cache, read(ROOT + 1, first, 2), Err(Fault::BadHandle)),
            Err(Fault::BadHandle)
        );
        local(&mut cache, ROOT, first, 2, 1);
        fetch(&mut cache, ROOT, second, 2, 2);
    }

    struct FixedClock;

    impl LeaseClock for FixedClock {
        fn now(&self) -> Result<Duration, Fault> {
            Ok(Duration::ZERO)
        }

        fn wait(&self, _: Duration) -> Result<(), Fault> {
            panic!("a read grant needs no wait")
        }
    }

    #[test]
    fn directory_hit_preserves_the_file_read_grant() {
        let mut cache = ReadCache::new(Some(Arc::new(FixedClock)));
        open(&mut cache, ROOT, 1, 3);
        let file_read = Request::Read {
            ino: ROOT + 1,
            handle: 2,
            offset: 0,
            size: 1,
            known: None,
            delegate: false,
        };
        let data = Response::Data {
            generation: 1,
            file_size: 1,
            bytes: Some(vec![7]),
            delegated: false,
        };
        assert_eq!(
            exchange(&mut cache, file_read.clone(), Ok(data.clone())),
            Ok(data.clone())
        );
        assert_eq!(
            cache.call(&file_read, |wire| {
                assert!(matches!(
                    wire,
                    Request::Read {
                        known: Some(1),
                        delegate: true,
                        ..
                    }
                ));
                Ok(Response::Data {
                    generation: 1,
                    file_size: 1,
                    bytes: None,
                    delegated: true,
                })
            }),
            Ok(data.clone())
        );
        local(&mut cache, ROOT, 1, 0, 3);
        assert_eq!(
            cache.call(&file_read, |_| panic!(
                "local directory hit surrendered the grant"
            )),
            Ok(data)
        );
    }

    #[test]
    fn caller_envelope_cannot_close_a_cached_listing() {
        let mut cache = ReadCache::new(Some(Arc::new(FixedClock)));
        let handle = 1;
        open(&mut cache, ROOT, handle, 3);
        let close = Request::Close { ino: ROOT, handle };
        let envelope = Request::Browse(BrowseWindow::Short, Box::new(close.clone()));
        assert_eq!(
            cache.call(&envelope, |_| panic!(
                "caller envelope reached the connection"
            )),
            Err(Fault::Invalid),
        );
        local(&mut cache, ROOT, handle, 2, 1);

        assert_eq!(
            exchange(&mut cache, close, Ok(Response::Done)),
            Ok(Response::Done)
        );
        assert_eq!(
            exchange(&mut cache, read(ROOT, handle, 2), Err(Fault::BadHandle)),
            Err(Fault::BadHandle),
        );
    }

    #[test]
    fn spec_meta_002_close() {
        let mut cache = ReadCache::new(None);
        for (handle, reply) in [(1, Ok(Response::Done)), (2, Err(Fault::BadHandle))] {
            open(&mut cache, ROOT, handle, 3);
            let unrelated = Request::Close {
                ino: ROOT,
                handle: handle + 1,
            };
            assert_eq!(
                exchange(&mut cache, unrelated, Err(Fault::BadHandle)),
                Err(Fault::BadHandle)
            );
            local(&mut cache, ROOT, handle, 2, 1);
            let close = Request::Close { ino: ROOT, handle };
            assert_eq!(exchange(&mut cache, close, reply.clone()), reply);
            assert_eq!(
                exchange(&mut cache, read(ROOT, handle, 2), Err(Fault::BadHandle)),
                Err(Fault::BadHandle)
            );
        }

        let stale = 3;
        open(&mut cache, ROOT, stale, WINDOW);
        for offset in [WINDOW as u64, 0] {
            assert_eq!(
                exchange(&mut cache, read(ROOT, stale, offset), Err(Fault::BadHandle)),
                Err(Fault::BadHandle)
            );
        }

        let handle = 4;
        open(&mut cache, ROOT, handle, 3);
        cache.clear();
        assert_eq!(
            exchange(&mut cache, read(ROOT, handle, 2), Err(Fault::Disconnected)),
            Err(Fault::Disconnected)
        );
    }
}
