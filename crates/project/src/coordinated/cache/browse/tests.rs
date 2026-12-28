use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use super::super::super::{Access, CLIENT_WINDOW, Fault, Kind, LeaseClock};
use super::super::{ReadCache, data};
use super::{Attr, CREDIT_CAPACITY, GENERATION_CAPACITY, ROOT, Request, Response};

#[derive(Default)]
struct Clock(AtomicU64);

impl LeaseClock for Clock {
    fn now(&self) -> Result<Duration, Fault> {
        match self.0.load(Relaxed) {
            u64::MAX => Err(Fault::Io),
            millis => Ok(Duration::from_millis(millis)),
        }
    }

    fn wait(&self, _: Duration) -> Result<(), Fault> {
        panic!("client waited for a grant")
    }
}

fn setup() -> (ReadCache, Arc<Clock>) {
    let clock = Arc::new(Clock::default());
    (ReadCache::new(Some(clock.clone())), clock)
}

fn attr(ino: u64, kind: Kind) -> Attr {
    Attr {
        ino,
        kind,
        size: 0,
        executable: kind == Kind::Directory,
        linked: true,
        generation: 0,
    }
}

fn lookup(parent: u64, name: &str) -> Request {
    Request::Lookup {
        parent,
        name: name.to_owned(),
    }
}

fn stat(ino: u64) -> Request {
    Request::Attr { ino, handle: None }
}

fn exchange(
    cache: &mut ReadCache,
    request: &Request,
    expected: &Request,
    response: Result<Response, Fault>,
) -> Result<Response, Fault> {
    let mut called = false;
    let result = cache.call(request, |wire| {
        assert_eq!(wire, expected);
        if let Ok(response) = &response {
            assert!(wire.accepts(response), "{wire:?} refused {response:?}");
        }
        called = true;
        response
    });
    assert!(called, "expected {request:?} to use the connection");
    result
}

fn browsed(cache: &mut ReadCache, request: &Request, reply: Response, epoch: u64, delegated: bool) {
    let wire = Request::Browse(Box::new(request.clone()));
    let response = Response::Browsed {
        epoch,
        delegated,
        reply: Box::new(reply.clone()),
    };
    assert_eq!(exchange(cache, request, &wire, Ok(response)), Ok(reply));
}

fn plain(cache: &mut ReadCache, request: &Request, reply: Response) {
    assert_eq!(
        exchange(cache, request, request, Ok(reply.clone())),
        Ok(reply)
    );
}

fn local(cache: &mut ReadCache, request: &Request, reply: Response) {
    assert_eq!(
        cache.call(request, |_| panic!("expected local answer for {request:?}")),
        Ok(reply),
    );
}

fn forget(cache: &mut ReadCache, ino: u64, count: u64, remainder: u64) {
    let request = Request::Forget { ino, count };
    if remainder == 0 {
        local(cache, &request, Response::Done);
    } else {
        let wire = Request::Forget {
            ino,
            count: remainder,
        };
        assert_eq!(
            exchange(cache, &request, &wire, Ok(Response::Done)),
            Ok(Response::Done)
        );
    }
}

#[test]
fn spec_browse_002_hits() {
    let (mut cache, _) = setup();
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    let file = Response::Attr(attr(2, Kind::File));
    let request = lookup(ROOT, "entry");
    browsed(&mut cache, &stat(ROOT), root.clone(), 1, true);
    browsed(&mut cache, &request, file.clone(), 1, true);

    for handle in 1..=2 {
        local(&mut cache, &request, file.clone());
        local(&mut cache, &stat(2), file.clone());
        local(&mut cache, &stat(ROOT), root.clone());
        let open = Request::Open {
            ino: 2,
            access: Access {
                read: true,
                write: false,
                truncate: false,
            },
        };
        let opened = Response::Opened {
            attr: attr(2, Kind::File),
            handle,
        };
        browsed(&mut cache, &open, opened, 1, true);
    }

    let ancestor = lookup(ROOT, "ancestor");
    let directory = Response::Attr(attr(3, Kind::Directory));
    browsed(&mut cache, &ancestor, directory.clone(), 1, true);
    for ino in 4..4 + (2 * GENERATION_CAPACITY) as u64 {
        let name = lookup(3, &format!("file-{ino}"));
        browsed(
            &mut cache,
            &name,
            Response::Attr(attr(ino, Kind::File)),
            1,
            true,
        );
        local(&mut cache, &ancestor, directory.clone());
        local(&mut cache, &stat(3), directory.clone());
        local(&mut cache, &stat(ROOT), root.clone());
    }

    let missing = lookup(ROOT, "missing");
    let wire = Request::Browse(Box::new(missing.clone()));
    for _ in 0..2 {
        assert_eq!(
            exchange(&mut cache, &missing, &wire, Err(Fault::Missing)),
            Err(Fault::Missing)
        );
    }
}

#[test]
fn spec_browse_002_ownership() {
    let (mut cache, _) = setup();
    let parent = Response::Attr(attr(2, Kind::Directory));
    let child = Response::Attr(attr(3, Kind::File));
    let name = lookup(2, "file");
    let parent_name = lookup(ROOT, "parent");
    let by_handle = Request::Attr {
        ino: 3,
        handle: Some(1),
    };
    let detached = Response::Attr(Attr {
        linked: false,
        ..attr(3, Kind::File)
    });

    plain(&mut cache, &by_handle, child.clone());
    for _ in 0..2 {
        browsed(&mut cache, &stat(3), child.clone(), 1, true);
    }
    for _ in 0..2 {
        browsed(&mut cache, &stat(2), parent.clone(), 1, true);
        browsed(&mut cache, &name, child.clone(), 1, true);
    }
    local(&mut cache, &stat(3), child.clone());

    browsed(&mut cache, &parent_name, parent.clone(), 1, true);
    browsed(&mut cache, &name, child.clone(), 1, true);
    local(&mut cache, &name, child.clone());
    forget(&mut cache, 2, 1, 1);
    browsed(&mut cache, &parent_name, parent, 1, true);
    browsed(&mut cache, &name, child.clone(), 1, true);
    local(&mut cache, &name, child.clone());

    forget(&mut cache, 3, 6, 4);
    let close = Request::Close { ino: 2, handle: 2 };
    browsed(&mut cache, &close, Response::Done, 1, true);
    browsed(&mut cache, &name, child, 1, true);
    let close = Request::Close { ino: 2, handle: 3 };
    browsed(&mut cache, &close, Response::Done, 2, true);
    for _ in 0..2 {
        browsed(&mut cache, &stat(3), detached.clone(), 2, true);
    }
}

#[test]
fn spec_browse_002_forget() {
    let (mut cache, _) = setup();
    let file = Response::Attr(attr(2, Kind::File));
    let request = lookup(ROOT, "original");
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    browsed(&mut cache, &stat(ROOT), root.clone(), 1, true);
    browsed(&mut cache, &request, file.clone(), 1, true);
    local(&mut cache, &request, file.clone());
    local(&mut cache, &request, file.clone());
    for ino in 3..3 + (2 * GENERATION_CAPACITY) as u64 {
        let name = lookup(ROOT, &format!("file-{ino}"));
        browsed(
            &mut cache,
            &name,
            Response::Attr(attr(ino, Kind::File)),
            1,
            true,
        );
    }
    local(&mut cache, &stat(ROOT), root);
    browsed(&mut cache, &request, file, 1, true);
    forget(&mut cache, 2, 1, 0);
    forget(&mut cache, 2, 3, 2);

    for ino in 2..2 + CREDIT_CAPACITY as u64 {
        let name = lookup(ROOT, &format!("file-{ino}"));
        let file = Response::Attr(attr(ino, Kind::File));
        browsed(&mut cache, &name, file.clone(), 2, true);
        local(&mut cache, &name, file);
    }
    let extra = 2 + CREDIT_CAPACITY as u64;
    let name = lookup(ROOT, "extra");
    let file = Response::Attr(attr(extra, Kind::File));
    browsed(&mut cache, &name, file.clone(), 2, true);
    browsed(&mut cache, &name, file.clone(), 2, true);
    forget(&mut cache, 2, 1, 0);
    local(&mut cache, &name, file);
    forget(&mut cache, extra, 3, 2);
}

#[test]
fn spec_browse_002_expiry() {
    let (mut cache, clock) = setup();
    let file = Response::Attr(attr(2, Kind::File));
    let request = lookup(ROOT, "entry");
    let wire = Request::Browse(Box::new(request.clone()));
    let window_ms = CLIENT_WINDOW.as_millis() as u64;
    assert_eq!(
        cache.call(&request, |actual| {
            assert_eq!(actual, &wire);
            clock.0.store(window_ms, Relaxed);
            Ok(Response::Browsed {
                epoch: 1,
                delegated: true,
                reply: Box::new(file.clone()),
            })
        }),
        Ok(file.clone())
    );
    assert!(!cache.has_grant());
    browsed(
        &mut cache,
        &stat(ROOT),
        Response::Attr(attr(ROOT, Kind::Directory)),
        1,
        true,
    );
    local(&mut cache, &request, file.clone());

    clock.0.store(window_ms * 2, Relaxed);
    browsed(&mut cache, &request, file.clone(), 1, true);
    local(&mut cache, &request, file.clone());
    clock.0.store(u64::MAX, Relaxed);
    plain(&mut cache, &request, file.clone());
    clock.0.store(window_ms * 2, Relaxed);
    plain(&mut cache, &stat(2), file);
    forget(&mut cache, 2, 5, 3);
}

#[test]
fn spec_browse_002_epoch() {
    let (mut cache, _) = setup();
    let old = Response::Attr(attr(2, Kind::File));
    let updated = Response::Attr(Attr {
        size: 7,
        generation: 2,
        ..attr(2, Kind::File)
    });
    let new = Response::Attr(attr(3, Kind::File));
    let first = lookup(ROOT, "first");
    let second = lookup(ROOT, "second");
    let close = Request::Close { ino: 2, handle: 1 };
    browsed(&mut cache, &first, old.clone(), 1, true);
    browsed(&mut cache, &close, Response::Done, 1, true);
    local(&mut cache, &stat(2), old.clone());
    local(&mut cache, &first, old);

    let close = Request::Close { ino: 2, handle: 2 };
    browsed(&mut cache, &close, Response::Done, 2, false);
    assert!(!cache.has_grant());
    let close = Request::Close { ino: 2, handle: 3 };
    browsed(&mut cache, &close, Response::Done, 2, true);
    browsed(&mut cache, &stat(2), updated.clone(), 2, true);
    local(&mut cache, &stat(2), updated);
    browsed(&mut cache, &first, new.clone(), 2, true);
    browsed(&mut cache, &second, new.clone(), 2, true);
    local(&mut cache, &first, new.clone());
    local(&mut cache, &second, new);
    forget(&mut cache, 2, 2, 1);
}

#[test]
fn spec_browse_002_recall() {
    let (mut cache, _) = setup();
    let file = Response::Attr(Attr {
        size: 1,
        ..attr(2, Kind::File)
    });
    let request = lookup(ROOT, "entry");
    browsed(&mut cache, &request, file.clone(), 1, true);
    local(&mut cache, &request, file.clone());
    plain(&mut cache, &Request::YieldRead, Response::Done);
    assert!(!cache.has_grant());
    browsed(&mut cache, &stat(2), file.clone(), 1, true);
    local(&mut cache, &request, file.clone());

    let read = Request::Read {
        ino: 2,
        handle: 1,
        offset: 0,
        size: 1,
        known: None,
        delegate: false,
    };
    let data = data(1, 1, vec![9]);
    plain(&mut cache, &read, data.clone());
    let validate = Request::Read {
        ino: 2,
        handle: 1,
        offset: 0,
        size: 1,
        known: Some(1),
        delegate: true,
    };
    let granted = Response::Data {
        generation: 1,
        file_size: 1,
        bytes: None,
        delegated: true,
    };
    assert_eq!(
        exchange(&mut cache, &read, &validate, Ok(granted.clone())),
        Ok(data.clone())
    );
    local(&mut cache, &read, data.clone());

    browsed(&mut cache, &request, file.clone(), 1, true);
    assert_eq!(
        exchange(&mut cache, &read, &validate, Ok(granted)),
        Ok(data)
    );
    browsed(&mut cache, &stat(2), file, 1, true);
    forget(&mut cache, 2, 4, 2);
}
