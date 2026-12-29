use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use super::super::super::{Access, BrowseWindow, CLIENT_WINDOW, Fault, Kind, LeaseClock};
use super::super::{ReadCache, data};
use super::{
    ATTR_GENERATION_CAPACITY, Attr, COMPONENT_GENERATION_CAPACITY, CREDIT_CAPACITY, ROOT, Request,
    Response,
};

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
    browsed_with(cache, request, reply, epoch, delegated, BrowseWindow::Short);
}

fn browsed_with(
    cache: &mut ReadCache,
    request: &Request,
    reply: Response,
    epoch: u64,
    delegated: bool,
    window: BrowseWindow,
) {
    let wire = Request::Browse(window, Box::new(request.clone()));
    let response = Response::Browsed {
        window,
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
    for ino in 4..4 + (2 * COMPONENT_GENERATION_CAPACITY) as u64 {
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
    let wire = Request::Browse(BrowseWindow::Short, Box::new(missing.clone()));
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
    for ino in 3..3 + (2 * COMPONENT_GENERATION_CAPACITY) as u64 {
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
    let wire = Request::Browse(BrowseWindow::Short, Box::new(request.clone()));
    let window_ms = CLIENT_WINDOW.as_millis() as u64;
    assert_eq!(
        cache.call(&request, |actual| {
            assert_eq!(actual, &wire);
            clock.0.store(window_ms, Relaxed);
            Ok(Response::Browsed {
                window: BrowseWindow::Short,
                epoch: 1,
                delegated: true,
                reply: Box::new(file.clone()),
            })
        }),
        Ok(file.clone())
    );
    assert!(!cache.has_grant());
    browsed_with(
        &mut cache,
        &stat(ROOT),
        Response::Attr(attr(ROOT, Kind::Directory)),
        1,
        true,
        BrowseWindow::Long,
    );
    local(&mut cache, &request, file.clone());

    let expiry = window_ms + BrowseWindow::Long.client_window().as_millis() as u64;
    clock.0.store(expiry, Relaxed);
    browsed(&mut cache, &request, file.clone(), 1, true);
    local(&mut cache, &request, file.clone());
    clock.0.store(u64::MAX, Relaxed);
    plain(&mut cache, &request, file.clone());
    clock.0.store(expiry, Relaxed);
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

#[test]
fn spec_component_001_parents() {
    let (mut cache, _) = setup();
    let left = lookup(ROOT, "left");
    let right = lookup(ROOT, "right");
    let left_dir = Response::Attr(attr(2, Kind::Directory));
    let right_dir = Response::Attr(attr(3, Kind::Directory));
    let left_child = lookup(2, "entry");
    let right_child = lookup(3, "entry");
    let original = Response::Attr(attr(4, Kind::File));
    let other = Response::Attr(attr(5, Kind::File));

    browsed(&mut cache, &left, left_dir.clone(), 1, true);
    browsed(&mut cache, &right, right_dir, 1, true);
    browsed(&mut cache, &left_child, original.clone(), 1, true);
    browsed(&mut cache, &right_child, other.clone(), 1, true);
    local(&mut cache, &left_child, original.clone());
    local(&mut cache, &right_child, other.clone());

    forget(&mut cache, 2, 1, 1);
    browsed(&mut cache, &left, left_dir, 1, true);
    browsed(&mut cache, &left_child, original.clone(), 1, true);
    local(&mut cache, &left_child, original);
    local(&mut cache, &right_child, other);
    forget(&mut cache, 4, 4, 2);
    forget(&mut cache, 5, 3, 1);
}

#[test]
fn spec_component_001_eviction() {
    let (mut cache, _) = setup();
    let name = lookup(ROOT, "entry");
    let file = Response::Attr(attr(2, Kind::File));
    let warm = COMPONENT_GENERATION_CAPACITY / 2;
    let churn = 2 * COMPONENT_GENERATION_CAPACITY;

    browsed(&mut cache, &name, file.clone(), 1, true);
    local(&mut cache, &name, file.clone());
    for index in 0..warm {
        let request = lookup(ROOT, &format!("file-{index}"));
        let reply = Response::Attr(attr(3 + index as u64, Kind::File));
        browsed(&mut cache, &request, reply, 1, true);
    }
    for index in 0..warm {
        let request = lookup(ROOT, &format!("file-{index}"));
        let reply = Response::Attr(attr(3 + index as u64, Kind::File));
        local(&mut cache, &request, reply);
    }
    for index in warm..churn {
        let request = lookup(ROOT, &format!("file-{index}"));
        let reply = Response::Attr(attr(3 + index as u64, Kind::File));
        browsed(&mut cache, &request, reply, 1, true);
    }

    forget(&mut cache, 2, 1, 0);
    browsed(&mut cache, &name, file.clone(), 1, true);
    forget(&mut cache, 2, 1, 1);
    browsed(
        &mut cache,
        &stat(ROOT),
        Response::Attr(attr(ROOT, Kind::Directory)),
        1,
        true,
    );
    browsed(&mut cache, &name, file.clone(), 1, true);
    local(&mut cache, &name, file);
    forget(&mut cache, 2, 3, 2);
    forget(&mut cache, 3, 2, 1);
}

#[test]
fn spec_component_001_expiry() {
    let (mut cache, clock) = setup();
    let name = lookup(ROOT, "entry");
    let original = Response::Attr(attr(2, Kind::File));
    let replacement = Response::Attr(attr(3, Kind::File));
    browsed(&mut cache, &name, original.clone(), 1, true);
    local(&mut cache, &name, original);
    clock.0.store(CLIENT_WINDOW.as_millis() as u64, Relaxed);

    browsed(
        &mut cache,
        &stat(ROOT),
        Response::Attr(attr(ROOT, Kind::Directory)),
        2,
        true,
    );
    browsed(&mut cache, &name, replacement.clone(), 2, true);
    local(&mut cache, &name, replacement);
    forget(&mut cache, 2, 2, 1);
    forget(&mut cache, 3, 2, 1);
}

#[test]
fn spec_component_001_attribute_reuse() {
    let (mut cache, _) = setup();
    let first = lookup(ROOT, "first");
    let second = lookup(ROOT, "second");
    let first_attr = Response::Attr(attr(2, Kind::File));
    let second_attr = Response::Attr(Attr {
        size: 19,
        executable: true,
        generation: 1,
        ..attr(3, Kind::File)
    });
    browsed(&mut cache, &first, first_attr.clone(), 1, true);
    browsed(&mut cache, &second, second_attr.clone(), 1, true);
    for ino in 4..4 + (2 * ATTR_GENERATION_CAPACITY) as u64 {
        browsed(
            &mut cache,
            &lookup(ROOT, &format!("file-{ino}")),
            Response::Attr(attr(ino, Kind::File)),
            1,
            true,
        );
    }

    local(&mut cache, &first, first_attr.clone());
    local(&mut cache, &stat(2), first_attr.clone());
    local(&mut cache, &second, second_attr.clone());
    local(&mut cache, &stat(3), second_attr);

    forget(&mut cache, 2, 1, 0);
    local(&mut cache, &stat(2), first_attr);
    forget(&mut cache, 2, 1, 1);
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    browsed(&mut cache, &stat(ROOT), root.clone(), 1, true);
    let retired = stat(2);
    let wire = Request::Browse(BrowseWindow::Short, Box::new(retired.clone()));
    assert_eq!(
        exchange(&mut cache, &retired, &wire, Err(Fault::Stale)),
        Err(Fault::Stale)
    );

    browsed(&mut cache, &stat(ROOT), root, 2, true);
    let updated = Response::Attr(Attr {
        size: 31,
        generation: 2,
        ..attr(3, Kind::File)
    });
    browsed(&mut cache, &stat(3), updated.clone(), 2, true);
    local(&mut cache, &stat(3), updated);
    forget(&mut cache, 3, 2, 1);
}

fn missing_child(epoch: u64, window: BrowseWindow) -> Response {
    Response::Browsed {
        window,
        epoch,
        delegated: true,
        reply: Box::new(Response::MissingChild),
    }
}

fn probe_missing(cache: &mut ReadCache, request: &Request, epoch: u64) {
    let window = BrowseWindow::Short;
    let wire = Request::Browse(window, Box::new(request.clone()));
    assert_eq!(
        exchange(cache, request, &wire, Ok(missing_child(epoch, window))),
        Err(Fault::Missing)
    );
}

fn local_missing(cache: &mut ReadCache, request: &Request) {
    assert_eq!(
        cache.call(request, |_| panic!("expected local answer for {request:?}")),
        Err(Fault::Missing)
    );
}

#[test]
fn spec_browse_004_hits() {
    let (mut cache, _) = setup();
    let name = lookup(ROOT, "missing");
    let entry = lookup(ROOT, "entry");
    let file = Response::Attr(attr(2, Kind::File));
    browsed(&mut cache, &entry, file.clone(), 1, true);

    probe_missing(&mut cache, &name, 1);
    for _ in 0..8 {
        local_missing(&mut cache, &name);
    }
    assert!(cache.has_grant());
    assert!(cache.browse.credits.is_empty());
    local(&mut cache, &entry, file);
    forget(&mut cache, 2, 2, 1);

    for index in 0..2 * COMPONENT_GENERATION_CAPACITY {
        probe_missing(&mut cache, &lookup(ROOT, &format!("missing-{index}")), 1);
    }
    probe_missing(&mut cache, &name, 1);
    local_missing(&mut cache, &name);
}

#[test]
fn spec_browse_004_ownership() {
    let (mut cache, _) = setup();
    let (mut other, _) = setup();
    let dir_name = lookup(ROOT, "dir");
    let dir = Response::Attr(attr(2, Kind::Directory));
    let child = lookup(2, "missing");
    probe_missing(&mut cache, &child, 1);
    probe_missing(&mut cache, &child, 1);
    browsed(&mut cache, &dir_name, dir.clone(), 1, true);
    probe_missing(&mut cache, &child, 1);
    local_missing(&mut cache, &child);
    probe_missing(&mut cache, &lookup(ROOT, "missing"), 1);

    browsed(&mut other, &dir_name, dir.clone(), 1, true);
    probe_missing(&mut other, &child, 1);
    local_missing(&mut other, &child);
    forget(&mut cache, 2, 1, 1);
    browsed(&mut cache, &dir_name, dir, 1, true);
    probe_missing(&mut cache, &child, 1);
    local_missing(&mut cache, &child);
}

#[test]
fn spec_browse_004_expiry() {
    let (mut cache, clock) = setup();
    let name = lookup(ROOT, "missing");
    let window = BrowseWindow::Short;
    let wire = Request::Browse(window, Box::new(name.clone()));
    let deadline = CLIENT_WINDOW.as_millis() as u64;

    assert_eq!(
        cache.call(&name, |actual| {
            assert_eq!(actual, &wire);
            clock.0.store(deadline, Relaxed);
            Ok(missing_child(1, window))
        }),
        Err(Fault::Missing)
    );
    assert!(!cache.has_grant());
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    browsed_with(&mut cache, &stat(ROOT), root, 1, true, BrowseWindow::Long);
    probe_missing(&mut cache, &name, 1);
    local_missing(&mut cache, &name);

    clock.0.store(deadline * 2, Relaxed);
    probe_missing(&mut cache, &name, 1);
    plain(&mut cache, &Request::YieldRead, Response::Done);
    probe_missing(&mut cache, &name, 1);
    clock.0.store(u64::MAX, Relaxed);
    assert_eq!(
        exchange(&mut cache, &name, &name, Err(Fault::Missing)),
        Err(Fault::Missing)
    );
}

#[test]
fn spec_browse_004_epoch() {
    let (mut cache, _) = setup();
    let name = lookup(ROOT, "missing");
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    probe_missing(&mut cache, &name, 1);
    plain(&mut cache, &Request::YieldRead, Response::Done);
    browsed(&mut cache, &stat(ROOT), root.clone(), 1, true);
    local_missing(&mut cache, &name);

    plain(&mut cache, &Request::YieldRead, Response::Done);
    browsed(&mut cache, &stat(ROOT), root, 2, true);
    let file = Response::Attr(attr(2, Kind::File));
    browsed(&mut cache, &name, file.clone(), 2, true);
    local(&mut cache, &name, file);

    let second = lookup(ROOT, "another");
    let wire = Request::Browse(BrowseWindow::Short, Box::new(second.clone()));
    assert_eq!(
        exchange(
            &mut cache,
            &second,
            &wire,
            Ok(missing_child(1, BrowseWindow::Short)),
        ),
        Err(Fault::Disconnected)
    );
    assert!(!cache.has_grant());
}

#[test]
fn spec_browse_004_faults() {
    let (mut cache, _) = setup();
    let name = lookup(ROOT, "missing");
    let stat = stat(ROOT);
    let wire = Request::Browse(BrowseWindow::Short, Box::new(name.clone()));
    let root = Response::Attr(attr(ROOT, Kind::Directory));
    for fault in [
        Fault::Missing,
        Fault::Stale,
        Fault::NotDirectory,
        Fault::Io,
        Fault::Disconnected,
    ] {
        assert_eq!(exchange(&mut cache, &name, &wire, Err(fault)), Err(fault));
        browsed(&mut cache, &stat, root.clone(), 1, true);
    }
    probe_missing(&mut cache, &name, 1);

    assert_eq!(
        exchange(
            &mut cache,
            &Request::YieldRead,
            &Request::YieldRead,
            Err(Fault::Disconnected)
        ),
        Err(Fault::Disconnected)
    );
    browsed(&mut cache, &stat, root, 1, true);
    probe_missing(&mut cache, &name, 1);

    let mut uncached = ReadCache::new(None);
    assert_eq!(
        uncached.call(&name, |_| Ok(Response::MissingChild)),
        Err(Fault::Disconnected)
    );
    assert_eq!(
        cache.call(&lookup(ROOT, "different"), |_| {
            Ok(Response::Browsed {
                window: BrowseWindow::Short,
                epoch: 1,
                delegated: false,
                reply: Box::new(Response::MissingChild),
            })
        }),
        Err(Fault::Disconnected)
    );
    assert_eq!(
        cache.call(&stat, |_| Ok(missing_child(1, BrowseWindow::Short))),
        Err(Fault::Disconnected)
    );
}

#[test]
fn spec_browse_004_open_reuse() {
    let (mut cache, _) = setup();
    let file = attr(2, Kind::File);
    let handle = 1;
    let open = Request::Open {
        ino: file.ino,
        access: Access {
            read: true,
            write: false,
            truncate: false,
        },
    };
    let stat = Request::Attr {
        ino: file.ino,
        handle: Some(handle),
    };
    browsed(
        &mut cache,
        &open,
        Response::Opened { attr: file, handle },
        1,
        true,
    );
    let missing = lookup(ROOT, "missing");
    probe_missing(&mut cache, &missing, 1);
    local_missing(&mut cache, &missing);
    local(&mut cache, &stat, Response::Attr(file));
}
