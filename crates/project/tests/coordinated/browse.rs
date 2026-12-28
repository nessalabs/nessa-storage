use std::sync::Arc;
use std::sync::mpsc::{TryRecvError, sync_channel};
use std::thread;

use nessa_storage_project::Journal;
use nessa_storage_project::coordinated::cache::ReadCache;
use nessa_storage_project::coordinated::{
    Access, Client, Fault, ROOT, Request, Response, SERVER_WINDOW,
};

use super::fixture::{
    File, Fixture, Gate, READ_WRITE, TestClock, WAIT, Wait, attr, lookup, rename, unlink,
};

const TRUNCATE: Access = Access {
    truncate: true,
    ..READ_WRITE
};

fn browse(client: &dyn Client, request: Request) -> (u64, bool, Response) {
    let request = Request::Browse(Box::new(request));
    let response = client.call(&request).unwrap();
    assert!(request.accepts(&response));
    let Response::Browsed {
        epoch,
        delegated,
        reply,
    } = response
    else {
        panic!("expected a browse response, got {response:?}");
    };
    (epoch, delegated, *reply)
}

fn browse_root(client: &dyn Client) -> (u64, bool) {
    let (epoch, delegated, reply) = browse(client, lookup(ROOT, "."));
    assert!(matches!(reply, Response::Attr(attr) if attr.ino == ROOT));
    (epoch, delegated)
}

fn create(name: &str, exclusive: bool, access: Access) -> Request {
    Request::Create {
        parent: ROOT,
        name: name.into(),
        executable: false,
        exclusive,
        access,
    }
}

#[test]
fn spec_browse_001_mutations() {
    let mutations: [fn(File) -> Request; 10] = [
        |_| create("created", true, READ_WRITE),
        |_| Request::Mkdir {
            parent: ROOT,
            name: "folder".into(),
        },
        |_| unlink(ROOT, "file"),
        |_| Request::Remove {
            parent: ROOT,
            name: "existing".into(),
            directory: true,
        },
        |_| rename(ROOT, "file", ROOT, "renamed"),
        |file| file.write_request(0, b"new", false, false),
        |file| Request::SetAttr {
            ino: file.ino,
            handle: Some(file.handle),
            size: None,
            executable: Some(true),
        },
        |file| Request::SetAttr {
            ino: file.ino,
            handle: Some(file.handle),
            size: Some(1),
            executable: None,
        },
        |file| Request::Open {
            ino: file.ino,
            access: TRUNCATE,
        },
        |_| create("file", false, TRUNCATE),
    ];
    for mutation in mutations {
        let fixture = Fixture::default();
        let clock = Arc::new(TestClock::default());
        let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
        clock.take_waits();
        let reader = coordinator.connect().unwrap();
        let writer = coordinator.connect().unwrap();
        let file = File::create(&writer, ROOT, "file");
        file.write(&writer, 0, b"old");
        let folder = Request::Mkdir {
            parent: ROOT,
            name: "existing".into(),
        };
        attr(&writer, &folder);

        let request = &mutation(file);
        let (epoch, delegated) = browse_root(&reader);
        assert!(delegated);
        let before = fixture.journal.load().unwrap();
        let (gate, waiting, release) = Gate::new();
        *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
        let (completed, result) = sync_channel(1);
        thread::scope(|scope| {
            scope.spawn(|| completed.send(writer.call(request)).unwrap());
            waiting.recv_timeout(WAIT).unwrap();
            assert!(reader.recall_pending(), "{request:?}");
            assert_eq!(result.try_recv(), Err(TryRecvError::Empty), "{request:?}");
            assert_eq!(fixture.journal.load().unwrap(), before, "{request:?}");
            release.send(()).unwrap();
            let reply = result.recv_timeout(WAIT).unwrap().unwrap();
            assert!(request.accepts(&reply), "{request:?}: {reply:?}");
        });
        assert_eq!(clock.take_return_waits(), [SERVER_WINDOW], "{request:?}");
        assert_ne!(fixture.journal.load().unwrap(), before, "{request:?}");
        let (current_epoch, delegated) = browse_root(&reader);
        assert!(delegated);
        assert!(current_epoch > epoch, "{request:?}");
    }
}

#[test]
fn spec_browse_001_orphan() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    File::create(&writer, ROOT, "file");
    assert!(browse_root(&reader).1);
    drop(reader);

    let before = fixture.journal.load().unwrap();
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&rename(ROOT, "file", ROOT, "renamed")))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
        assert!(clock.take_return_waits().is_empty());
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        assert_eq!(fixture.journal.load().unwrap(), before);
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Done));
    });
    assert_eq!(writer.call(&lookup(ROOT, "file")), Err(Fault::Missing));

    let reader = coordinator.connect().unwrap();
    assert!(browse_root(&reader).1);
    drop((reader, writer, coordinator));
    let clock = Arc::new(TestClock::default());
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
    let (started, result) = sync_channel(1);
    let restarted = thread::scope(|scope| {
        scope.spawn(|| {
            started
                .send(fixture.start_with_clock(clock.clone()))
                .unwrap()
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(matches!(result.try_recv(), Err(TryRecvError::Empty)));
        assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
        release.send(()).unwrap();
        result.recv_timeout(WAIT).unwrap().unwrap()
    });
    let fresh = restarted.connect().unwrap();
    attr(&fresh, &lookup(ROOT, "renamed"));
    assert_eq!(
        fresh.call(&rename(ROOT, "renamed", ROOT, "file")),
        Ok(Response::Done)
    );
    assert!(clock.take_waits().is_empty());
}

#[test]
fn spec_browse_001_surrender() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    File::create(&writer, ROOT, "file");
    assert!(browse_root(&reader).1);

    assert!(matches!(
        reader.call(&Request::Stat),
        Ok(Response::Stat { .. })
    ));
    drop(reader);
    assert_eq!(
        writer.call(&rename(ROOT, "file", ROOT, "moved")),
        Ok(Response::Done)
    );
    assert!(clock.take_waits().is_empty());
}

#[test]
fn spec_browse_001_draining() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let holder = coordinator.connect().unwrap();
    let newcomer = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    File::create(&writer, ROOT, "file");
    let (epoch, delegated) = browse_root(&holder);
    assert!(delegated);

    let poll = SERVER_WINDOW / 8;
    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, poll));
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&rename(ROOT, "file", ROOT, "moved")))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(holder.recall_pending());
        assert_eq!(browse_root(&newcomer), (epoch, false));
        assert_eq!(browse_root(&holder), (epoch, false));
        assert!(!holder.recall_pending());
        assert_eq!(result.try_recv(), Err(TryRecvError::Empty));
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Done));
    });
    assert_eq!(clock.take_waits(), [SERVER_WINDOW]);
    let (current_epoch, delegated) = browse_root(&newcomer);
    assert!(delegated);
    assert!(current_epoch > epoch);
}

#[test]
fn local_browse_lookups_yield_to_a_rename_and_preserve_forget_counts() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "before");

    let mut cache = ReadCache::new(Some(clock.clone()));
    let exchange = |request: &Request| {
        let response = reader.call(request)?;
        assert!(request.accepts(&response));
        Ok(response)
    };
    let old_name = lookup(ROOT, "before");
    let first = cache.call(&old_name, exchange).unwrap();
    assert!(matches!(first, Response::Attr(attr) if attr.ino == file.ino));
    file.close(&writer);
    assert_eq!(
        writer.call(&Request::Forget {
            ino: file.ino,
            count: 1,
        }),
        Ok(Response::Done)
    );
    assert!(cache.has_grant());
    assert_eq!(
        cache.call(&old_name, |request| panic!("lookup sent {request:?}")),
        Ok(first)
    );

    let (gate, waiting, release) = Gate::new();
    *clock.next_wait.lock().unwrap() = Some(Wait::BlockFor(gate, SERVER_WINDOW / 8));
    let (completed, result) = sync_channel(1);
    thread::scope(|scope| {
        scope.spawn(|| {
            completed
                .send(writer.call(&rename(ROOT, "before", ROOT, "after")))
                .unwrap();
        });
        waiting.recv_timeout(WAIT).unwrap();
        assert!(reader.recall_pending());
        assert_eq!(
            cache.call(&Request::YieldRead, exchange),
            Ok(Response::Done)
        );
        assert!(!cache.has_grant());
        release.send(()).unwrap();
        assert_eq!(result.recv_timeout(WAIT).unwrap(), Ok(Response::Done));
    });

    let by_inode = Request::Attr {
        ino: file.ino,
        handle: None,
    };
    assert!(matches!(
        cache.call(&by_inode, exchange),
        Ok(Response::Attr(attr)) if attr.ino == file.ino
    ));
    assert!(cache.has_grant());
    assert_eq!(cache.call(&old_name, exchange), Err(Fault::Missing));
    assert_eq!(
        cache.call(
            &Request::Forget {
                ino: file.ino,
                count: 1,
            },
            |request| panic!("first forget sent {request:?}")
        ),
        Ok(Response::Done)
    );
    assert!(matches!(
        cache.call(&by_inode, exchange),
        Ok(Response::Attr(attr)) if attr.ino == file.ino
    ));
    assert_eq!(
        cache.call(
            &Request::Forget {
                ino: file.ino,
                count: 1,
            },
            exchange
        ),
        Ok(Response::Done)
    );
    assert_eq!(cache.call(&by_inode, exchange), Err(Fault::Stale));
}

#[test]
fn renewing_browse_after_a_move_revalidates_the_parent_of_the_moved_directory() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let reader = coordinator.connect().unwrap();
    let writer = coordinator.connect().unwrap();
    let mkdir = |parent, name: &str| {
        attr(
            &writer,
            &Request::Mkdir {
                parent,
                name: name.into(),
            },
        )
        .ino
    };
    let left = mkdir(ROOT, "left");
    let right = mkdir(ROOT, "right");
    let child = mkdir(left, "child");

    let mut cache = ReadCache::new(Some(clock.clone()));
    let exchange = |request: &Request| {
        let response = reader.call(request)?;
        assert!(request.accepts(&response));
        Ok(response)
    };
    for (request, expected) in [
        (lookup(ROOT, "left"), left),
        (lookup(ROOT, "right"), right),
        (lookup(left, "child"), child),
        (lookup(child, ".."), left),
    ] {
        assert!(
            matches!(cache.call(&request, exchange), Ok(Response::Attr(attr)) if attr.ino == expected)
        );
    }
    let parent = lookup(child, "..");
    assert!(matches!(
        cache.call(&parent, |request| panic!("parent lookup sent {request:?}")),
        Ok(Response::Attr(attr)) if attr.ino == left
    ));

    assert!(matches!(
        cache.call(&Request::Stat, exchange),
        Ok(Response::Stat { .. })
    ));
    assert_eq!(
        writer.call(&rename(left, "child", right, "child")),
        Ok(Response::Done)
    );
    assert!(clock.take_waits().is_empty());

    assert!(matches!(
        cache.call(&lookup(right, "child"), exchange),
        Ok(Response::Attr(attr)) if attr.ino == child
    ));
    assert!(cache.has_grant());
    assert!(matches!(
        cache.call(&parent, exchange),
        Ok(Response::Attr(attr)) if attr.ino == right
    ));
}

#[test]
fn spec_browse_001_identity() {
    for (pin_parent, wrapped) in [(false, false), (false, true), (true, false), (true, true)] {
        let fixture = Fixture::default();
        let clock = Arc::new(TestClock::default());
        let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
        clock.take_waits();
        let reader = coordinator.connect().unwrap();
        let peer = coordinator.connect().unwrap();
        let parent = attr(
            &peer,
            &Request::Mkdir {
                parent: ROOT,
                name: "parent".into(),
            },
        )
        .ino;
        let child = attr(
            &peer,
            &Request::Mkdir {
                parent,
                name: "child".into(),
            },
        )
        .ino;

        let parent_name = lookup(ROOT, "parent");
        let mut cache = ReadCache::new(Some(clock.clone()));
        let first = cache
            .call(&parent_name, |request| reader.call(request))
            .unwrap();
        assert!(matches!(first, Response::Attr(attr) if attr.ino == parent));
        assert!(cache.has_grant());
        assert_eq!(
            peer.call(&Request::Forget {
                ino: parent,
                count: 1,
            }),
            Ok(Response::Done)
        );
        drop(reader);

        assert_eq!(
            attr(
                &peer,
                &Request::Attr {
                    ino: ROOT,
                    handle: None,
                },
            )
            .ino,
            ROOT
        );
        assert!(clock.take_waits().is_empty());
        let mut request = if pin_parent {
            Request::OpenDir { ino: child }
        } else {
            parent_name.clone()
        };
        if wrapped {
            request = Request::Browse(Box::new(request));
        }

        let (gate, waiting, release) = Gate::new();
        *clock.next_wait.lock().unwrap() = Some(Wait::Block(gate));
        let (completed, result) = sync_channel(1);
        let reply = thread::scope(|scope| {
            scope.spawn(|| completed.send(peer.call(&request)).unwrap());
            waiting.recv_timeout(WAIT).unwrap();
            assert_eq!(clock.take_waits(), [SERVER_WINDOW], "{request:?}");
            assert!(clock.take_return_waits().is_empty(), "{request:?}");
            assert_eq!(result.try_recv(), Err(TryRecvError::Empty), "{request:?}");
            assert_eq!(
                cache.call(&parent_name, |request| panic!("lookup sent {request:?}")),
                Ok(first)
            );
            release.send(()).unwrap();
            result.recv_timeout(WAIT).unwrap().unwrap()
        });
        assert!(request.accepts(&reply));
        let reply = match reply {
            Response::Browsed { reply, .. } => *reply,
            reply => reply,
        };
        let rebound = match reply {
            Response::Attr(attr) if !pin_parent => attr.ino,
            Response::Directory { handle, .. } if pin_parent => {
                let Response::Rows(rows) = peer
                    .call(&Request::ReadDir {
                        ino: child,
                        handle,
                        offset: 1,
                    })
                    .unwrap()
                else {
                    panic!("expected a parent row");
                };
                assert_eq!(rows[0].name, "..");
                rows[0].ino
            }
            reply => panic!("unexpected reply for {request:?}: {reply:?}"),
        };
        assert_ne!(rebound, parent, "{request:?}");
        assert_eq!(
            cache.call(&parent_name, |_| Err(Fault::Disconnected)),
            Err(Fault::Disconnected)
        );
        assert!(!cache.has_grant());
    }
}

#[test]
fn spec_browse_001_clock() {
    let fixture = Fixture::default();
    let clock = Arc::new(TestClock::default());
    let coordinator = fixture.start_with_clock(clock.clone()).unwrap();
    clock.take_waits();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let parent = attr(
        &writer,
        &Request::Mkdir {
            parent: ROOT,
            name: "parent".into(),
        },
    )
    .ino;
    let child = attr(
        &writer,
        &Request::Mkdir {
            parent,
            name: "child".into(),
        },
    )
    .ino;

    *clock.next_now.lock().unwrap() = Some(Fault::Io);
    let (_, delegated, reply) = browse(&reader, lookup(ROOT, "parent"));
    assert!(!delegated);
    assert!(matches!(reply, Response::Attr(attr) if attr.ino == parent));
    let forget = Request::Forget {
        ino: parent,
        count: 1,
    };
    let parent_attr = Request::Attr {
        ino: parent,
        handle: None,
    };
    assert_eq!(writer.call(&forget), Ok(Response::Done));
    assert_eq!(attr(&reader, &parent_attr).ino, parent);
    assert_eq!(reader.call(&forget), Ok(Response::Done));
    assert_eq!(reader.call(&parent_attr), Err(Fault::Stale));

    *clock.next_now.lock().unwrap() = Some(Fault::Io);
    let (_, delegated, reply) = browse(&reader, Request::OpenDir { ino: child });
    assert!(!delegated);
    let Response::Directory { attr, handle, .. } = reply else {
        panic!("expected an acquired directory handle, got {reply:?}");
    };
    assert_eq!(attr.ino, child);
    let read = Request::ReadDir {
        ino: child,
        handle,
        offset: 1,
    };
    let Response::Rows(rows) = reader.call(&read).unwrap() else {
        panic!("expected a parent row");
    };
    assert_eq!(rows[0].name, "..");
    let pinned = Request::Attr {
        ino: rows[0].ino,
        handle: None,
    };
    assert!(matches!(reader.call(&pinned), Ok(Response::Attr(_))));
    assert_eq!(
        reader.call(&Request::Close { ino: child, handle }),
        Ok(Response::Done)
    );
    assert_eq!(reader.call(&read), Err(Fault::BadHandle));
    assert_eq!(reader.call(&pinned), Err(Fault::Stale));
    assert!(clock.take_waits().is_empty());
}
