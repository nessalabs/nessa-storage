use nessa_storage_project::coordinated::{
    Client, Fault, HandleOperation, Lock, ROOT, Request, Response,
};

use super::fixture::{File, Fixture, rename};

fn close(file: File) -> HandleOperation {
    HandleOperation::Close {
        ino: file.ino,
        handle: file.handle,
    }
}

fn batch(client: &dyn Client, operations: &[HandleOperation]) -> Vec<Result<Response, Fault>> {
    let request = Request::HandleBatch(operations.to_vec());
    let reply = client.call(&request).unwrap();
    assert!(request.accepts(&reply));
    let Response::Handles(replies) = reply else {
        panic!("expected ordered handle replies");
    };
    replies
}

fn opened(reply: &Result<Response, Fault>) -> File {
    match reply {
        Ok(Response::Opened { attr, handle }) => File {
            ino: attr.ino,
            handle: *handle,
        },
        other => panic!("expected opened handle, got {other:?}"),
    }
}

#[test]
fn spec_reopen_002_order() {
    let coordinator = Fixture::default().start();
    let creator = coordinator.connect().unwrap();
    let holder = coordinator.connect().unwrap();
    let file = File::create(&creator, ROOT, "file");
    let open = HandleOperation::Open { ino: file.ino };
    for _ in 0..1023 {
        holder.call(&open.request()).unwrap();
    }
    assert_eq!(
        batch(&creator, &[open, close(file)]),
        [Err(Fault::Full), Ok(Response::Done)]
    );
    let replies = batch(&creator, &[open, open]);
    let next = opened(&replies[0]);
    assert_eq!(replies[1], Err(Fault::Full));
    let replies = batch(&creator, &[close(next), open]);
    assert_eq!(replies[0], Ok(Response::Done));
    assert_ne!(opened(&replies[1]).handle, next.handle);
}

#[test]
fn spec_reopen_002_faults() {
    let coordinator = Fixture::default().start();
    let creator = coordinator.connect().unwrap();
    let peer = coordinator.connect().unwrap();
    let file = File::create(&creator, ROOT, "file");
    let replies = batch(
        &peer,
        &[
            close(file),
            HandleOperation::Open { ino: ROOT },
            HandleOperation::Open { ino: file.ino },
        ],
    );
    assert_eq!(
        replies[..2],
        [Err(Fault::BadHandle), Err(Fault::IsDirectory)]
    );
    let opened = opened(&replies[2]);
    assert_eq!(
        peer.call(&opened.write_request(0, b"unexpected", false, false)),
        Err(Fault::BadHandle)
    );
}

#[test]
fn spec_reopen_002_release() {
    let coordinator = Fixture::default().start();
    let writer = coordinator.connect().unwrap();
    let reader = coordinator.connect().unwrap();
    let file = File::create(&writer, ROOT, "target");
    file.write(&writer, 0, b"old");
    let replacement = File::create(&writer, ROOT, "replacement");
    let open = HandleOperation::Open { ino: file.ino };
    let replies = batch(&reader, &[open, open]);
    let first = opened(&replies[0]);
    let second = opened(&replies[1]);
    let lock = |file: File| Request::Lock {
        ino: file.ino,
        handle: file.handle,
        lock: Lock::Exclusive,
    };

    assert_eq!(reader.call(&lock(first)), Ok(Response::Done));
    assert_eq!(reader.call(&lock(second)), Err(Fault::Busy));
    file.close(&writer);
    assert_eq!(
        writer.call(&rename(ROOT, "replacement", ROOT, "target")),
        Ok(Response::Done)
    );
    assert_eq!(
        batch(&reader, &[close(first), open]),
        [Ok(Response::Done), Err(Fault::Stale)]
    );
    assert_eq!(reader.call(&lock(second)), Ok(Response::Done));
    assert_eq!(second.read(&reader, 3), b"old");
    assert!(replacement.attr(&writer).linked);
}

#[test]
fn spec_reopen_002_default() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Counted<'a> {
        session: &'a dyn Client,
        calls: AtomicUsize,
    }

    impl Client for Counted<'_> {
        fn call(&self, request: &Request) -> Result<Response, Fault> {
            assert!(matches!(request, Request::HandleBatch(operations) if operations.len() == 2));
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.session.call(request)
        }
    }

    let coordinator = Fixture::default().start();
    let session = coordinator.connect().unwrap();
    let file = File::create(&session, ROOT, "file");
    let client = Counted {
        session: &session,
        calls: AtomicUsize::new(0),
    };
    let replies = client
        .call_handles(&[close(file), HandleOperation::Open { ino: file.ino }])
        .unwrap();
    assert_eq!(replies[0], Ok(Response::Done));
    assert_ne!(opened(&replies[1]).handle, file.handle);
    assert_eq!(client.calls.load(Ordering::Relaxed), 1);
}
