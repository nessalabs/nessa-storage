use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use super::super::super::{Attr, HandleOperation, Kind};
use super::*;

#[derive(Default)]
struct BatchClock(AtomicU64);

impl LeaseClock for BatchClock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(Duration::from_millis(self.0.load(Ordering::Relaxed)))
    }

    fn wait(&self, _: Duration) -> Result<(), Fault> {
        unreachable!()
    }
}

fn opened(handle: u64, generation: u64) -> Result<Response, Fault> {
    Ok(Response::Opened {
        attr: Attr {
            ino: 2,
            kind: Kind::File,
            size: 8,
            executable: false,
            linked: true,
            generation,
        },
        handle,
    })
}

fn exchange(
    cache: &mut ReadCache,
    operations: Vec<HandleOperation>,
    replies: Vec<Result<Response, Fault>>,
) -> Result<Response, Fault> {
    let request = Request::HandleBatch(operations);
    cache.call(&request, |wire| {
        assert_eq!(
            *wire,
            Request::Browse(BrowseWindow::Short, Box::new(request.clone()))
        );
        Ok(Response::Browsed {
            window: BrowseWindow::Short,
            epoch: 1,
            delegated: true,
            reply: Box::new(Response::Handles(replies)),
        })
    })
}

#[test]
fn spec_reopen_004_warm() {
    use HandleOperation::{Close, Open};
    let mut cache = ReadCache::with_pages(
        Some(Arc::new(BatchClock::default())),
        Box::<super::pages::Pages>::default(),
    );
    let mut peer = Peer::new(8);
    peer.demand(&mut cache, &read(2, 0, 8, None, false));
    let replies = vec![opened(3, 1), opened(4, 1)];
    assert_eq!(
        exchange(&mut cache, vec![Open { ino: 2 }; 2], replies.clone()),
        Ok(Response::Handles(replies))
    );
    for handle in [3, 4] {
        assert_eq!(
            cache.call(&read(handle, 0, 8, None, false), |_| panic!(
                "unexpected exchange"
            )),
            Ok(data(1, 8, peer.bytes(0, 8)))
        );
        assert_eq!(
            cache.call(&read(handle, 8, 4, None, false), |_| panic!(
                "unexpected exchange"
            )),
            Ok(data(1, 8, Vec::new()))
        );
    }
    let replies = vec![Ok(Response::Done), opened(5, 1)];
    assert_eq!(
        exchange(
            &mut cache,
            vec![Close { ino: 2, handle: 3 }, Open { ino: 2 }],
            replies.clone()
        ),
        Ok(Response::Handles(replies))
    );
    assert_eq!(
        cache.call(&read(5, 8, 4, None, false), |_| panic!(
            "unexpected exchange"
        )),
        Ok(data(1, 8, Vec::new()))
    );
    assert_eq!(
        cache.call(&read(3, 8, 4, None, false), |_| Err(Fault::BadHandle)),
        Err(Fault::BadHandle)
    );
}

#[test]
fn spec_reopen_004_expiry() {
    let clock = Arc::new(BatchClock::default());
    let mut cache = ReadCache::new(Some(clock.clone()));
    let operations = vec![HandleOperation::Open { ino: 2 }; 2];
    let replies = vec![opened(3, 1), opened(4, 1)];
    assert_eq!(
        exchange(&mut cache, operations.clone(), replies.clone()),
        Ok(Response::Handles(replies))
    );
    clock
        .0
        .store(CLIENT_WINDOW.as_millis() as u64, Ordering::Relaxed);
    assert_eq!(
        cache.call(&read(3, 8, 4, None, false), |_| Err(Fault::BadHandle)),
        Err(Fault::BadHandle)
    );
    assert_eq!(
        exchange(&mut cache, operations, vec![opened(5, 1), opened(6, 2)]),
        Err(Fault::Disconnected)
    );
    assert!(!cache.has_grant());
}

#[test]
fn spec_reopen_004_conflicting() {
    for (generation, size) in [(0, 8), (1, 0)] {
        let mut cache = ReadCache::new(Some(Arc::new(BatchClock::default())));
        let mut inconsistent = opened(4, generation);
        let Ok(Response::Opened { attr, .. }) = &mut inconsistent else {
            unreachable!();
        };
        attr.size = size;
        assert_eq!(
            exchange(
                &mut cache,
                vec![HandleOperation::Open { ino: 2 }; 2],
                vec![opened(3, 1), inconsistent],
            ),
            Err(Fault::Disconnected)
        );
        assert!(!cache.has_grant());
        assert_eq!(
            cache.call(&read(4, 0, 4, None, false), |_| Err(Fault::BadHandle)),
            Err(Fault::BadHandle)
        );
    }
}

#[test]
fn spec_reopen_003_handles() {
    use HandleOperation::{Close, Open};
    let open = Open { ino: 2 };
    let close = Close { ino: 2, handle: 3 };
    let wrong_close = Close { ino: 5, handle: 3 };

    for (operations, replies) in [
        ([close, open], [Ok(Response::Done), opened(3, 1)]),
        ([close, close], [Ok(Response::Done), Ok(Response::Done)]),
        ([open, wrong_close], [opened(3, 1), Ok(Response::Done)]),
        ([open, close], [opened(2, 1), Ok(Response::Done)]),
    ] {
        assert!(
            !Request::HandleBatch(operations.to_vec())
                .accepts(&Response::Handles(replies.to_vec()))
        );
    }

    for (operations, replies) in [
        ([open, close], [opened(3, 1), Ok(Response::Done)]),
        ([close, open], [Err(Fault::BadHandle), opened(3, 1)]),
        ([close, open], [Ok(Response::Done), opened(4, 1)]),
        ([open, close], [opened(4, 1), Ok(Response::Done)]),
        ([close, close], [Ok(Response::Done), Err(Fault::BadHandle)]),
    ] {
        assert!(
            Request::HandleBatch(operations.to_vec()).accepts(&Response::Handles(replies.to_vec()))
        );
    }
}
