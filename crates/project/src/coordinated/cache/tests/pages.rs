mod sweep;

use std::collections::HashMap;

use super::*;

#[derive(Default)]
pub(super) struct Pages(HashMap<(u64, u64, u32), Page>);

impl PageCache for Pages {
    fn get(&mut self, ino: u64, offset: u64, size: u32) -> Option<Page> {
        self.0.get(&(ino, offset, size)).map(|page| Page {
            generation: page.generation,
            file_size: page.file_size,
            bytes: page.bytes.clone(),
        })
    }

    fn insert(&mut self, ino: u64, offset: u64, size: u32, page: &Page) {
        self.0.insert(
            (ino, offset, size),
            Page {
                generation: page.generation,
                file_size: page.file_size,
                bytes: page.bytes.clone(),
            },
        );
    }

    fn clear(&mut self) {
        self.0.clear();
    }
}

fn close(cache: &mut ReadCache, handle: u64) {
    assert_eq!(
        cache.call(&Request::Close { ino: 2, handle }, |_| Ok(Response::Done)),
        Ok(Response::Done)
    );
}

#[test]
fn spec_pages_001_reopen() {
    for offset in [0, 12, 16] {
        let mut cache = ReadCache::with_pages(None, Box::<Pages>::default());
        let mut peer = Peer::new(15);
        peer.demand(&mut cache, &read(3, offset, 8, None, false));
        close(&mut cache, 3);
        peer.demand(&mut cache, &read(4, offset, 8, None, false));
        assert_eq!(
            peer.calls,
            [
                read(3, offset, 8, None, false),
                read(4, offset, 8, Some(1), false),
            ],
        );
    }
}

#[test]
fn spec_pages_001_mutation() {
    let mut cache = ReadCache::with_pages(None, Box::<Pages>::default());
    let mut peer = Peer::new(64);
    peer.demand(&mut cache, &read(3, 0, 8, None, false));

    close(&mut cache, 3);
    peer.generation = 2;
    peer.demand(&mut cache, &read(4, 0, 8, None, false));

    close(&mut cache, 4);
    peer.demand(&mut cache, &read(5, 0, 8, None, false));
    assert_eq!(
        peer.calls,
        [
            read(3, 0, 8, None, false),
            read(4, 0, 8, Some(1), false),
            read(5, 0, 8, Some(2), false),
        ],
    );
}

#[test]
fn spec_pages_001_disconnected() {
    let mut cache = ReadCache::with_pages(Some(Arc::new(Clock)), Box::<Pages>::default());
    let mut peer = Peer::new(64);
    peer.demand(&mut cache, &read(3, 0, 8, None, false));
    peer.demand(&mut cache, &read(3, 32, 8, None, false));
    peer.demand(&mut cache, &read(3, 32, 8, None, false));
    assert!(cache.has_grant());

    assert_eq!(
        cache.call(&read(4, 0, 8, None, false), |request| {
            assert_eq!(*request, read(4, 0, 8, Some(1), false));
            Err(Fault::Disconnected)
        }),
        Err(Fault::Disconnected)
    );
    assert!(!cache.has_grant());

    peer.calls.clear();
    peer.demand(&mut cache, &read(5, 0, 8, None, false));
    peer.demand(&mut cache, &read(5, 32, 8, None, false));
    assert_eq!(
        peer.calls,
        [read(5, 0, 8, None, false), read(5, 32, 8, None, false)],
    );
}

#[test]
fn spec_pages_001_isolation() {
    for handle in [3, 4] {
        let mut cache = ReadCache::with_pages(Some(Arc::new(Clock)), Box::<Pages>::default());
        let mut peer = Peer::new(64);
        peer.demand(&mut cache, &read(3, 0, 8, None, false));
        peer.demand(&mut cache, &read(3, 32, 8, None, false));
        peer.demand(&mut cache, &read(3, 32, 8, None, false));
        assert!(cache.has_grant());

        peer.demand(&mut cache, &read(handle, 0, 8, None, false));
        assert!(!cache.has_grant());
        peer.demand(&mut cache, &read(handle, 0, 8, None, false));
        assert!(cache.has_grant());
        peer.demand(&mut cache, &read(handle, 0, 8, None, false));
        assert_eq!(
            &peer.calls[2..],
            [
                read(3, 32, 8, Some(1), true),
                read(handle, 0, 8, Some(1), false),
                read(handle, 0, 8, Some(1), true),
            ],
        );

        peer.calls.clear();
        let mut other = ReadCache::with_pages(None, Box::<Pages>::default());
        let other_inode = Window::new(6, handle, 0, 8).unwrap().request(None, false);
        let other_range = read(handle, 0, 4, None, false);
        let other_connection = read(handle, 0, 8, None, false);
        peer.demand(&mut cache, &other_inode);
        peer.demand(&mut cache, &other_range);
        peer.demand(&mut other, &other_connection);
        assert_eq!(peer.calls, [other_inode, other_range, other_connection]);
    }
}

#[test]
fn malformed_page_lengths_require_fresh_bytes() {
    for (offset, length) in [(0, 7), (0, 9), (12, 2), (12, 4), (16, 1)] {
        let mut pages = Pages::default();
        pages.insert(
            2,
            offset,
            8,
            &Page {
                generation: 1,
                file_size: 15,
                bytes: vec![255; length],
            },
        );
        let mut cache = ReadCache::with_pages(None, Box::new(pages));
        let mut peer = Peer::new(15);
        let demand = read(3, offset, 8, None, false);
        peer.demand(&mut cache, &demand);
        assert_eq!(peer.calls, [demand]);
    }
}

#[test]
fn inconsistent_secondary_confirmation_disconnects() {
    for (generation, file_size) in [(2, 64), (1, 65)] {
        let mut cache = ReadCache::with_pages(None, Box::<Pages>::default());
        let mut peer = Peer::new(64);
        peer.demand(&mut cache, &read(3, 0, 8, None, false));
        close(&mut cache, 3);

        assert_eq!(
            cache.call(&read(4, 0, 8, None, false), |request| {
                assert_eq!(*request, read(4, 0, 8, Some(1), false));
                Ok(Response::Data {
                    generation,
                    file_size,
                    bytes: None,
                    delegated: false,
                })
            }),
            Err(Fault::Disconnected)
        );
    }
}
