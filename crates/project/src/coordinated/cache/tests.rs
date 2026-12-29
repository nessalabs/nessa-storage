mod pages;
mod reopen;

use super::super::MAX_IO;
use super::*;
use crate::CHUNK_BYTES;

fn read(handle: u64, offset: u64, size: u32, known: Option<u64>, delegate: bool) -> Request {
    Window::new(2, handle, offset, size)
        .unwrap()
        .request(known, delegate)
}

struct Peer {
    generation: u64,
    file_size: u64,
    calls: Vec<Request>,
}

impl Peer {
    fn new(file_size: u64) -> Self {
        Self {
            generation: 1,
            file_size,
            calls: Vec::new(),
        }
    }

    fn bytes(&self, offset: u64, size: u32) -> Vec<u8> {
        let length = u64::from(size).min(self.file_size.saturating_sub(offset));
        (offset..offset + length)
            .map(|index| ((index + self.generation) % 251) as u8)
            .collect()
    }

    fn response(&self, request: &Request) -> Response {
        let Request::Read {
            offset,
            size,
            known,
            delegate,
            ..
        } = *request
        else {
            panic!("expected read request");
        };
        let matched = known == Some(self.generation);
        let response = Response::Data {
            generation: self.generation,
            file_size: self.file_size,
            bytes: (!matched).then(|| self.bytes(offset, size)),
            delegated: matched && delegate,
        };
        assert!(request.accepts(&response));
        response
    }

    fn demand(&mut self, cache: &mut ReadCache, request: &Request) {
        let Request::Read { offset, size, .. } = *request else {
            panic!("expected caller read");
        };
        let reply = cache.call(request, |request| {
            self.calls.push(request.clone());
            Ok(self.response(request))
        });
        assert_eq!(
            reply,
            Ok(data(
                self.generation,
                self.file_size,
                self.bytes(offset, size)
            ))
        );
    }
}

struct Clock;

impl LeaseClock for Clock {
    fn now(&self) -> Result<Duration, Fault> {
        Ok(Duration::ZERO)
    }

    fn wait(&self, _: Duration) -> Result<(), Fault> {
        unreachable!()
    }
}

#[test]
fn spec_stream_001_sequential() {
    let size = 1024;
    let step = u64::from(size);
    for opted_in in [false, true] {
        let clock = opted_in.then(|| Arc::new(Clock) as Arc<dyn LeaseClock>);
        let mut cache = ReadCache::new(clock);
        let mut peer = Peer::new(step * 12);
        for index in 0..10 {
            peer.demand(&mut cache, &read(3, index * step, size, None, false));
        }
        let wire = |index, count, known: Option<u64>| {
            read(
                3,
                index * step,
                count * size,
                known,
                opted_in && known.is_some(),
            )
        };
        let mut expected = vec![
            wire(0, 1, None),
            wire(1, 2, None),
            wire(2, 1, Some(1)),
            wire(3, 3, None),
            wire(4, 1, Some(1)),
        ];
        if !opted_in {
            expected.push(wire(5, 1, Some(1)));
        }
        expected.extend([wire(6, 5, None), wire(7, 1, Some(1))]);
        if !opted_in {
            expected.extend([wire(8, 1, Some(1)), wire(9, 1, Some(1))]);
        }
        assert_eq!(peer.calls, expected);
        assert_eq!(cache.has_grant(), opted_in);
    }
}

#[test]
fn spec_stream_001_boundary() {
    let chunk = CHUNK_BYTES as u32;
    let leaf = u64::from(chunk);
    let maximum = MAX_IO as u32;
    for (first, first_size, second, second_size, wire_size) in [
        (0, chunk, leaf, chunk, chunk),
        (leaf - 32, 16, leaf - 16, chunk, chunk + 16),
        (leaf - 100, 32, leaf - 68, maximum - 32, maximum),
    ] {
        let mut cache = ReadCache::new(None);
        let mut peer = Peer::new(leaf + u64::from(maximum));
        let first = read(3, first, first_size, None, false);
        let second_demand = read(3, second, second_size, None, false);
        peer.demand(&mut cache, &first);
        peer.demand(&mut cache, &second_demand);
        assert_eq!(peer.calls, [first, read(3, second, wire_size, None, false)]);
    }

    let demand = Window::new(2, 3, u64::MAX - 10, 8).unwrap();
    let mut stream = Stream::default();
    assert_eq!(stream.expand(demand, u64::MAX).end, u64::MAX);
}

fn assert_scan(cache: &mut ReadCache, peer: &mut Peer, offsets: &[u64]) {
    for offset in offsets {
        peer.demand(cache, &read(3, *offset, 8, None, false));
    }
}

#[test]
fn spec_stream_001_seek() {
    let mut cache = ReadCache::new(None);
    let mut peer = Peer::new(256);
    assert_scan(&mut cache, &mut peer, &[0, 8, 16, 24]);
    peer.demand(&mut cache, &read(3, 25, 23, None, false));
    peer.demand(&mut cache, &read(3, 48, 8, None, false));
    peer.demand(&mut cache, &read(4, 56, 8, None, false));
    peer.demand(&mut cache, &read(4, 200, 8, None, false));
    assert_eq!(
        peer.calls,
        [
            read(3, 0, 8, None, false),
            read(3, 8, 16, None, false),
            read(3, 16, 8, Some(1), false),
            read(3, 24, 24, None, false),
            read(3, 25, 23, Some(1), false),
            read(3, 48, 16, None, false),
            read(4, 56, 8, None, false),
            read(4, 200, 8, None, false),
        ]
    );
}

#[test]
fn spec_stream_001_changed() {
    let mut cache = ReadCache::new(None);
    let mut peer = Peer::new(256);
    assert_scan(&mut cache, &mut peer, &[0, 8]);
    peer.generation = 2;
    assert_scan(&mut cache, &mut peer, &[16, 24, 32]);
    peer.generation = 3;
    assert_scan(&mut cache, &mut peer, &[40, 48]);
    assert_eq!(
        peer.calls,
        [
            read(3, 0, 8, None, false),
            read(3, 8, 16, None, false),
            read(3, 16, 8, Some(1), false),
            read(3, 24, 16, None, false),
            read(3, 32, 8, Some(2), false),
            read(3, 40, 24, None, false),
            read(3, 48, 16, None, false),
        ]
    );
}

#[test]
fn spec_stream_001_end() {
    let mut cache = ReadCache::new(None);
    let mut peer = Peer::new(19);
    assert_scan(&mut cache, &mut peer, &[0, 8, 16]);
    peer.generation = 2;
    peer.file_size = 32;
    assert_scan(&mut cache, &mut peer, &[16]);
    assert_eq!(
        peer.calls,
        [
            read(3, 0, 8, None, false),
            read(3, 8, 11, None, false),
            read(3, 16, 8, Some(1), false),
            read(3, 16, 8, Some(1), false),
        ]
    );
    cache.clear();
    peer.calls.clear();
    peer.file_size = 19;
    assert_scan(&mut cache, &mut peer, &[8, 16]);
    peer.generation = 3;
    peer.file_size = 32;
    assert_scan(&mut cache, &mut peer, &[24]);
    assert_eq!(
        peer.calls,
        [
            read(3, 8, 8, None, false),
            read(3, 16, 8, None, false),
            read(3, 24, 8, None, false),
        ]
    );
}

#[test]
fn spec_stream_001_failure() {
    for fault in [Fault::Io, Fault::Denied, Fault::Disconnected] {
        let mut cache = ReadCache::new(None);
        let mut peer = Peer::new(256);
        let first = read(3, 0, 8, None, false);
        let demand = read(3, 8, 8, None, false);
        let expanded = read(3, 8, 16, None, false);
        peer.demand(&mut cache, &first);
        assert_eq!(
            cache.call(&demand, |request| {
                peer.calls.push(request.clone());
                Err(fault)
            }),
            Err(fault)
        );
        assert_eq!(peer.calls, [first.clone(), expanded.clone()]);

        peer.demand(&mut cache, &demand);
        assert_eq!(peer.calls, [first, expanded, demand]);
    }
}
