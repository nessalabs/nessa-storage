use super::super::{MAX_IO, Request};
use crate::CHUNK_BYTES;

#[derive(Clone, Copy)]
pub(super) struct Window {
    pub(super) ino: u64,
    pub(super) handle: u64,
    pub(super) start: u64,
    pub(super) end: u64,
}

impl Window {
    pub(super) fn new(ino: u64, handle: u64, offset: u64, size: u32) -> Option<Self> {
        if size as usize > MAX_IO {
            return None;
        }
        Some(Self {
            ino,
            handle,
            start: offset,
            end: offset.checked_add(u64::from(size))?,
        })
    }

    pub(super) fn same_handle(self, other: Self) -> bool {
        self.ino == other.ino && self.handle == other.handle
    }

    pub(super) fn len(self) -> usize {
        (self.end - self.start) as usize
    }

    pub(super) fn request(self, known: Option<u64>, delegate: bool) -> Request {
        Request::Read {
            ino: self.ino,
            handle: self.handle,
            offset: self.start,
            size: self.len() as u32,
            known,
            delegate,
        }
    }
}

#[derive(Default)]
pub(super) struct Stream {
    previous: Option<Window>,
    extra: usize,
}

impl Stream {
    pub(super) fn observe(&mut self, demand: Window) -> bool {
        let adjacent = demand.len() > 0
            && self
                .previous
                .is_some_and(|prior| prior.same_handle(demand) && prior.end == demand.start);
        if !adjacent {
            self.reset_growth();
        }
        self.previous = (demand.len() > 0).then_some(demand);
        adjacent
    }

    pub(super) fn expand(&mut self, demand: Window, file_size: u64) -> Window {
        let length = demand.len();
        let extra = self
            .extra
            .saturating_mul(2)
            .max(length)
            .min(MAX_IO - length);
        let leaf_end = demand
            .end
            .checked_next_multiple_of(CHUNK_BYTES as u64)
            .unwrap_or(u64::MAX);
        let available = file_size.min(leaf_end).saturating_sub(demand.end);
        let extra = (extra as u64).min(available);
        self.extra = extra as usize;
        Window {
            end: demand.end + extra,
            ..demand
        }
    }

    pub(super) fn reset_growth(&mut self) {
        self.extra = 0;
    }
}
