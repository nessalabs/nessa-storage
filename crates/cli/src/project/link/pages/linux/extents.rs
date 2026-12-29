use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Extents {
    by_start: BTreeMap<u64, u64>,
    by_len: BTreeSet<(u64, u64)>,
}

impl Extents {
    pub(super) fn new(capacity: u64) -> Self {
        Self {
            by_start: BTreeMap::from([(0, capacity)]),
            by_len: BTreeSet::from([(capacity, 0)]),
        }
    }

    pub(super) fn fits(&self, len: u64) -> bool {
        self.by_len.last().is_some_and(|&(free, _)| free >= len)
    }

    pub(super) fn allocate(&mut self, len: u64) -> Option<u64> {
        let &(available, start) = self.by_len.range((len, 0)..).next()?;
        self.remove(start, available);
        if available > len {
            self.insert(start + len, available - len);
        }
        Some(start)
    }

    pub(super) fn release(&mut self, mut start: u64, mut len: u64) {
        if let Some((&previous, &available)) = self.by_start.range(..start).next_back()
            && previous + available == start
        {
            self.remove(previous, available);
            start = previous;
            len += available;
        }
        let next = start + len;
        if let Some(&available) = self.by_start.get(&next) {
            self.remove(next, available);
            len += available;
        }
        self.insert(start, len);
    }

    fn insert(&mut self, start: u64, len: u64) {
        self.by_start.insert(start, len);
        self.by_len.insert((len, start));
    }

    fn remove(&mut self, start: u64, len: u64) {
        self.by_start.remove(&start);
        self.by_len.remove(&(len, start));
    }

    #[cfg(test)]
    pub(super) fn ranges(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        assert_eq!(self.by_start.len(), self.by_len.len());
        self.by_start.iter().map(|(&start, &len)| {
            assert!(self.by_len.contains(&(len, start)));
            (start, len)
        })
    }
}
