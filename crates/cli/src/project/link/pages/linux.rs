use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, ErrorKind},
    os::unix::fs::FileExt,
};

use nessa_storage_project::coordinated::{
    MAX_IO,
    cache::{ByteAdmission, Page, PageCache},
};
use nix::sys::{
    memfd::{MFdFlags, memfd_create},
    resource::{Resource, getrlimit, rlim_t},
};

use self::extents::Extents;

mod extents;

const MIB: u64 = 1024 * 1024;
const MAX_ENTRIES: usize = 65_536;
const PROTECTED_DIVISOR: u64 = 4;
const MAX_EVICTIONS: usize = 64;
const PROTECTED_REUSE_WINDOWS: u64 = 64;
const MAX_PREDECESSORS: usize = 8;
const MAX_PIECES: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    ino: u64,
    offset: u64,
    size: u32,
}

#[derive(Clone, Copy)]
struct Entry {
    start: u64,
    len: usize,
    generation: u64,
    file_size: u64,
    furthest: u64,
    observed: u64,
    ticket: u64,
    protected: bool,
}

impl Entry {
    fn same_file_state(self, other: Self) -> bool {
        self.generation == other.generation && self.file_size == other.file_size
    }
}

#[derive(Clone, Copy)]
struct Piece {
    key: Key,
    entry: Entry,
    end: u64,
}

impl Piece {
    fn at(key: Key, entry: Entry, offset: u64, requested_end: u64) -> Option<Self> {
        let stored_end = key.offset.checked_add(u64::try_from(entry.len).ok()?)?;
        let end = stored_end.min(requested_end).min(entry.file_size);
        (key.offset <= offset && offset < end).then_some(Self { key, entry, end })
    }

    fn covers(self, requested_end: u64) -> bool {
        self.end == requested_end.min(self.entry.file_size)
    }
}

struct ReadHit {
    offset: u64,
    pieces: [Piece; MAX_PIECES],
    count: usize,
}

pub(super) struct MemfdPages<F = Memfd> {
    file: F,
    capacity: u64,
    observed: u64,
    free: Extents,
    admission: ByteAdmission,
    entries: BTreeMap<Key, Entry>,
    ordinary: BTreeSet<(u64, Key)>,
    protected: BTreeSet<(u64, Key)>,
    protected_bytes: u64,
    pending: Option<ReadHit>,
}

impl MemfdPages {
    pub(super) fn new_memfd(mib: u32) -> Self {
        let capacity = u64::from(mib) * MIB;
        Self::new(
            Memfd {
                capacity,
                file: None,
            },
            capacity,
        )
    }
}

impl<F: PageFile> MemfdPages<F> {
    fn new(file: F, capacity: u64) -> Self {
        Self {
            file,
            capacity,
            observed: 0,
            free: Extents::new(capacity),
            admission: ByteAdmission::default(),
            entries: BTreeMap::new(),
            ordinary: BTreeSet::new(),
            protected: BTreeSet::new(),
            protected_bytes: 0,
            pending: None,
        }
    }

    fn retire(&mut self, key: Key) -> bool {
        let Some(entry) = self.entries.remove(&key) else {
            return false;
        };
        if entry.protected {
            self.protected.remove(&(entry.ticket, key));
            self.protected_bytes -= entry.len as u64;
        } else {
            self.ordinary.remove(&(entry.ticket, key));
        }
        self.free.release(entry.start, entry.len as u64);
        true
    }

    fn fits(&self, len: u64) -> bool {
        self.entries.len() < MAX_ENTRIES && self.free.fits(len)
    }

    fn reserve(&mut self, len: u64) -> Option<u64> {
        for _ in 0..MAX_EVICTIONS {
            if self.fits(len) {
                break;
            }
            let protected = self.protected.first();
            let expired = protected.filter(|&&(observed, _)| {
                self.observed - observed > self.capacity * PROTECTED_REUSE_WINDOWS
            });
            let &(_, key) = expired.or_else(|| self.ordinary.first()).or(protected)?;
            self.retire(key);
        }
        if self.entries.len() == MAX_ENTRIES {
            return None;
        }
        self.free.allocate(len)
    }

    fn protection_fits(&self, len: u64) -> bool {
        self.protected_bytes <= self.capacity / PROTECTED_DIVISOR - len
            && self.protected.len() < MAX_ENTRIES / PROTECTED_DIVISOR as usize
    }

    fn demote(&mut self, len: u64) -> bool {
        for _ in 0..MAX_EVICTIONS {
            if self.protection_fits(len) {
                return true;
            }
            let (ticket, key) = self
                .protected
                .pop_first()
                .expect("protection exceeds its limit");
            let entry = self
                .entries
                .get_mut(&key)
                .expect("protected entry is resident");
            entry.protected = false;
            self.protected_bytes -= entry.len as u64;
            self.ordinary.insert((ticket, key));
        }
        self.protection_fits(len)
    }

    fn reuse(&mut self, key: Key, start: u64) {
        let entry = self
            .entries
            .get_mut(&key)
            .expect("read from a resident piece");
        let repeated = start <= entry.furthest;
        let recent = self.observed - entry.observed <= self.capacity;
        entry.furthest = entry.furthest.max(start);
        entry.observed = self.observed;
        if !repeated {
            return;
        }
        let entry = *entry;
        let len = entry.len as u64;
        let order = (entry.ticket, key);
        if entry.protected {
            self.protected.remove(&order);
        } else {
            if !recent || len > self.capacity / PROTECTED_DIVISOR || !self.demote(len) {
                return;
            }
            self.ordinary.remove(&order);
            self.protected_bytes += len;
        }
        let entry = self
            .entries
            .get_mut(&key)
            .expect("reused entry is resident");
        entry.protected = true;
        entry.ticket = self.observed;
        self.protected.insert((entry.ticket, key));
    }

    fn find_piece(
        &self,
        ino: u64,
        offset: u64,
        requested_end: u64,
        file_state: Option<Entry>,
    ) -> Option<Piece> {
        let lower = Key {
            ino,
            offset: 0,
            size: 0,
        };
        let upper = Key {
            ino,
            offset,
            size: u32::MAX,
        };
        let mut partial: Option<Piece> = None;
        for (&key, &entry) in self
            .entries
            .range(lower..=upper)
            .rev()
            .take(MAX_PREDECESSORS)
        {
            if file_state.is_some_and(|expected| !entry.same_file_state(expected)) {
                continue;
            }
            let Some(piece) = Piece::at(key, entry, offset, requested_end) else {
                continue;
            };
            if piece.covers(requested_end) {
                return Some(piece);
            }
            if partial.is_none_or(|best| piece.end > best.end) {
                partial = Some(piece);
            }
        }
        partial
    }
}

impl<F: PageFile> PageCache for MemfdPages<F> {
    fn get(&mut self, ino: u64, offset: u64, size: u32) -> Option<Page> {
        if self.observed > u64::MAX - MAX_IO as u64 {
            self.clear();
        }
        self.pending = None;
        if size == 0 || size as usize > MAX_IO {
            return None;
        }
        let requested_end = offset.checked_add(u64::from(size))?;
        let exact = Key { ino, offset, size };
        let first = self
            .entries
            .get(&exact)
            .and_then(|&entry| Piece::at(exact, entry, offset, requested_end))
            .filter(|piece| piece.covers(requested_end))
            .or_else(|| self.find_piece(ino, offset, requested_end, None))?;

        let end = requested_end.min(first.entry.file_size);
        let mut pieces = [first; MAX_PIECES];
        let mut piece_count = 1;
        let mut next = first.end;
        while next < end {
            let slot = pieces.get_mut(piece_count)?;
            *slot = self.find_piece(ino, next, end, Some(first.entry))?;
            next = slot.end;
            piece_count += 1;
        }

        let mut bytes = vec![0; usize::try_from(end.checked_sub(offset)?).ok()?];
        let mut position = offset;
        let mut dest = bytes.as_mut_slice();
        for &piece in &pieces[..piece_count] {
            let len = usize::try_from(piece.end.checked_sub(position)?).ok()?;
            let file_offset = piece
                .entry
                .start
                .checked_add(position.checked_sub(piece.key.offset)?)?;
            let (target, rest) = dest.split_at_mut_checked(len)?;
            if self.file.read_page(target, file_offset).is_err() {
                self.retire(piece.key);
                return None;
            }
            position = piece.end;
            dest = rest;
        }

        self.pending = Some(ReadHit {
            offset,
            pieces,
            count: piece_count,
        });

        Some(Page {
            generation: first.entry.generation,
            file_size: first.entry.file_size,
            bytes,
        })
    }

    fn confirm(&mut self) {
        let Some(hit) = self.pending.take() else {
            return;
        };
        let pieces = &hit.pieces[..hit.count];
        self.observed += pieces[hit.count - 1].end - hit.offset;
        let mut position = hit.offset;
        for piece in pieces {
            self.reuse(piece.key, position);
            position = piece.end;
        }
    }

    fn insert(&mut self, ino: u64, offset: u64, size: u32, page: &Page) {
        let key = Key { ino, offset, size };
        if self.observed > u64::MAX - MAX_IO as u64 {
            self.clear();
        }
        let pending = self.pending.take();
        let replacing = self.retire(key);

        let len = page.bytes.len();
        let expected = u64::from(size).min(page.file_size.saturating_sub(offset));
        if len == 0 || size as usize > MAX_IO || len as u64 != expected || expected > self.capacity
        {
            return;
        }

        if let Some(hit) = pending {
            for piece in &hit.pieces[..hit.count] {
                if piece.key.ino == ino
                    && (piece.entry.generation != page.generation
                        || piece.entry.file_size != page.file_size)
                {
                    self.retire(piece.key);
                }
            }
        }

        self.observed += expected;
        let pressured = !replacing && !self.fits(expected);
        if pressured && !self.entries.is_empty() && !self.admission.admit_miss(expected) {
            return;
        }

        let Some(start) = self.reserve(expected) else {
            return;
        };
        if self.file.write_page(&page.bytes, start).is_err() {
            self.free.release(start, expected);
            return;
        }

        self.entries.insert(
            key,
            Entry {
                start,
                len,
                generation: page.generation,
                file_size: page.file_size,
                furthest: offset,
                observed: self.observed,
                ticket: self.observed,
                protected: false,
            },
        );
        self.ordinary.insert((self.observed, key));
        if pressured {
            self.admission.record_admission(expected);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.ordinary.clear();
        self.protected.clear();
        self.protected_bytes = 0;
        self.pending = None;
        self.observed = 0;
        self.free = Extents::new(self.capacity);
        self.admission = ByteAdmission::default();
        self.file.discard();
    }
}

pub(super) trait PageFile: Send {
    fn read_page(&self, bytes: &mut [u8], offset: u64) -> io::Result<()>;
    fn write_page(&mut self, bytes: &[u8], offset: u64) -> io::Result<()>;
    fn discard(&mut self);
}

pub(super) struct Memfd {
    capacity: u64,
    file: Option<File>,
}

impl PageFile for Memfd {
    fn read_page(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        self.file
            .as_ref()
            .ok_or(ErrorKind::UnexpectedEof)?
            .read_exact_at(bytes, offset)
    }

    fn write_page(&mut self, bytes: &[u8], offset: u64) -> io::Result<()> {
        let (limit, _) = getrlimit(Resource::RLIMIT_FSIZE)?;
        self.write_with_limit(bytes, offset, limit)
    }

    fn discard(&mut self) {
        self.file = None;
    }
}

impl Memfd {
    fn write_with_limit(&mut self, bytes: &[u8], offset: u64, limit: rlim_t) -> io::Result<()> {
        let write_end = offset + bytes.len() as u64;
        let required = if self.file.is_some() {
            write_end
        } else {
            self.capacity
        };
        if u128::from(required) > u128::from(limit) {
            return Err(ErrorKind::FileTooLarge.into());
        }

        if let Some(file) = &self.file {
            return file.write_all_at(bytes, offset);
        }

        let file = File::from(memfd_create("nessa-storage-pages", MFdFlags::MFD_CLOEXEC)?);
        file.set_len(self.capacity)?;
        file.write_all_at(bytes, offset)?;
        self.file = Some(file);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
