use std::{
    collections::{BTreeMap, VecDeque},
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

const MIB: u64 = 1024 * 1024;
const MAX_ENTRIES: usize = 65_536;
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

pub(super) struct MemfdPages<F = Memfd> {
    file: F,
    capacity: u64,
    cursor: u64,
    admission: ByteAdmission,
    entries: BTreeMap<Key, Entry>,
    fifo: VecDeque<(u64, Key)>,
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
            cursor: 0,
            admission: ByteAdmission::default(),
            entries: BTreeMap::new(),
            fifo: VecDeque::new(),
        }
    }

    fn reserve(&mut self, len: u64) -> u64 {
        let gap = self.capacity - self.cursor % self.capacity;
        let skip = if len > gap { gap } else { 0 };
        let start = if let Some(end) = self.cursor.checked_add(skip + len) {
            end - len
        } else {
            self.clear();
            0
        };
        self.cursor = start + len;
        let oldest = self.cursor.saturating_sub(self.capacity);

        while let Some(&(position, key)) = self.fifo.front() {
            if position >= oldest && self.fifo.len() < MAX_ENTRIES {
                break;
            }
            self.fifo.pop_front();
            if self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.start == position)
            {
                self.entries.remove(&key);
            }
        }

        start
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
            let file_offset = (piece.entry.start % self.capacity)
                .checked_add(position.checked_sub(piece.key.offset)?)?;
            let (target, rest) = dest.split_at_mut_checked(len)?;
            if self.file.read_page(target, file_offset).is_err() {
                self.entries.remove(&piece.key);
                return None;
            }
            position = piece.end;
            dest = rest;
        }

        Some(Page {
            generation: first.entry.generation,
            file_size: first.entry.file_size,
            bytes,
        })
    }

    fn insert(&mut self, ino: u64, offset: u64, size: u32, page: &Page) {
        let key = Key { ino, offset, size };
        let replacing = self.entries.remove(&key).is_some();

        let len = page.bytes.len();
        let expected = u64::from(size).min(page.file_size.saturating_sub(offset));
        if len == 0 || size as usize > MAX_IO || len as u64 != expected || expected > self.capacity
        {
            return;
        }

        let pressured = !replacing
            && (self.cursor > self.capacity - expected || self.fifo.len() >= MAX_ENTRIES);
        if pressured && !self.entries.is_empty() && !self.admission.admit_miss(expected) {
            return;
        }

        let start = self.reserve(expected);
        if self
            .file
            .write_page(&page.bytes, start % self.capacity)
            .is_err()
        {
            return;
        }

        self.entries.insert(
            key,
            Entry {
                start,
                len,
                generation: page.generation,
                file_size: page.file_size,
            },
        );
        self.fifo.push_back((start, key));
        if pressured {
            self.admission.record_admission(expected);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.fifo.clear();
        self.cursor = 0;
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
