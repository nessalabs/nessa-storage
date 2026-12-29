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
}

impl<F: PageFile> PageCache for MemfdPages<F> {
    fn get(&mut self, ino: u64, offset: u64, size: u32) -> Option<Page> {
        let requested_end = offset.checked_add(u64::from(size))?;
        if size as usize > MAX_IO {
            return None;
        }

        let exact = Key { ino, offset, size };
        let (key, entry) = if let Some(&entry) = self.entries.get(&exact) {
            (exact, entry)
        } else {
            let upper = Key {
                size: u32::MAX,
                ..exact
            };
            let (&key, &entry) = self.entries.range(..=upper).next_back()?;
            if key.ino != ino {
                return None;
            }
            (key, entry)
        };
        let len = usize::try_from(requested_end.min(entry.file_size).checked_sub(offset)?).ok()?;
        let start = usize::try_from(offset - key.offset).ok()?;
        if len == 0 || start.checked_add(len)? > entry.len {
            return None;
        }

        let mut bytes = vec![0; len];
        if self
            .file
            .read_page(&mut bytes, entry.start % self.capacity + start as u64)
            .is_err()
        {
            self.entries.remove(&key);
            return None;
        }

        Some(Page {
            generation: entry.generation,
            file_size: entry.file_size,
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
