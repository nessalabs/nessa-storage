use std::cell::RefCell;

use super::*;
use crate::project::link::page_cache;

mod admission;

#[test]
fn spec_pages_002_bounds() {
    let mut cache = MemfdPages::new_memfd(1);
    assert!(cache.file.file.is_none());

    for ino in 0..=MAX_ENTRIES as u64 {
        cache.insert(ino, 0, 1, &page(1, 1, &[42]));
    }

    assert_eq!(cache.entries.len(), MAX_ENTRIES);
    assert_eq!((cache.ordinary.len() + cache.protected.len()), MAX_ENTRIES);
    assert!(cache.get(0, 0, 1).is_none());
    assert_eq!(cache.get(MAX_ENTRIES as u64, 0, 1).unwrap().bytes, [42]);
    assert_eq!(
        cache.file.file.as_ref().unwrap().metadata().unwrap().len(),
        MIB
    );

    cache.clear();
    assert!(cache.file.file.is_none());

    assert!(page_cache(1024).is_ok());
    assert!(matches!(page_cache(1025), Err(error) if error.kind() == ErrorKind::InvalidInput));

    assert!(matches!(page_cache(0), Err(error) if error.kind() == ErrorKind::InvalidInput));

    let mut cache = MemfdPages::new(FakeFile::new(4), 4);
    cache.insert(1, 0, 5, &page(1, 5, b"ABCDE"));
    assert!(cache.get(1, 0, 5).is_none());
    assert_eq!(cache.free.ranges().collect::<Vec<_>>(), [(0, 4)]);
}

#[test]
fn memfd_respects_file_size_limit_at_creation_and_afterward() {
    let mut backing = Memfd {
        capacity: 8,
        file: None,
    };

    let failure = backing.write_with_limit(b"ABCD", 0, 4).unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::FileTooLarge);
    assert!(backing.file.is_none());

    backing.write_with_limit(b"ABCD", 0, 8).unwrap();
    backing.write_with_limit(b"EFGH", 4, 8).unwrap();
    backing.write_with_limit(b"JKLM", 0, 4).unwrap();
    let failure = backing.write_with_limit(b"oops", 2, 4).unwrap_err();
    assert_eq!(failure.kind(), ErrorKind::FileTooLarge);
    let mut bytes = [0; 8];
    backing.read_page(&mut bytes, 0).unwrap();
    assert_eq!(&bytes, b"JKLMEFGH");
}

#[test]
fn spec_pages_002_failure() {
    let mut cache = MemfdPages::new(FakeFile::new(8), 8);
    cache.insert(1, 0, 4, &page(1, 4, b"ABCD"));
    cache.insert(2, 0, 4, &page(1, 4, b"EFGH"));
    cache.file.fail_writes = true;
    cache.insert(3, 0, 3, &page(1, 3, b"xyz"));
    assert_eq!(&cache.file.bytes[..4], b"xBCD");
    assert!(cache.get(1, 0, 4).is_none());
    assert!(cache.get(3, 0, 3).is_none());
    assert_eq!(cache.get(2, 0, 4).unwrap().bytes, b"EFGH");

    cache.file.fail_reads = true;
    assert!(cache.get(2, 0, 4).is_none());
    cache.file.fail_reads = false;
    assert!(cache.get(2, 0, 4).is_none());

    cache.file.fail_writes = false;
    cache.insert(4, 0, 4, &page(1, 4, b"JKLM"));
    cache.file.fail_writes = true;
    cache.insert(4, 0, 4, &page(2, 4, b"NOPQ"));
    assert!(cache.get(4, 0, 4).is_none());
}

#[test]
fn spec_pages_002_replacement() {
    let mut cache = MemfdPages::new(FakeFile::new(10), 10);
    cache.insert(1, 0, 4, &page(1, 4, b"ABCD"));
    cache.insert(2, 1, 4, &page(1, 5, b"EFGH"));
    cache.insert(3, 0, 3, &page(1, 3, b"IJK"));
    assert!(cache.get(1, 0, 4).is_none());
    assert!(cache.get(2, 0, 4).is_none());
    assert_eq!(cache.get(2, 1, 4).unwrap().bytes, b"EFGH");
    assert_eq!(cache.get(3, 0, 3).unwrap().bytes, b"IJK");

    cache.insert(3, 0, 3, &page(2, 1, b"L"));
    cache.insert(4, 0, 6, &page(1, 6, b"MNOPQR"));
    cache.insert(5, 0, 2, &page(1, 2, b"ST"));

    let updated = cache.get(3, 0, 3).unwrap();
    assert_eq!(updated.generation, 2);
    assert_eq!(updated.file_size, 1);
    assert_eq!(updated.bytes, b"L");
    assert_eq!(cache.get(3, 0, 1).unwrap().bytes, b"L");
    assert!(cache.get(2, 1, 4).is_none());
    assert_eq!(cache.get(4, 0, 6).unwrap().bytes, b"MNOPQR");

    cache.clear();
    assert!(cache.get(3, 0, 3).is_none());
    assert!(cache.get(4, 0, 6).is_none());
    assert!(cache.get(5, 0, 2).is_none());

    cache.insert(6, 0, 3, &page(1, 3, b"UVW"));
    cache.insert(6, 0, 3, &page(2, 3, b"X"));
    assert!(cache.get(6, 0, 3).is_none());
}

#[test]
fn spec_admit_001_scan() {
    let size = MIB as u32;
    let mut contents = page(1, MIB, &vec![0; MIB as usize]);
    for capacity in [8, 32] {
        let mut cache = MemfdPages::new(FakeFile::new((capacity * MIB) as usize), capacity * MIB);
        for ino in 0..capacity {
            contents.bytes[0] = ino as u8;
            cache.insert(ino, 0, size, &contents);
        }
        for ino in 0..capacity {
            let hit = cache.get(ino, 0, size).unwrap();
            assert_eq!(hit.bytes[0], ino as u8);
        }
        cache.clear();

        for sweep in 0..4 {
            let mut hits = 0;
            for ino in 0..180 {
                if let Some(hit) = cache.get(ino, 0, size) {
                    assert_eq!(hit.bytes[0], ino as u8);
                    hits += 1;
                } else {
                    contents.bytes[0] = ino as u8;
                    cache.insert(ino, 0, size, &contents);
                }
            }
            if sweep > 0 {
                assert!(
                    hits >= capacity - 4,
                    "{capacity} MiB cache retained only {hits} MiB on sweep {sweep}"
                );
            }
        }
    }
}

#[test]
fn spec_admit_001_turnover() {
    let mut cache = MemfdPages::new(FakeFile::new((2 * MIB) as usize), 2 * MIB);
    let large = page(1, MIB, &vec![42; MIB as usize]);
    for ino in 0..3 {
        cache.insert(ino, 0, MIB as u32, &large);
    }
    assert!(cache.get(0, 0, MIB as u32).is_none());

    let small_size = 4096;
    let small = page(1, small_size as u64, &[43; 4096]);
    cache.insert(3, 0, small_size, &small);
    assert_eq!(cache.get(3, 0, small_size).unwrap().bytes, [43; 4096]);

    let first = 4;
    let end = first + 3;
    for _ in 0..256 {
        for ino in first..end {
            if cache.get(ino, 0, small_size).is_none() {
                cache.insert(ino, 0, small_size, &small);
            }
        }
    }
    for ino in first..end {
        assert_eq!(cache.get(ino, 0, small_size).unwrap().bytes, [43; 4096]);
    }

    for _ in 0..256 {
        for ino in end..end + 2 {
            if cache.get(ino, 0, MIB as u32).is_none() {
                cache.insert(ino, 0, MIB as u32, &large);
            }
        }
    }
    for ino in 0..end {
        assert!(cache.get(ino, 0, 1).is_none());
    }
    for ino in end..end + 2 {
        assert_eq!(cache.get(ino, 0, MIB as u32).unwrap().bytes, large.bytes);
    }
}

#[test]
fn spec_admit_001_bounds() {
    let capacity = 11;
    let mut cache = MemfdPages::new(FakeFile::new(capacity), capacity as u64);
    for turn in 0..2048 {
        let ino = turn % 13;
        let len = (turn % 7 + 1) as usize;
        cache.insert(ino, 0, len as u32, &page(turn, len as u64, &[42; 7][..len]));
        assert!((cache.ordinary.len() + cache.protected.len()) <= capacity);
        assert!(cache.entries.values().map(|entry| entry.len).sum::<usize>() <= capacity);
    }

    cache.clear();
    for ino in 0..capacity as u64 {
        cache.insert(ino, 0, 1, &page(1, 1, &[42]));
    }
    assert_eq!(cache.entries.len(), capacity);
    assert_eq!((cache.ordinary.len() + cache.protected.len()), capacity);

    let mut cache = MemfdPages::new(FakeFile::new(MIB as usize), MIB);
    let contents = page(1, 1, &[42]);
    for ino in 0..MAX_ENTRIES as u64 + 64 {
        cache.insert(ino, 0, 1, &contents);
    }
    assert_eq!(cache.entries.len(), MAX_ENTRIES);
    assert_eq!((cache.ordinary.len() + cache.protected.len()), MAX_ENTRIES);
    assert!(cache.get(0, 0, 1).is_none());
    assert_eq!(cache.get(1, 0, 1).unwrap().bytes, [42]);
}

#[test]
fn spec_admit_001_replacement() {
    let mut cache = MemfdPages::new(FakeFile::new(16), 16);
    let contents = page(1, 4, b"ABCD");
    for ino in 0..5 {
        cache.insert(ino, 0, 4, &contents);
    }
    cache.insert(5, 0, 4, &contents);
    assert!(cache.get(5, 0, 4).is_none());

    cache.insert(2, 0, 4, &page(2, 3, b"XYZ"));
    let hit = cache.get(2, 1, 3).unwrap();
    assert_eq!(hit.generation, 2);
    assert_eq!(hit.file_size, 3);
    assert_eq!(hit.bytes, b"YZ");

    cache.file.fail_writes = true;
    cache.insert(2, 0, 4, &page(3, 4, b"JKLM"));
    assert!(cache.get(2, 0, 4).is_none());
    assert!(cache.get(2, 1, 3).is_none());
    assert_eq!(cache.get(4, 0, 4).unwrap().bytes, b"ABCD");
}

#[test]
fn contained_range_preserves_the_source_generation_and_eof() {
    let mut cache = MemfdPages::new(FakeFile::new(32), 32);
    cache.insert(3, 0, 5, &page(1, 16, b"ABCDE"));
    cache.insert(3, 3, 4, &page(2, 16, b"WXYZ"));
    cache.insert(3, 8, 3, &page(3, 16, b"123"));

    let hit = cache.get(3, 4, 2).unwrap();
    assert_eq!(hit.bytes, b"XY");
    assert_eq!(hit.generation, 2);
    assert_eq!(hit.file_size, 16);
    assert_eq!(cache.get(3, 0, 5).unwrap().generation, 1);
    assert!(cache.get(2, 4, 2).is_none());
    assert!(cache.get(4, 4, 2).is_none());
    assert!(cache.get(3, 2, 4).is_none());
    assert!(cache.get(3, 5, 3).is_none());
    assert!(cache.get(3, 7, 1).is_none());
    assert!(cache.get(3, u64::MAX, 1).is_none());

    cache.insert(4, 17, 8, &page(4, 21, b"TAIL"));
    let hit = cache.get(4, 19, 8).unwrap();
    assert_eq!(hit.bytes, b"IL");
    assert_eq!(hit.generation, 4);
    assert_eq!(hit.file_size, 21);
    assert!(cache.get(4, 21, 1).is_none());

    cache.file.fail_reads = true;
    assert!(cache.get(4, 19, 8).is_none());
    cache.file.fail_reads = false;
    assert!(cache.get(4, 17, 8).is_none());
}

#[test]
fn spec_resident_001_overlap() {
    let mut cache = MemfdPages::new(FakeFile::new(32), 32);
    cache.insert(1, 0, 12, &page(1, 16, b"ABCDEFGHIJKL"));
    cache.insert(1, 3, 1, &page(1, 16, b"D"));
    cache.insert(1, 5, 4, &page(2, 16, b"wxyz"));

    let hit = cache.get(1, 5, 7).unwrap();
    assert_eq!(hit.bytes, b"FGHIJKL");
    assert_eq!((hit.generation, hit.file_size), (1, 16));
    assert_eq!(*cache.file.read_offsets.borrow(), [5]);

    let hit = cache.get(1, 5, 4).unwrap();
    assert_eq!(hit.bytes, b"wxyz");
    assert_eq!(hit.generation, 2);
}

#[test]
fn spec_resident_001_crossing() {
    let mut cache = MemfdPages::new_memfd(1);
    cache.insert(1, 8, 4, &page(7, 16, b"IJKL"));
    cache.insert(1, 0, 4, &page(7, 16, b"ABCD"));
    cache.insert(1, 12, 4, &page(7, 16, b"MNOP"));
    cache.insert(1, 3, 5, &page(7, 16, b"DEFGH"));

    let hit = cache.get(1, 2, 12).unwrap();
    assert_eq!(hit.bytes, b"CDEFGHIJKLMN");
    assert_eq!((hit.generation, hit.file_size), (7, 16));
}

#[test]
fn spec_resident_001_eof() {
    let mut cache = MemfdPages::new(FakeFile::new(16), 16);
    cache.insert(1, 0, 4, &page(4, 7, b"ABCD"));
    cache.insert(1, 4, 8, &page(4, 7, b"EFG"));

    let hit = cache.get(1, 2, 12).unwrap();
    assert_eq!(hit.bytes, b"CDEFG");
    assert_eq!((hit.generation, hit.file_size), (4, 7));
    assert!(cache.get(1, 7, 1).is_none());

    let offset = u64::MAX - 4;
    cache.insert(2, offset, 2, &page(4, u64::MAX, b"WX"));
    cache.insert(2, offset + 2, 2, &page(4, u64::MAX, b"YZ"));
    assert_eq!(cache.get(2, offset + 1, 3).unwrap().bytes, b"XYZ");
    assert!(cache.get(2, offset + 1, 4).is_none());
}

#[test]
fn spec_resident_002_identity() {
    for (ino, offset, generation, file_size) in [
        (2, 4, 1, 12),
        (1, 4, 2, 12),
        (1, 3, 2, 12),
        (1, 4, 1, 10),
        (1, 5, 1, 12),
    ] {
        let mut cache = MemfdPages::new(FakeFile::new(16), 16);
        cache.insert(1, 0, 4, &page(1, 12, b"ABCD"));
        cache.insert(ino, offset, 4, &page(generation, file_size, b"EFGH"));

        assert!(cache.get(1, 0, 8).is_none());
        assert!(cache.file.read_offsets.borrow().is_empty());
    }
}

#[test]
fn spec_resident_002_bounds() {
    let mut cache = MemfdPages::new(FakeFile::new(32), 32);
    cache.insert(1, 0, 16, &page(1, 16, b"ABCDEFGHIJKLMNOP"));
    for offset in 1..MAX_PREDECESSORS as u64 {
        cache.insert(1, offset, 1, &page(1, 16, &[b'A' + offset as u8]));
    }
    assert_eq!(cache.get(1, 7, 4).unwrap().bytes, b"HIJK");
    cache.insert(1, 8, 1, &page(1, 16, b"I"));
    cache.file.read_offsets.borrow_mut().clear();
    assert!(cache.get(1, 8, 4).is_none());

    for offset in 0..=MAX_PIECES as u64 {
        cache.insert(2, offset, 1, &page(1, 8, &[b'A' + offset as u8]));
    }
    assert!(cache.get(2, 0, MAX_PIECES as u32 + 1).is_none());
    assert!(cache.get(2, 0, 0).is_none());
    assert!(cache.get(2, 0, MAX_IO as u32 + 1).is_none());
    assert!(cache.file.read_offsets.borrow().is_empty());
    assert_eq!(cache.get(2, 0, MAX_PIECES as u32).unwrap().bytes, b"ABCD");
}

#[test]
fn spec_resident_002_eviction() {
    let mut cache = MemfdPages::new(FakeFile::new(8), 8);
    cache.insert(1, 0, 4, &page(1, 8, b"ABCD"));
    cache.insert(1, 4, 4, &page(1, 8, b"EFGH"));
    assert_eq!(cache.get(1, 0, 8).unwrap().bytes, b"ABCDEFGH");

    cache.insert(2, 0, 4, &page(1, 4, b"IJKL"));
    cache.file.read_offsets.borrow_mut().clear();
    assert!(cache.get(1, 0, 8).is_none());
    assert!(cache.file.read_offsets.borrow().is_empty());
    assert_eq!(cache.get(1, 4, 4).unwrap().bytes, b"EFGH");
    assert_eq!(cache.get(2, 0, 4).unwrap().bytes, b"IJKL");
}

#[test]
fn spec_resident_002_failure() {
    let mut cache = MemfdPages::new(FakeFile::new(8), 8);
    cache.insert(1, 0, 4, &page(1, 8, b"ABCD"));
    cache.insert(1, 4, 4, &page(1, 8, b"EFGH"));
    cache.file.fail_read_at = Some(4);

    assert!(cache.get(1, 0, 8).is_none());
    assert_eq!(*cache.file.read_offsets.borrow(), [0, 4]);

    cache.file.fail_read_at = None;
    cache.file.read_offsets.borrow_mut().clear();
    assert!(cache.get(1, 0, 8).is_none());
    assert!(cache.get(1, 4, 4).is_none());
    assert!(cache.file.read_offsets.borrow().is_empty());
    assert_eq!(cache.get(1, 0, 4).unwrap().bytes, b"ABCD");
}

fn page(generation: u64, file_size: u64, bytes: &[u8]) -> Page {
    Page {
        generation,
        file_size,
        bytes: bytes.to_vec(),
    }
}

struct FakeFile {
    bytes: Vec<u8>,
    fail_reads: bool,
    fail_read_at: Option<usize>,
    read_offsets: RefCell<Vec<usize>>,
    fail_writes: bool,
}

impl FakeFile {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: vec![0; capacity],
            fail_reads: false,
            fail_read_at: None,
            read_offsets: RefCell::default(),
            fail_writes: false,
        }
    }
}

impl PageFile for FakeFile {
    fn read_page(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        let offset = offset as usize;
        self.read_offsets.borrow_mut().push(offset);
        if self.fail_reads || self.fail_read_at == Some(offset) {
            bytes[0] = self.bytes[offset];
            return Err(ErrorKind::UnexpectedEof.into());
        }
        bytes.copy_from_slice(&self.bytes[offset..offset + bytes.len()]);
        Ok(())
    }

    fn write_page(&mut self, bytes: &[u8], offset: u64) -> io::Result<()> {
        let offset = offset as usize;
        if self.fail_writes {
            self.bytes[offset] = bytes[0];
            return Err(ErrorKind::WriteZero.into());
        }
        self.bytes[offset..offset + bytes.len()].copy_from_slice(bytes);
        Ok(())
    }

    fn discard(&mut self) {}
}
