use super::*;
use crate::project::link::page_cache;

#[test]
fn spec_pages_002_bounds() {
    let mut cache = MemfdPages::new_memfd(1);
    assert!(cache.file.file.is_none());

    for ino in 0..=MAX_ENTRIES as u64 {
        cache.insert(ino, 0, 1, &page(1, 1, &[42]));
    }

    assert_eq!(cache.entries.len(), MAX_ENTRIES);
    assert_eq!(cache.fifo.len(), MAX_ENTRIES);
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
    assert_eq!(cache.cursor, 0);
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
    fail_writes: bool,
}

impl FakeFile {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: vec![0; capacity],
            fail_reads: false,
            fail_writes: false,
        }
    }
}

impl PageFile for FakeFile {
    fn read_page(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        let offset = offset as usize;
        if self.fail_reads {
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
