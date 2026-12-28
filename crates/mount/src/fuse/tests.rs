use std::sync::atomic::{AtomicUsize, Ordering};

use nessa_storage_core::RangeSource;

use super::*;

const SIZE: u64 = 5 * 1024 * 1024 * 1024 + 3;
const DISTANT_OFFSET: u64 = 4 * 1024 * 1024 * 1024 + 17;

#[derive(Default)]
struct SyntheticSource {
    reads: AtomicUsize,
}

impl RangeSource for SyntheticSource {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        assert!(end - start <= 1024 * 1024);
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok((start..end).map(byte_at).collect())
    }
}

fn byte_at(offset: u64) -> u8 {
    (offset % 251) as u8
}

fn fixture() -> (SingleFile, Arc<SyntheticSource>) {
    let source = Arc::new(SyntheticSource::default());
    let reader = Arc::new(Reader::new(source.clone(), SIZE, 4096, 256 * 1024).unwrap());
    (SingleFile::new(reader, "video.mp4"), source)
}

#[test]
fn validates_posix_filename_by_byte_length() {
    for name in ["", ".", "..", "/video.mp4", "a/b", "a\0b"] {
        assert!(validate_filename(name).is_err(), "{name:?}");
    }
    assert!(validate_filename(&"é".repeat(128)).is_err());
    for name in ["video.mp4", "back\\slash", ".hidden", &"a".repeat(255)] {
        validate_filename(name).unwrap();
    }
}

#[test]
fn rejects_nonempty_missing_file_and_symlink_mountpoints() {
    let temp = tempfile::tempdir().unwrap();
    let mountpoint = temp.path().join("mount");
    assert_eq!(
        empty_directory(&mountpoint).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    fs::create_dir(&mountpoint).unwrap();
    assert_eq!(
        empty_directory(&mountpoint).unwrap(),
        mountpoint.canonicalize().unwrap()
    );
    let symlink = temp.path().join("alias");
    std::os::unix::fs::symlink(&mountpoint, &symlink).unwrap();
    assert!(empty_directory(&symlink).is_err());
    assert!(empty_directory(&symlink.join(".")).is_err());

    let file = mountpoint.join(".existing");
    fs::write(&file, b"keep").unwrap();
    assert!(empty_directory(&file).is_err());

    let (filesystem, source) = fixture();
    assert_eq!(
        crate::mount(filesystem.reader, &filesystem.name, &mountpoint)
            .unwrap_err()
            .kind(),
        io::ErrorKind::DirectoryNotEmpty
    );
    assert_eq!(fs::read(&file).unwrap(), b"keep");
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);
}

#[test]
fn config_is_read_only_and_uses_supported_worker_count() {
    let config = config();
    assert!(config.mount_options.contains(&MountOption::RO));
    assert_eq!(config.acl, fuser::SessionACL::Owner);
    let workers = if cfg!(target_os = "linux") { 4 } else { 1 };
    assert_eq!(config.n_threads.unwrap_or(1), workers);
}

#[test]
fn maps_sparse_reads_and_clamps_eof() {
    let (filesystem, source) = fixture();
    assert_eq!(filesystem.attr(FILE).unwrap().size, SIZE);
    assert_eq!(filesystem.attr(FILE).unwrap().perm, 0o400);
    assert!(filesystem.read_file(FILE, u64::MAX, 32).unwrap().is_empty());
    assert!(filesystem.read_file(FILE, 0, 0).unwrap().is_empty());
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);

    assert_eq!(
        filesystem.read_file(FILE, DISTANT_OFFSET, 2).unwrap(),
        [byte_at(DISTANT_OFFSET), byte_at(DISTANT_OFFSET + 1)]
    );
    assert_eq!(
        filesystem.read_file(FILE, SIZE - 1, 4096).unwrap(),
        [byte_at(SIZE - 1)]
    );
    assert_eq!(source.reads.load(Ordering::Relaxed), 2);
    assert_eq!(
        filesystem.read_file(INodeNo::ROOT, 0, 1).unwrap_err(),
        Errno::EISDIR
    );
    assert_eq!(
        filesystem.read_file(INodeNo(3), 0, 1).unwrap_err(),
        Errno::ENOENT
    );
}

#[test]
fn propagates_upstream_read_error() {
    struct Unavailable;

    impl RangeSource for Unavailable {
        fn read_range(&self, _: u64, _: u64) -> io::Result<Vec<u8>> {
            Err(io::Error::new(io::ErrorKind::TimedOut, "remote timeout"))
        }
    }

    let reader = Arc::new(Reader::new(Arc::new(Unavailable), SIZE, 4096, 0).unwrap());
    let filesystem = SingleFile::new(reader, "object");
    assert_eq!(
        filesystem.read_file(FILE, 0, 1).unwrap_err(),
        Errno::ETIMEDOUT
    );
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires /dev/fuse and permission to mount"]
fn linux_kernel_exposes_seekable_read_only_file() {
    use std::io::{Read, Seek, SeekFrom};

    let temp = tempfile::tempdir().unwrap();
    let (filesystem, source) = fixture();
    let mount = fuser::spawn_mount(filesystem, temp.path(), &config()).unwrap();

    let entries: Vec<_> = fs::read_dir(temp.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(entries, ["video.mp4"]);
    let path = temp.path().join("video.mp4");
    assert_eq!(fs::metadata(&path).unwrap().len(), SIZE);
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);

    let mut file = fs::File::open(&path).unwrap();
    file.seek(SeekFrom::Start(DISTANT_OFFSET)).unwrap();
    let mut bytes = [0; 32];
    file.read_exact(&mut bytes).unwrap();
    assert_eq!(
        bytes,
        std::array::from_fn(|index| byte_at(DISTANT_OFFSET + index as u64))
    );
    file.seek(SeekFrom::End(-2)).unwrap();
    let mut tail = Vec::new();
    file.read_to_end(&mut tail).unwrap();
    assert_eq!(tail, [byte_at(SIZE - 2), byte_at(SIZE - 1)]);
    assert!(source.reads.load(Ordering::Relaxed) < 64);
    assert_eq!(
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EROFS)
    );
    assert_eq!(
        fs::File::create(temp.path().join("unexpected"))
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EROFS)
    );
    drop(file);
    mount.umount_and_join().unwrap();
}
