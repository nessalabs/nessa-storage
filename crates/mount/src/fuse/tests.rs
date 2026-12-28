use std::sync::atomic::{AtomicUsize, Ordering};

use nessa_storage_reader::RangeSource;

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

fn fixture() -> (Arc<Reader>, Arc<SyntheticSource>) {
    let source = Arc::new(SyntheticSource::default());
    let reader = Arc::new(Reader::new(source.clone(), SIZE, 4096, 256 * 1024).unwrap());
    (reader, source)
}

const REQUESTED: &str = "mount";
const CANONICAL: &str = "/canonical/mount";
const ATTRIBUTES: Attributes = Attributes {
    now: SystemTime::UNIX_EPOCH,
    uid: 1001,
    gid: 1002,
};

enum Target {
    Missing,
    File,
    Symlink,
    Nonempty,
    Empty,
}

struct FakeHost {
    target: Target,
    calls: Vec<&'static str>,
    session: Option<(SingleFile, Config)>,
}

impl FakeHost {
    fn new(target: Target) -> Self {
        Self {
            target,
            calls: Vec::new(),
            session: None,
        }
    }
}

impl MountHost for FakeHost {
    fn is_directory(&mut self, path: &Path) -> io::Result<bool> {
        assert_eq!(path.as_os_str(), REQUESTED);
        self.calls.push("is_directory");
        match self.target {
            Target::Missing => Err(io::ErrorKind::NotFound.into()),
            Target::File | Target::Symlink => Ok(false),
            Target::Nonempty | Target::Empty => Ok(true),
        }
    }

    fn canonicalize(&mut self, path: &Path) -> io::Result<PathBuf> {
        assert_eq!(path, Path::new(REQUESTED));
        self.calls.push("canonicalize");
        Ok(PathBuf::from(CANONICAL))
    }

    fn is_empty(&mut self, path: &Path) -> io::Result<bool> {
        assert_eq!(path, Path::new(CANONICAL));
        self.calls.push("is_empty");
        Ok(matches!(self.target, Target::Empty))
    }

    fn attributes(&mut self) -> Attributes {
        self.calls.push("attributes");
        ATTRIBUTES
    }

    fn serve(&mut self, path: &Path, filesystem: SingleFile, config: &Config) -> io::Result<()> {
        assert_eq!(path, Path::new(CANONICAL));
        self.calls.push("serve");
        assert!(self.session.replace((filesystem, config.clone())).is_none());
        Ok(())
    }
}

fn fake_mount(reader: Arc<Reader>) -> (SingleFile, Config) {
    let mut host = FakeHost::new(Target::Empty);
    mount_with(&mut host, reader, "video.mp4", Path::new(REQUESTED)).unwrap();
    assert_eq!(
        host.calls,
        [
            "is_directory",
            "canonicalize",
            "is_empty",
            "attributes",
            "serve"
        ]
    );
    host.session.unwrap()
}

#[test]
fn spec_read_005_target_rejected() {
    use io::ErrorKind;

    let (reader, source) = fixture();
    for (target, path, expected, calls) in [
        (
            Target::Missing,
            REQUESTED,
            ErrorKind::NotFound,
            &["is_directory"][..],
        ),
        (
            Target::File,
            REQUESTED,
            ErrorKind::InvalidInput,
            &["is_directory"][..],
        ),
        (
            Target::Symlink,
            "mount/.",
            ErrorKind::InvalidInput,
            &["is_directory"][..],
        ),
        (
            Target::Nonempty,
            REQUESTED,
            ErrorKind::DirectoryNotEmpty,
            &["is_directory", "canonicalize", "is_empty"][..],
        ),
    ] {
        let mut host = FakeHost::new(target);
        let error =
            mount_with(&mut host, reader.clone(), "video.mp4", Path::new(path)).unwrap_err();
        assert_eq!(error.kind(), expected);
        assert_eq!(host.calls, calls);
        assert!(host.session.is_none());
    }

    let mut host = FakeHost::new(Target::Empty);
    let error = mount_with(&mut host, reader, "..", Path::new(REQUESTED)).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidInput);
    assert!(host.calls.is_empty());
    assert!(host.session.is_none());
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);
}

#[test]
fn spec_read_005_sparse_seek() {
    let (reader, source) = fixture();
    let (filesystem, _) = fake_mount(reader);
    assert_eq!(filesystem.attr(FILE).unwrap().size, SIZE);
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
fn spec_read_005_upstream_failure() {
    struct Unavailable;

    impl RangeSource for Unavailable {
        fn read_range(&self, _: u64, _: u64) -> io::Result<Vec<u8>> {
            Err(io::Error::new(io::ErrorKind::TimedOut, "remote timeout"))
        }
    }

    let reader = Arc::new(Reader::new(Arc::new(Unavailable), SIZE, 4096, 0).unwrap());
    let (filesystem, _) = fake_mount(reader);
    assert_eq!(
        filesystem.read_file(FILE, DISTANT_OFFSET, 1).unwrap_err(),
        Errno::ETIMEDOUT
    );
}

#[test]
fn spec_read_005_read_only() {
    let (reader, source) = fixture();
    let (filesystem, config) = fake_mount(reader);
    assert!(config.mount_options.contains(&MountOption::RO));
    assert_eq!(config.acl, fuser::SessionACL::Owner);
    let workers = if cfg!(target_os = "linux") { 4 } else { 1 };
    assert_eq!(config.n_threads.unwrap_or(1), workers);

    let entries = filesystem.dir_entries(INodeNo::ROOT).unwrap();
    assert_eq!(entries.map(|(_, _, name)| name), [".", "..", "video.mp4"]);
    let attr = filesystem
        .lookup_entry(INodeNo::ROOT, OsStr::new("video.mp4"))
        .unwrap();
    assert_eq!(attr.ino, FILE);
    assert_eq!(attr.kind, FileType::RegularFile);
    assert_eq!(
        (attr.uid, attr.gid, attr.mtime, attr.perm),
        (ATTRIBUTES.uid, ATTRIBUTES.gid, ATTRIBUTES.now, 0o400)
    );
    assert_eq!(
        filesystem
            .lookup_entry(INodeNo::ROOT, OsStr::new("missing"))
            .unwrap_err(),
        Errno::ENOENT
    );
    filesystem
        .open_file(FILE, OpenFlags(libc::O_RDONLY))
        .unwrap();
    for flags in [libc::O_WRONLY, libc::O_RDWR, libc::O_RDONLY | libc::O_TRUNC] {
        assert_eq!(
            filesystem.open_file(FILE, OpenFlags(flags)),
            Err(Errno::EROFS)
        );
    }
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires /dev/fuse and permission to mount"]
fn linux_kernel_exposes_seekable_read_only_file() {
    use std::fs;
    use std::io::{Read, Seek, SeekFrom};

    let temp = tempfile::tempdir().unwrap();
    let (reader, source) = fixture();
    let filesystem = SingleFile::new(reader, "video.mp4", native::Native.attributes());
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
