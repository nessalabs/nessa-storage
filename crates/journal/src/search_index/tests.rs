use std::env;
use std::ffi::CString;
use std::fs::{self, File, OpenOptions, Permissions};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::Path;
use std::process::Command;

use nessa_storage_project::{Journal, Pending, Snapshot, Tree};

use super::{FRAME_BYTES, FileJournal, Header, MAX_INDEX_BYTES, MAX_SEARCH_BATCH};

const PROJECT: &str = "fixture";

fn directory() -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
}

fn coordinator(path: &Path) -> io::Result<FileJournal> {
    let journal = FileJournal::open(path, PROJECT)?;
    journal.coordinator_id()?;
    Ok(journal)
}

fn pending() -> Pending {
    Pending {
        base: Snapshot::empty(),
        local: Tree::new(),
        attempt: None,
        sparse_base: None,
    }
}

fn batches(journal: &FileJournal) -> io::Result<Vec<Vec<u8>>> {
    let mut batches = Vec::new();
    journal
        .search_index()
        .unwrap()
        .visit(&mut |batch| batches.push(batch.to_vec()))?;
    Ok(batches)
}

#[test]
fn spec_restore_002_private() -> io::Result<()> {
    let directory = directory()?;
    let path = directory.path().join("journal");
    let journal = FileJournal::open(&path, PROJECT)?;
    assert!(journal.search_index().is_none());
    assert!(!journal.search_path().exists());
    journal.coordinator_id()?;
    let index = journal.search_index().unwrap();
    let sidecar = journal.search_path();
    assert!(batches(&journal)?.is_empty());

    index.append(b"fixture batch")?;
    let metadata = fs::symlink_metadata(&sidecar)?;
    assert!(metadata.is_file());
    assert_eq!(metadata.mode() & 0o777, 0o600);
    assert_eq!(metadata.nlink(), 1);
    assert_eq!(batches(&journal)?, [b"fixture batch".to_vec()]);

    let original = fs::read(&sidecar)?;
    fs::set_permissions(&sidecar, Permissions::from_mode(0o640))?;
    assert!(batches(&journal).is_err());
    assert!(index.append(b"another batch").is_err());
    assert_eq!(fs::read(&sidecar)?, original);
    fs::set_permissions(&sidecar, Permissions::from_mode(0o600))?;

    let alias = directory.path().join("alias");
    fs::hard_link(&sidecar, &alias)?;
    assert!(batches(&journal).is_err());
    assert!(index.append(b"another batch").is_err());
    fs::remove_file(&sidecar)?;
    symlink(&alias, &sidecar)?;
    assert!(batches(&journal).is_err());
    assert!(index.append(b"another batch").is_err());
    assert_eq!(fs::read(&alias)?, original);

    fs::remove_file(&sidecar)?;
    let filename = CString::new(sidecar.as_os_str().as_bytes())?;
    assert_eq!(unsafe { libc::mkfifo(filename.as_ptr(), 0o600) }, 0);
    assert!(batches(&journal).is_err());
    assert!(index.append(b"another batch").is_err());
    Ok(())
}

#[test]
fn spec_restore_002_torn() -> io::Result<()> {
    let directory = directory()?;
    let path = directory.path().join("journal");
    let journal = coordinator(&path)?;
    let index = journal.search_index().unwrap();
    index.append(b"first batch")?;
    index.append(b"second batch")?;
    let sidecar = journal.search_path();
    let original = fs::read(&sidecar)?;
    assert_eq!(
        batches(&journal)?,
        [b"first batch".to_vec(), b"second batch".to_vec()]
    );
    drop(journal);

    let mut file = OpenOptions::new().write(true).open(&sidecar)?;
    file.set_len(original.len() as u64 - 1)?;
    let journal = coordinator(&path)?;
    assert!(batches(&journal).is_err());
    assert!(
        journal
            .search_index()
            .unwrap()
            .append(b"third batch")
            .is_err()
    );
    assert_eq!(fs::read(&sidecar)?, original[..original.len() - 1]);

    file.write_all(&original)?;
    file.seek(SeekFrom::Start(Header::BYTES + size_of::<u32>() as u64))?;
    file.write_all(b"!")?;
    assert!(batches(&journal).is_err());
    assert!(
        journal
            .search_index()
            .unwrap()
            .append(b"third batch")
            .is_err()
    );
    Ok(())
}

#[test]
fn spec_restore_002_identity() -> io::Result<()> {
    let directory = directory()?;
    let first_path = directory.path().join("first");
    let first = coordinator(&first_path)?;
    first.search_index().unwrap().append(b"fixture batch")?;
    let bytes = fs::read(first.search_path())?;
    drop(first);
    assert_eq!(
        batches(&coordinator(&first_path)?)?,
        [b"fixture batch".to_vec()]
    );

    let second = coordinator(&directory.path().join("second"))?;
    let sidecar = second.search_path();
    let mut file = second.open_index_at(libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL)?;
    file.write_all(&bytes)?;
    assert!(batches(&second).is_err());
    assert!(
        second
            .search_index()
            .unwrap()
            .append(b"second batch")
            .is_err()
    );
    assert_eq!(fs::read(&sidecar)?, bytes);

    fs::remove_file(second.lock_path.join(super::IDENTITY_FILE))?;
    assert!(batches(&second).is_err());
    assert!(
        second
            .search_index()
            .unwrap()
            .append(b"second batch")
            .is_err()
    );
    assert_eq!(fs::read(&sidecar)?, bytes);
    Ok(())
}

#[test]
fn spec_restore_002_limit() -> io::Result<()> {
    let directory = directory()?;
    let journal = coordinator(&directory.path().join("journal"))?;
    let index = journal.search_index().unwrap();
    let sidecar = journal.search_path();
    let oversize = vec![0; MAX_SEARCH_BATCH + 1];
    assert!(index.append(&oversize).is_err());
    assert!(!sidecar.exists());

    let blocks = (MAX_INDEX_BYTES - Header::BYTES) / (FRAME_BYTES + MAX_SEARCH_BATCH as u64);
    for _ in 0..blocks {
        index.append(&oversize[..MAX_SEARCH_BATCH])?;
    }
    assert!(fs::metadata(&sidecar)?.len() <= MAX_INDEX_BYTES);
    let full = fs::metadata(&sidecar)?.len();
    assert!(full + FRAME_BYTES + MAX_SEARCH_BATCH as u64 > MAX_INDEX_BYTES);
    let batch = vec![1; MAX_SEARCH_BATCH];
    index.append(&batch)?;
    assert_eq!(batches(&journal)?, [batch]);
    assert_eq!(
        fs::metadata(&sidecar)?.len(),
        Header::BYTES + FRAME_BYTES + MAX_SEARCH_BATCH as u64
    );

    let file = File::options().write(true).open(&sidecar)?;
    file.set_len(MAX_INDEX_BYTES + 1)?;
    assert!(batches(&journal).is_err());
    assert!(index.append(b"fixture batch").is_err());
    assert_eq!(file.metadata()?.len(), MAX_INDEX_BYTES + 1);
    Ok(())
}

#[test]
fn spec_restore_002_failure() -> io::Result<()> {
    let directory = directory()?;
    let path = directory.path().join("journal");
    let journal = coordinator(&path)?;
    let index = journal.search_index().unwrap();
    let sidecar = journal.search_path();
    index.append(b"fixture batch")?;

    {
        let _current = journal.current()?;
        index.append(b"independent batch")?;
    }
    let displaced = directory.path().join("displaced");
    let mut attempts = 0;
    assert!(
        index
            .visit(&mut |_| {
                if attempts == 0 {
                    fs::rename(&sidecar, &displaced).unwrap();
                    fs::write(&sidecar, b"unrelated").unwrap();
                }
                attempts += 1;
            })
            .is_err()
    );

    assert!(index.append(b"another batch").is_err());
    assert_eq!(fs::read(&sidecar)?, b"unrelated");
    let pending = pending();
    {
        let _cache = journal.search.verified()?;
        journal.save(&pending)?;
    }
    drop(journal);
    let recovered = coordinator(&path)?;
    assert_eq!(recovered.load()?, Some(pending));
    assert_eq!(fs::read(sidecar)?, b"unrelated");
    Ok(())
}

#[test]
fn search_index_declines_writes_beyond_process_file_limit() -> io::Result<()> {
    const CHILD: &str = "NESSA_STORAGE_SEARCH_INDEX_LIMIT_TEST";
    const TEST: &str =
        "search_index::tests::search_index_declines_writes_beyond_process_file_limit";
    if env::var_os(CHILD).is_none() {
        let child = Command::new(env::current_exe()?)
            .args(["--exact", TEST])
            .env(CHILD, "1")
            .output()?;
        let output = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && output.contains(TEST),
            "{}\n{}\n{}",
            child.status,
            output,
            String::from_utf8_lossy(&child.stderr)
        );
        return Ok(());
    }

    let directory = directory()?;
    let journal = coordinator(&directory.path().join("journal"))?;
    let path = journal.search_path();
    let index = journal.search_index().unwrap();
    let hard_limit = super::file_size_limits()?.rlim_max;
    let set_limit = |size: u64| {
        let limit = libc::rlimit {
            rlim_cur: size as libc::rlim_t,
            rlim_max: hard_limit,
        };
        if unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &raw const limit) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    };
    let batch = b"fixture batch";
    let end = Header::BYTES + FRAME_BYTES + batch.len() as u64;

    for limit in [Header::BYTES - 1, end - 1] {
        set_limit(limit)?;
        assert_eq!(
            index.append(batch).unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert!(!path.exists());
    }

    set_limit(end)?;
    index.append(batch)?;
    let original = fs::read(&path)?;
    assert_eq!(
        index.append(batch).unwrap_err().kind(),
        io::ErrorKind::FileTooLarge
    );
    assert_eq!(fs::read(&path)?, original);
    assert_eq!(batches(&journal)?, [batch.to_vec()]);

    set_limit(MAX_INDEX_BYTES)?;
    let block = vec![0; MAX_SEARCH_BATCH];
    let block_bytes = FRAME_BYTES + block.len() as u64;
    for _ in 0..(MAX_INDEX_BYTES - end) / block_bytes {
        index.append(&block)?;
    }
    let full = fs::metadata(&path)?;
    assert!(full.len() + block_bytes > MAX_INDEX_BYTES);
    set_limit(Header::BYTES + block_bytes - 1)?;
    assert_eq!(
        index.append(&block).unwrap_err().kind(),
        io::ErrorKind::FileTooLarge
    );
    assert!(super::same_record(&full, &fs::metadata(&path)?));

    set_limit(Header::BYTES + block_bytes)?;
    index.append(&block)?;
    assert_eq!(batches(&journal)?, [block]);
    Ok(())
}
