use std::fs;
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt, symlink};
use std::sync::Arc;

use nessa_storage_project::local_blob;
use nessa_storage_project::{Entry, Journal, Pending, Publish, Snapshot, Span, Store, Workspace};

use super::FileJournal;

const PROJECT: &str = "s3://projects/first";
const AUTHOR: &str = "alice";

struct UnavailablePublisher;

impl Store for UnavailablePublisher {
    fn latest(&self) -> io::Result<Snapshot> {
        Ok(Snapshot::empty())
    }

    fn revision(&self, _revision: u64) -> io::Result<Option<Snapshot>> {
        Ok(None)
    }

    fn publish(&self, _candidate: &Snapshot) -> io::Result<Publish> {
        Err(io::Error::from(io::ErrorKind::TimedOut))
    }

    fn read(&self, _span: Span) -> io::Result<Arc<[u8]>> {
        Err(io::Error::from(io::ErrorKind::NotFound))
    }
}

fn private_dir() -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
}

fn entry() -> Entry {
    Entry::File {
        blob: local_blob(b"save before network failure".to_vec()),
        executable: true,
    }
}

fn pending() -> Pending {
    Pending {
        base: Snapshot::empty(),
        local: [("file.txt".to_owned(), entry())].into(),
        attempt: None,
    }
}

#[test]
fn spec_project_006_restart() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let store = Arc::new(UnavailablePublisher);
    let journal = Arc::new(FileJournal::open(&path, PROJECT)?);
    let workspace = Workspace::open(store.clone(), journal.clone(), AUTHOR.to_owned())?;
    workspace.edit(|tree| {
        tree.insert("file.txt".to_owned(), entry());
        Ok(())
    })?;
    assert!(workspace.sync().is_err());
    drop(workspace);
    drop(journal);

    let journal = Arc::new(FileJournal::open(&path, PROJECT)?);
    let workspace = Workspace::open(store, journal, AUTHOR.to_owned())?;
    assert!(workspace.dirty());
    assert_eq!(workspace.revision(), 0);
    assert_eq!(*workspace.tree(), pending().local);
    let tree = workspace.tree();
    let Entry::File { blob, .. } = &tree["file.txt"] else {
        panic!("pending save should recover a file");
    };
    assert_eq!(&*workspace.read(blob)?, b"save before network failure");
    Ok(())
}

#[test]
fn spec_project_006_wrong_project() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    journal.save(&pending())?;
    drop(journal);

    let original = fs::read(&path)?;
    assert_eq!(
        FileJournal::open(&path, "s3://projects/second")
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path)?, original);
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(pending()));
    Ok(())
}

#[test]
fn excludes_a_second_writer_and_installs_private_records() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(
        FileJournal::open(&path, PROJECT).err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(journal.load()?, None);
    journal.save(&pending())?;
    assert_eq!(fs::metadata(&path)?.mode() & 0o777, 0o600);
    assert_eq!(
        fs::metadata(dir.path().join("work.pending.lock"))?.mode() & 0o777,
        0o700
    );
    let mut updated = pending();
    updated.local.insert("second.txt".to_owned(), entry());
    journal.save(&updated)?;
    assert_eq!(journal.load()?, Some(updated));
    journal.clear()?;
    journal.clear()?;
    assert!(!path.exists());

    drop(journal);
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, None);
    Ok(())
}

#[test]
fn refuses_a_group_writable_parent() -> io::Result<()> {
    let dir = private_dir()?;
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o770))?;
    let error = FileJournal::open(&dir.path().join("work.pending"), PROJECT)
        .err()
        .expect("group-writable journal parent should be rejected");
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}

#[test]
fn protects_unrelated_files_and_links() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let unrelated = dir.path().join("unrelated");
    fs::write(&unrelated, b"preserve these bytes")?;
    fs::set_permissions(&unrelated, fs::Permissions::from_mode(0o600))?;

    symlink(&unrelated, &path)?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    fs::remove_file(&path)?;
    fs::hard_link(&unrelated, &path)?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    fs::remove_file(&path)?;

    let journal = FileJournal::open(&path, PROJECT)?;
    journal.save(&pending())?;
    fs::rename(&unrelated, &path)?;
    assert!(journal.save(&pending()).is_err());
    assert!(journal.clear().is_err());
    assert_eq!(fs::read(&path)?, b"preserve these bytes");
    drop(journal);
    assert!(FileJournal::open(&path, PROJECT).is_err());
    assert_eq!(fs::read(&path)?, b"preserve these bytes");
    Ok(())
}

#[test]
fn protects_a_record_changed_in_place() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    journal.save(&pending())?;
    fs::write(&path, b"new contents")?;
    assert!(journal.save(&pending()).is_err());
    assert!(journal.clear().is_err());
    assert_eq!(fs::read(&path)?, b"new contents");
    Ok(())
}

#[test]
fn journal_and_lock_must_stay_outside_the_mount() -> io::Result<()> {
    let dir = private_dir()?;
    let mount = dir.path().join("work.pending.lock");
    let alias = dir.path().join("alias");
    let nested_mount = mount.join("hello");
    let outside = dir.path().join("outside");
    let mut private_directory = fs::DirBuilder::new();
    private_directory.mode(0o700);
    private_directory.create(&mount)?;
    private_directory.create(&nested_mount)?;
    private_directory.create(&outside)?;
    symlink(&mount, &alias)?;

    for (path, excluded) in [
        (mount.join("inner.pending"), &mount),
        (alias.join("inner.pending"), &mount),
        (dir.path().join("work.pending"), &mount),
        (dir.path().join("work.pending"), &nested_mount),
    ] {
        assert_eq!(
            FileJournal::open_outside(&path, PROJECT, excluded)
                .err()
                .expect("journal overlaps the excluded mount")
                .kind(),
            io::ErrorKind::InvalidInput,
        );
    }
    assert_eq!(fs::read_dir(&mount)?.count(), 1);
    assert_eq!(fs::read_dir(&nested_mount)?.count(), 0);
    assert!(!dir.path().join("work.pending").exists());

    let path = outside.join("work.pending");
    let journal = FileJournal::open_outside(&path, PROJECT, &mount)?;
    journal.save(&pending())?;
    assert_eq!(journal.load()?, Some(pending()));
    Ok(())
}

#[test]
fn journal_path_must_end_in_a_file_name() -> io::Result<()> {
    let dir = private_dir()?;
    for name in ["work.pending/", "work.pending/.", "."] {
        let path = dir.path().join(name);
        assert_eq!(
            FileJournal::open(&path, PROJECT)
                .err()
                .expect("journal path must end in a file name")
                .kind(),
            io::ErrorKind::InvalidInput,
        );
    }
    assert_eq!(fs::read_dir(dir.path())?.count(), 0);
    Ok(())
}

#[test]
fn a_save_with_uncertain_durability_requires_reopening() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let prior = pending();
    journal.save(&prior)?;

    let mut updated = prior.clone();
    updated.local.insert("second.txt".to_owned(), entry());
    let error = journal
        .save_with_sync(&updated, |_| Err(io::Error::from(io::ErrorKind::TimedOut)))
        .expect_err("save must surface the directory sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(journal.save(&prior).is_err());
    assert!(journal.clear().is_err());
    drop(journal);

    let reopened = FileJournal::open(&path, PROJECT)?;
    assert_eq!(reopened.load()?, Some(updated));
    reopened.clear()?;
    Ok(())
}

#[test]
fn a_clear_with_uncertain_durability_requires_reopening() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    journal.save(&pending())?;

    let error = journal
        .clear_with_sync(|_| Err(io::Error::from(io::ErrorKind::TimedOut)))
        .expect_err("clear must surface the directory sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(journal.save(&pending()).is_err());
    assert!(journal.clear().is_err());
    assert!(!path.exists());
    drop(journal);

    let reopened = FileJournal::open(&path, PROJECT)?;
    assert_eq!(reopened.load()?, None);
    reopened.save(&pending())?;
    Ok(())
}
