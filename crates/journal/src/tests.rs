use std::cell::Cell;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt, symlink};
use std::sync::Arc;

use nessa_storage_project::{
    Entry, Journal, Pending, Publish, Snapshot, Span, Store, Tree, Workspace, local_blob,
};

use nessa_storage_records::encode_pending;

use super::FileJournal;
use super::coordinator_identity::{IDENTITY_FILE, STAGING_FILE};
use super::log::{HEADER_BYTES, MAGIC, MAX_DELTA_BYTES, MAX_DELTAS};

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
        sparse_base: None,
    }
}

struct UncertainAppend(FileJournal);

impl Journal for UncertainAppend {
    fn load(&self) -> io::Result<Option<Pending>> {
        self.0.load()
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        self.0.save_with_sync(
            pending,
            |_| Err(io::Error::from(io::ErrorKind::TimedOut)),
            |_| panic!("the later group must append to the existing journal"),
        )
    }

    fn clear(&self) -> io::Result<()> {
        self.0.clear()
    }
}

fn open_workspace(journal: impl Journal + 'static) -> io::Result<Workspace> {
    Workspace::open(
        Arc::new(UnavailablePublisher),
        Arc::new(journal),
        AUTHOR.to_owned(),
    )
}

fn grouped_files(files: [(&str, &[u8]); 2]) -> [(Tree, Tree); 2] {
    files.map(|(path, data)| {
        let file = Entry::File {
            blob: local_blob(data.to_vec()),
            executable: false,
        };
        (Tree::new(), [(path.to_owned(), file)].into())
    })
}

fn assert_group_staged(workspace: &Workspace, edits: &[(Tree, Tree)]) -> io::Result<()> {
    let outcomes = workspace.stage_group(edits)?;
    assert_eq!(outcomes.len(), edits.len());
    for outcome in outcomes {
        assert!(outcome?.is_empty());
    }
    Ok(())
}

#[test]
fn spec_group_003_restart() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let files = [
        ("first.txt", b"first".as_slice()),
        ("second.txt", b"second"),
    ];
    let workspace = open_workspace(FileJournal::open(&path, PROJECT)?)?;
    assert_group_staged(&workspace, &grouped_files(files))?;
    assert!(fs::read(&path)?.starts_with(MAGIC));
    drop(workspace);

    let recovered = open_workspace(FileJournal::open(&path, PROJECT)?)?;
    assert!(recovered.dirty());
    assert_eq!(recovered.revision(), 0);
    let tree = recovered.tree()?;
    assert_eq!(tree.len(), files.len());
    for (path, expected) in files {
        let Entry::File { blob, .. } = &tree[path] else {
            panic!("group should recover {path} as a file");
        };
        assert_eq!(&*recovered.read(blob)?, expected);
    }
    Ok(())
}

#[test]
fn spec_group_003_interrupted() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let workspace = open_workspace(FileJournal::open(&path, PROJECT)?)?;
    let first = grouped_files([("first.txt", b"one"), ("second.txt", b"two")]);
    let second = grouped_files([("third.txt", b"three"), ("fourth.txt", b"four")]);
    assert_group_staged(&workspace, &first)?;
    let checkpoint = fs::read(&path)?;
    assert_group_staged(&workspace, &second)?;
    let prefix = fs::read(&path)?;
    assert!(prefix.starts_with(&checkpoint));
    assert!(prefix.len() > checkpoint.len());
    let acknowledged: Tree = first
        .into_iter()
        .chain(second)
        .flat_map(|(_, tree)| tree)
        .collect();
    assert_eq!(*workspace.tree()?, acknowledged);
    drop(workspace);

    let later = grouped_files([("fifth.txt", b"five"), ("sixth.txt", b"six")]);
    let workspace = open_workspace(UncertainAppend(FileJournal::open(&path, PROJECT)?))?;
    assert_eq!(
        workspace.stage_group(&later).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(*workspace.tree()?, acknowledged);
    let complete = fs::read(&path)?;
    assert_eq!(
        workspace.stage_group(&later).unwrap_err().kind(),
        io::ErrorKind::Other
    );
    assert_eq!(*workspace.tree()?, acknowledged);
    assert_eq!(fs::read(&path)?, complete);
    assert!(complete.starts_with(&prefix));
    assert!(complete.len() > prefix.len() + HEADER_BYTES);
    drop(workspace);

    let mut corrupt = complete.clone();
    corrupt[prefix.len() + HEADER_BYTES] ^= 1;
    fs::write(&path, &corrupt)?;
    assert_eq!(
        FileJournal::open(&path, PROJECT).err().unwrap().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path)?, corrupt);

    let mut updated = acknowledged.clone();
    updated.extend(later.iter().flat_map(|(_, tree)| tree.clone()));
    for end in [prefix.len() + 1, complete.len() - 1, complete.len()] {
        fs::write(&path, &complete[..end])?;
        let recovered = open_workspace(FileJournal::open(&path, PROJECT)?)?;
        if end == complete.len() {
            assert_eq!(*recovered.tree()?, updated);
        } else {
            assert_eq!(*recovered.tree()?, acknowledged, "cut at byte {end}");
            assert_eq!(fs::read(&path)?, prefix);
        }
        assert_group_staged(&recovered, &later)?;
        assert_eq!(*recovered.tree()?, updated);
        assert_eq!(fs::read(&path)?, complete);
    }
    Ok(())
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
    assert_eq!(*workspace.tree()?, pending().local);
    let tree = workspace.tree()?;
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
    let updated = pending();
    let error = journal
        .save_with_sync(
            &updated,
            |_| panic!("initial save must not append"),
            |_| Err(io::Error::from(io::ErrorKind::TimedOut)),
        )
        .expect_err("save must surface the directory sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(journal.save(&updated).is_err());
    assert!(journal.clear().is_err());
    drop(journal);

    let checkpoint = fs::metadata(&path)?;
    let error = FileJournal::open_with_sync(
        &path,
        PROJECT,
        None,
        |_| Err(io::Error::from(io::ErrorKind::TimedOut)),
        |_| panic!("the parent sync must follow a successful file sync"),
    )
    .err()
    .expect("reopening must surface the file sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);

    let file_synced = Cell::new(false);
    let error = FileJournal::open_with_sync(
        &path,
        PROJECT,
        None,
        |file| {
            assert_eq!(file.metadata()?.ino(), checkpoint.ino());
            file.sync_all()?;
            file_synced.set(true);
            Ok(())
        },
        |parent| {
            assert!(file_synced.get());
            assert_eq!(parent.metadata()?.ino(), fs::metadata(dir.path())?.ino());
            Err(io::Error::from(io::ErrorKind::TimedOut))
        },
    )
    .err()
    .expect("reopening must surface the parent sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);

    let reopened = FileJournal::open(&path, PROJECT)?;
    assert_eq!(reopened.load()?, Some(updated.clone()));
    let mut appended = updated;
    appended
        .local
        .insert("appended".to_owned(), Entry::Directory);
    reopened.save(&appended)?;
    assert_eq!(fs::metadata(&path)?.ino(), checkpoint.ino());
    drop(reopened);
    let reopened = FileJournal::open(&path, PROJECT)?;
    assert_eq!(reopened.load()?, Some(appended));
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

    let error = FileJournal::open_with_sync(
        &path,
        PROJECT,
        None,
        |_| panic!("there is no journal file to sync"),
        |_| Err(io::Error::from(io::ErrorKind::TimedOut)),
    )
    .err()
    .expect("reopening after clear must surface the parent sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);

    let reopened = FileJournal::open(&path, PROJECT)?;
    assert_eq!(reopened.load()?, None);
    reopened.save(&pending())?;
    Ok(())
}

#[test]
fn spec_chunk_006_restart() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let initial = pending();
    let legacy = encode_pending(PROJECT, &initial)?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true).mode(0o600);
    options.open(&path)?.write_all(&legacy)?;

    let journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(journal.load()?, Some(initial.clone()));
    assert_eq!(fs::read(&path)?, legacy);

    let mut updated = initial.clone();
    updated.local.insert("added.txt".to_owned(), entry());
    journal.save(&updated)?;
    let checkpoint = fs::read(&path)?;
    let metadata = fs::metadata(&path)?;
    assert!(checkpoint.starts_with(MAGIC));

    updated.local.remove("file.txt");
    journal.save(&updated)?;
    let appended = fs::read(&path)?;
    assert!(appended.starts_with(&checkpoint));
    assert!(appended.len() > checkpoint.len());
    assert_eq!(fs::metadata(&path)?.ino(), metadata.ino());
    assert_eq!(fs::metadata(&path)?.mode() & 0o777, 0o600);
    drop(journal);

    let journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(journal.load()?, Some(updated));
    journal.clear()?;
    assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}

#[test]
fn reads_legacy_payload_starting_with_log_magic() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let mut prior = pending();
    prior.local.insert(
        "file.txt".to_owned(),
        Entry::File {
            blob: local_blob([MAGIC.as_slice(), b"legacy content"].concat()),
            executable: false,
        },
    );
    let bytes = encode_pending(PROJECT, &prior)?;
    assert!(bytes.starts_with(MAGIC));
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?
        .write_all(&bytes)?;
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(prior));
    assert_eq!(fs::read(&path)?, bytes);
    Ok(())
}

#[test]
fn spec_chunk_006_torn_tail() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let initial = pending();
    let mut accepted = initial.clone();
    accepted
        .local
        .insert("accepted".to_owned(), Entry::Directory);
    let mut updated = accepted.clone();
    updated
        .local
        .insert("unacknowledged".to_owned(), Entry::Directory);
    journal.save(&initial)?;
    journal.save(&accepted)?;
    let prefix = fs::read(&path)?;
    journal.save(&updated)?;
    let complete = fs::read(&path)?;
    drop(journal);

    for end in prefix.len() + 1..complete.len() {
        fs::write(&path, &complete[..end])?;
        let journal = FileJournal::open(&path, PROJECT)?;
        assert_eq!(journal.load()?, Some(accepted.clone()), "cut at byte {end}");
        assert_eq!(fs::read(&path)?, prefix);
        journal.save(&updated)?;
        assert_eq!(fs::read(&path)?, complete);
    }
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(updated));
    Ok(())
}

#[test]
fn spec_chunk_006_corrupt() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let mut pending = pending();
    journal.save(&pending)?;
    let checkpoint_end = fs::metadata(&path)?.len() as usize;
    pending.local.insert("second".to_owned(), Entry::Directory);
    journal.save(&pending)?;
    let second_end = fs::metadata(&path)?.len() as usize;
    pending.local.insert("third".to_owned(), Entry::Directory);
    journal.save(&pending)?;
    let complete = fs::read(&path)?;
    drop(journal);

    let mut corrupt = Vec::new();
    for index in [
        0,
        MAGIC.len() + HEADER_BYTES,
        checkpoint_end + 8,
        second_end + 41,
        second_end + HEADER_BYTES,
        complete.len() - 1,
    ] {
        let mut bytes = complete.clone();
        bytes[index] ^= 1;
        corrupt.push(bytes);
    }

    let prefix = &complete[..checkpoint_end];
    let second = &complete[checkpoint_end..second_end];
    let third = &complete[second_end..];
    corrupt.push([prefix, second, second].concat());
    corrupt.push([prefix, third, second].concat());
    corrupt.push([prefix, third].concat());

    let mut bad_partial_link = complete[..second_end + 4].to_vec();
    bad_partial_link[second_end] ^= 1;
    corrupt.push(bad_partial_link);
    let mut bad_partial_checksum = complete[..complete.len() - 1].to_vec();
    bad_partial_checksum[complete.len() - 2] ^= 1;
    corrupt.push(bad_partial_checksum);

    for bytes in corrupt {
        fs::write(&path, &bytes)?;
        assert_eq!(
            FileJournal::open(&path, PROJECT).err().unwrap().kind(),
            io::ErrorKind::InvalidData,
        );
        assert_eq!(fs::read(&path)?, bytes);
    }

    fs::write(&path, &complete)?;
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(pending));
    Ok(())
}

#[test]
fn spec_chunk_006_compaction() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let mut journal = FileJournal::open(&path, PROJECT)?;
    let initial = pending();
    let mut edited = initial.clone();
    edited.local.insert("extra".to_owned(), Entry::Directory);

    journal.save(&initial)?;
    let checkpoint_inode = fs::metadata(&path)?.ino();
    for sequence in 1..=MAX_DELTAS {
        journal.save(if sequence % 2 == 0 { &initial } else { &edited })?;
    }
    assert_eq!(fs::metadata(&path)?.ino(), checkpoint_inode);
    let log_bytes = fs::metadata(&path)?.len();
    drop(journal);
    journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(journal.load()?, Some(initial));

    let error = journal
        .save_with_sync(
            &edited,
            |_| panic!("compaction must not append"),
            |_| Err(io::Error::from(io::ErrorKind::TimedOut)),
        )
        .expect_err("checkpoint must surface the parent sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(journal.save(&edited).is_err());
    assert!(journal.clear().is_err());
    let compact = fs::metadata(&path)?;
    assert_ne!(compact.ino(), checkpoint_inode);
    assert!(compact.len() < log_bytes);
    assert_eq!(compact.mode() & 0o777, 0o600);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);

    drop(journal);
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(edited));
    Ok(())
}

#[test]
fn compacts_when_deltas_reach_the_byte_limit() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let mut pending = pending();
    journal.save(&pending)?;
    let checkpoint = fs::metadata(&path)?;
    for byte in 1..=3 {
        pending.local.insert(
            "file.txt".to_owned(),
            Entry::File {
                blob: local_blob(vec![byte; MAX_DELTA_BYTES / 3]),
                executable: false,
            },
        );
        journal.save(&pending)?;
        let metadata = fs::metadata(&path)?;
        assert_eq!(metadata.ino() == checkpoint.ino(), byte < 3);
        assert!(metadata.len() - checkpoint.len() <= MAX_DELTA_BYTES as u64);
    }
    drop(journal);
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(pending));
    Ok(())
}

#[test]
fn spec_chunk_006_refusal() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let initial = pending();
    journal.save(&initial)?;
    let prefix = fs::read(&path)?;
    let mut updated = initial.clone();
    updated.local.insert("new".to_owned(), Entry::Directory);
    let error = journal
        .save_with_sync(
            &updated,
            |file| {
                assert!(file.metadata()?.len() > prefix.len() as u64);
                Err(io::Error::from(io::ErrorKind::TimedOut))
            },
            |_| panic!("append must not replace the checkpoint"),
        )
        .expect_err("append must surface the data sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let complete = fs::read(&path)?;
    assert!(complete.starts_with(&prefix));
    assert!(journal.load().is_err());
    assert!(journal.save(&initial).is_err());
    assert!(journal.clear().is_err());
    assert_eq!(fs::read(&path)?, complete);
    drop(journal);

    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(updated));
    let torn = &complete[..complete.len() - 1];
    fs::write(&path, torn)?;
    assert_eq!(
        FileJournal::open(&path, "s3://projects/second")
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData,
    );
    assert_eq!(fs::read(&path)?, torn);
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(initial));
    assert_eq!(fs::read(&path)?, prefix);
    Ok(())
}

fn sparse_pending() -> Pending {
    let mut pending = pending();
    pending.base = Snapshot {
        revision: 7,
        author: AUTHOR.to_owned(),
        tree: Tree::from([("removed".to_owned(), Entry::Directory)]),
    };
    pending.sparse_base = Some([1; 32]);
    pending
}

#[test]
fn spec_lazy_005_checkpoint() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let mut sparse = sparse_pending();
    let unframed = encode_pending(PROJECT, &sparse)?;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?
        .write_all(&unframed)?;
    assert_eq!(
        FileJournal::open(&path, PROJECT).err().unwrap().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(fs::read(&path)?, unframed);
    fs::remove_file(&path)?;

    let journal = FileJournal::open(&path, PROJECT)?;
    sparse.attempt = Some(Snapshot {
        revision: 8,
        author: AUTHOR.to_owned(),
        tree: sparse.local.clone(),
    });
    journal.save(&sparse)?;
    let checkpoint = fs::read(&path)?;
    drop(journal);

    let journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(journal.load()?, Some(sparse.clone()));
    let mut flat = sparse;
    flat.sparse_base = None;
    journal.save(&flat)?;
    assert!(!fs::read(&path)?.starts_with(&checkpoint));
    drop(journal);

    let journal = FileJournal::open(&path, PROJECT)?;
    assert_eq!(journal.load()?, Some(flat));
    Ok(())
}

#[test]
fn spec_lazy_005_interrupted() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let journal = FileJournal::open(&path, PROJECT)?;
    let initial = sparse_pending();
    journal.save(&initial)?;
    let checkpoint = fs::read(&path)?;

    let mut accepted = initial;
    accepted.local.insert("accepted".into(), Entry::Directory);
    journal.save(&accepted)?;
    let prefix = fs::read(&path)?;
    assert!(prefix.starts_with(&checkpoint));
    assert!(prefix.len() > checkpoint.len());

    let mut rebased = accepted.clone();
    rebased.base.revision += 1;
    rebased.base.tree.clear();
    rebased.sparse_base = Some([2; 32]);
    rebased.local.insert("new".into(), Entry::Directory);
    journal.save(&rebased)?;
    let complete = fs::read(&path)?;
    assert!(complete.starts_with(&prefix));
    assert!(complete.len() > prefix.len());
    drop(journal);

    for end in [
        prefix.len() + 1,
        prefix.len() + HEADER_BYTES,
        complete.len() - 1,
    ] {
        fs::write(&path, &complete[..end])?;
        let journal = FileJournal::open(&path, PROJECT)?;
        assert_eq!(journal.load()?, Some(accepted.clone()));
        assert_eq!(fs::read(&path)?, prefix);
        journal.save(&rebased)?;
        assert_eq!(fs::read(&path)?, complete);
    }
    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(rebased));
    Ok(())
}

#[test]
fn spec_lazy_005_legacy() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let index = br#"{"identity":"s3://projects/first","base":{"revision":1,"author":"alice","entries":[["base","directory"]]},"local":[["base","directory"],["new","directory"]],"attempt":null}"#;
    let mut legacy = index.to_vec();
    legacy.extend_from_slice(&(index.len() as u64).to_le_bytes());
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?
        .write_all(&legacy)?;

    let journal = FileJournal::open(&path, PROJECT)?;
    let pending = journal.load()?.expect("legacy record");
    assert_eq!(pending.sparse_base, None);
    assert_eq!(pending.base.revision, 1);
    assert_eq!(
        pending.base.tree,
        Tree::from([("base".into(), Entry::Directory)])
    );
    assert_eq!(
        pending.local,
        Tree::from([
            ("base".into(), Entry::Directory),
            ("new".into(), Entry::Directory)
        ])
    );
    assert_eq!(fs::read(&path)?, legacy);

    journal.save(&pending)?;
    let flat_checkpoint = fs::read(&path)?;
    assert!(flat_checkpoint.starts_with(MAGIC));
    let sparse = sparse_pending();
    journal.save(&sparse)?;
    assert!(!fs::read(&path)?.starts_with(&flat_checkpoint));
    drop(journal);

    assert_eq!(FileJournal::open(&path, PROJECT)?.load()?, Some(sparse));
    Ok(())
}

#[test]
fn spec_coord_006_owner() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let lock = dir.path().join("work.pending.lock");
    let journal = FileJournal::open(&path, PROJECT)?;
    let id = journal.coordinator_id()?;
    assert_eq!(
        fs::metadata(lock.join(IDENTITY_FILE))?.mode() & 0o777,
        0o600
    );
    assert_eq!(
        FileJournal::open(&path, PROJECT).err().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    let other_journal = FileJournal::open(&dir.path().join("other.pending"), PROJECT)?;
    assert!(other_journal.coordinator_id()? != id);
    journal.save(&pending())?;
    journal.clear()?;
    drop(journal);

    assert!(!path.exists());
    assert_eq!(
        FileJournal::open(&path, "s3://projects/second")
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidData
    );
    let journal = FileJournal::open(&path, PROJECT)?;
    assert!(journal.coordinator_id()? == id);
    drop(journal);

    fs::remove_file(lock.join(IDENTITY_FILE))?;
    assert!(FileJournal::open(&path, PROJECT)?.coordinator_id()? != id);
    Ok(())
}

#[test]
fn resyncs_coordinator_identity_after_uncertain_installation() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let lock = dir.path().join("work.pending.lock");
    let journal = FileJournal::open(&path, PROJECT)?;
    let calls = Cell::new(0);
    let error = journal
        .coordinator_id_with_sync(|file| {
            calls.set(calls.get() + 1);
            if calls.get() == 3 {
                return Err(io::Error::from(io::ErrorKind::TimedOut));
            }
            file.sync_all()
        })
        .map(drop)
        .expect_err("coordinator identity must report the directory sync failure");
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    let identity = lock.join(IDENTITY_FILE);
    let staging = lock.join(STAGING_FILE);
    let persisted = fs::read(&identity)?;
    assert!(!staging.exists());
    fs::hard_link(&identity, &staging)?;
    drop(journal);

    let journal = FileJournal::open(&path, PROJECT)?;
    let expected = [identity.as_path(), lock.as_path(), dir.path()];
    let calls = Cell::new(0);
    let recovered = journal.coordinator_id_with_sync(|file| {
        let metadata = fs::metadata(expected[calls.get()])?;
        assert_eq!(file.metadata()?.ino(), metadata.ino());
        calls.set(calls.get() + 1);
        file.sync_all()
    })?;
    assert_eq!(calls.get(), expected.len());
    assert!(fs::read(&identity)? == persisted);
    assert!(!staging.exists());
    assert!(journal.coordinator_id()? == recovered);
    Ok(())
}

#[test]
fn refuses_invalid_coordinator_identity_without_replacement() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let lock = dir.path().join("work.pending.lock");
    let journal = FileJournal::open(&path, PROJECT)?;
    journal.coordinator_id()?;
    drop(journal);
    let identity = lock.join(IDENTITY_FILE);
    let original = fs::read(&identity)?;
    let mut corrupt = original.clone();
    corrupt[8] ^= 1;
    fs::write(&identity, &corrupt)?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    assert!(fs::read(&identity)? == corrupt);
    fs::write(&identity, &original)?;

    fs::set_permissions(&identity, fs::Permissions::from_mode(0o640))?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    fs::set_permissions(&identity, fs::Permissions::from_mode(0o600))?;
    let alias = lock.join("unrelated");
    fs::hard_link(&identity, &alias)?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    fs::remove_file(&identity)?;
    symlink(&alias, &identity)?;
    assert!(FileJournal::open(&path, PROJECT).is_err());
    assert!(fs::symlink_metadata(&identity)?.is_symlink());
    assert!(fs::read(&alias)? == original);

    fs::remove_file(&identity)?;
    symlink(&alias, lock.join(STAGING_FILE))?;
    let journal = FileJournal::open(&path, PROJECT)?;
    assert!(journal.coordinator_id().is_err());
    assert!(!identity.exists());
    assert!(fs::read(&alias)? == original);
    Ok(())
}

#[test]
fn refuses_socket_paths_that_overlap_the_journal() -> io::Result<()> {
    let dir = private_dir()?;
    let path = dir.path().join("work.pending");
    let lock = dir.path().join("work.pending.lock");
    let journal = FileJournal::open(&path, PROJECT)?;
    for collision in [&path, &lock, &lock.join("server.socket")] {
        let error = journal.verify_socket_path(collision).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }
    let alias = dir.path().join("alias");
    symlink(&lock, &alias)?;
    assert!(
        journal
            .verify_socket_path(&alias.join("server.socket"))
            .is_err()
    );
    journal.verify_socket_path(&dir.path().join("server.socket"))
}
