use std::fs::{self, DirBuilder, File, Metadata, OpenOptions};
use std::io;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use nessa_storage_project::{Journal, Pending, SearchIndex};
use nessa_storage_records::{encode_delta, encode_pending};

mod coordinator_identity;
mod log;
mod search_index;
use log::Log;
use search_index::SearchState;

struct Record {
    file: File,
    metadata: Metadata,
    pending: Pending,
    log: Option<Log>,
}

enum State {
    Ready(Option<Box<Record>>),
    RecoveryRequired,
}

impl State {
    fn record(&mut self) -> io::Result<&mut Option<Box<Record>>> {
        match self {
            Self::Ready(record) => Ok(record),
            Self::RecoveryRequired => Err(io::Error::other(
                "journal durability is uncertain; reopen the journal to recover",
            )),
        }
    }
}

pub struct FileJournal {
    path: PathBuf,
    parent: File,
    identity: String,
    current: Mutex<State>,
    search: SearchState,
    lock_path: PathBuf,
    lock: File,
}

impl FileJournal {
    pub fn open(path: &Path, identity: &str) -> io::Result<Self> {
        Self::open_with_sync(path, identity, None, File::sync_all, File::sync_all)
    }

    pub fn open_outside(
        path: &Path,
        identity: &str,
        excluded_directory: &Path,
    ) -> io::Result<Self> {
        let excluded_directory = excluded_directory.canonicalize()?;
        Self::open_with_sync(
            path,
            identity,
            Some(&excluded_directory),
            File::sync_all,
            File::sync_all,
        )
    }

    pub fn verify_socket_path(&self, socket: &Path) -> io::Result<()> {
        let socket = resolve_file_path(socket)?;
        if socket == self.path || socket.starts_with(&self.lock_path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "coordinator socket must be separate from the journal and its lock",
            ));
        }
        Ok(())
    }

    fn open_with_sync(
        path: &Path,
        identity: &str,
        excluded_directory: Option<&Path>,
        sync_file: impl FnOnce(&File) -> io::Result<()>,
        sync_parent: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<Self> {
        let path = resolve_file_path(path)?;
        let directory = path.parent().expect("journal has a parent directory");
        let name = path.file_name().expect("journal has a file name");
        let mut lock_name = name.to_os_string();
        lock_name.push(".lock");
        let lock_path = directory.join(lock_name);
        if excluded_directory
            .is_some_and(|excluded| path.starts_with(excluded) || excluded.starts_with(&lock_path))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal and its lock must be outside the project mount",
            ));
        }

        let parent = File::open(directory)?;
        let metadata = parent.metadata()?;
        if !metadata.is_dir() || metadata.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "journal parent must be a directory without group or world write access",
            ));
        }

        match DirBuilder::new().mode(0o700).create(&lock_path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let lock_metadata = fs::symlink_metadata(&lock_path)?;
        if !lock_metadata.is_dir() || !private(&lock_metadata, metadata.uid()) {
            return Err(invalid("journal lock must be a private directory"));
        }
        let lock = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(&lock_path)?;
        if !same_file(&lock_metadata, &lock.metadata()?) {
            return Err(invalid("journal lock changed while opening"));
        }
        lock.try_lock().map_err(io::Error::from)?;
        coordinator_identity::validate(&lock_path, metadata.uid(), identity)?;

        let (current, complete_bytes) = match existing_file(&path, metadata.uid())? {
            Some((mut file, metadata)) => {
                let replay = log::replay(&mut file, metadata.len(), identity)?;
                let record = Record {
                    file,
                    metadata,
                    pending: replay.pending,
                    log: replay.log,
                };
                (Some(Box::new(record)), replay.complete_bytes)
            }
            None => (None, 0),
        };
        let journal = Self {
            path,
            parent,
            identity: identity.to_owned(),
            current: Mutex::new(State::Ready(current)),
            search: SearchState::default(),
            lock_path,
            lock,
        };
        journal.finish_replay(complete_bytes, sync_file, sync_parent)?;
        Ok(journal)
    }

    fn finish_replay(
        &self,
        complete_bytes: u64,
        sync_file: impl FnOnce(&File) -> io::Result<()>,
        sync_parent: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut current = self.current()?;
        let record = current.record()?;
        self.verify(record.as_deref())?;
        if let Some(record) = record.as_mut() {
            if record.metadata.len() > complete_bytes {
                record.file.set_len(complete_bytes)?;
                record.metadata = record.file.metadata()?;
            }
            sync_file(&record.file)?;
        }
        self.verify(record.as_deref())?;
        sync_parent(&self.parent)
    }

    fn current(&self) -> io::Result<MutexGuard<'_, State>> {
        self.current
            .lock()
            .map_err(|_| io::Error::other("journal lock poisoned"))
    }

    fn verify_directory(&self) -> io::Result<Metadata> {
        let directory = self.path.parent().expect("journal has a parent directory");
        let parent = self.parent.metadata()?;
        let resolved = fs::symlink_metadata(directory)?;
        if !same_file(&parent, &resolved) || resolved.mode() & 0o022 != 0 {
            return Err(invalid("journal parent changed while open"));
        }

        let lock = fs::symlink_metadata(&self.lock_path)?;
        if !lock.is_dir()
            || !private(&lock, parent.uid())
            || !same_file(&self.lock.metadata()?, &lock)
        {
            return Err(invalid("journal lock changed while open"));
        }

        Ok(parent)
    }

    fn verify(&self, current: Option<&Record>) -> io::Result<()> {
        let parent = self.verify_directory()?;
        match (current, fs::symlink_metadata(&self.path)) {
            (Some(record), Ok(metadata))
                if safe_record(&metadata, parent.uid())
                    && same_record(&record.metadata, &metadata) =>
            {
                Ok(())
            }
            (None, Err(error)) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            (_, Err(error)) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => Err(invalid("journal file changed while open")),
        }
    }

    fn save_with_sync(
        &self,
        pending: &Pending,
        sync_append: impl FnOnce(&File) -> io::Result<()>,
        sync_parent: impl FnOnce(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut current = self.current()?;
        let record = current.record()?;
        self.verify(record.as_deref())?;
        if let Some(record) = record.as_mut()
            && record.pending.sparse_base.is_some() == pending.sparse_base.is_some()
            && let Some(log) = record.log.filter(|log| log.can_append())
        {
            match encode_delta(&self.identity, &record.pending, pending) {
                Ok(delta) if log.fits(delta.len()) => {
                    self.verify(Some(record))?;
                    let result = (|| {
                        let appended = log.append(&mut record.file, &delta)?;
                        sync_append(&record.file)?;
                        record.metadata = record.file.metadata()?;
                        self.verify(Some(record))?;
                        record.pending = pending.clone();
                        record.log = Some(appended);
                        Ok(())
                    })();
                    if result.is_err() {
                        *current = State::RecoveryRequired;
                    }
                    return result;
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::FileTooLarge => {}
                Err(error) => return Err(error),
            }
        }
        let contents = encode_pending(&self.identity, pending)?;
        let directory = self.path.parent().expect("journal has a parent directory");
        let (mut file, mut temp) = Temporary::create(directory, &self.path)?;
        let log = Log::checkpoint(&mut file, &contents)?;
        file.sync_all()?;
        self.verify(record.as_deref())?;
        fs::rename(&temp.path, &self.path)?;
        temp.renamed = true;
        *current = State::RecoveryRequired;
        let metadata = file.metadata()?;
        sync_parent(&self.parent)?;
        *current = State::Ready(Some(Box::new(Record {
            file,
            metadata,
            pending: pending.clone(),
            log: Some(log),
        })));
        Ok(())
    }

    fn clear_with_sync(&self, sync_parent: impl FnOnce(&File) -> io::Result<()>) -> io::Result<()> {
        let mut current = self.current()?;
        let record = current.record()?;
        self.verify(record.as_deref())?;
        if record.is_none() {
            return sync_parent(&self.parent);
        }
        fs::remove_file(&self.path)?;
        *current = State::RecoveryRequired;
        sync_parent(&self.parent)?;
        *current = State::Ready(None);
        Ok(())
    }
}

impl Journal for FileJournal {
    fn search_index(&self) -> Option<&dyn SearchIndex> {
        self.search.is_bound().then_some(self)
    }

    fn load(&self) -> io::Result<Option<Pending>> {
        let mut current = self.current()?;
        let record = current.record()?;
        self.verify(record.as_deref())?;
        Ok(record.as_ref().map(|record| record.pending.clone()))
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        self.save_with_sync(pending, File::sync_data, File::sync_all)
    }

    fn clear(&self) -> io::Result<()> {
        self.clear_with_sync(File::sync_all)
    }
}

struct Temporary {
    path: PathBuf,
    renamed: bool,
}

impl Temporary {
    fn create(directory: &Path, destination: &Path) -> io::Result<(File, Self)> {
        static SEQUENCE: AtomicU64 = AtomicU64::new(0);

        loop {
            let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = directory.join(format!(
                ".nessa-journal-{}-{sequence}.tmp",
                std::process::id()
            ));
            if path == destination {
                continue;
            }
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(file) => {
                    return Ok((
                        file,
                        Self {
                            path,
                            renamed: false,
                        },
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if !self.renamed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

fn resolve_file_path(path: &Path) -> io::Result<PathBuf> {
    let encoded = path.as_os_str().as_encoded_bytes();
    let name = path
        .file_name()
        .filter(|_| !encoded.ends_with(b"/") && !encoded.ends_with(b"/."))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path needs a file name"))?;
    let directory = path.parent().filter(|path| !path.as_os_str().is_empty());
    Ok(directory
        .unwrap_or_else(|| Path::new("."))
        .canonicalize()?
        .join(name))
}

fn existing_file(path: &Path, owner: u32) -> io::Result<Option<(File, Metadata)>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !safe_record(&metadata, owner) {
        return Err(invalid(
            "journal must be a private regular file with one link",
        ));
    }
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let opened = file.metadata()?;
    if !same_record(&metadata, &opened) || !safe_record(&opened, owner) {
        return Err(invalid("journal changed while opening"));
    }
    Ok(Some((file, opened)))
}

fn private(metadata: &Metadata, owner: u32) -> bool {
    metadata.uid() == owner && metadata.mode() & 0o077 == 0
}

fn safe_record(metadata: &Metadata, owner: u32) -> bool {
    metadata.is_file() && metadata.nlink() == 1 && private(metadata, owner)
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    left.dev() == right.dev() && left.ino() == right.ino()
}

fn same_record(left: &Metadata, right: &Metadata) -> bool {
    same_file(left, right)
        && left.ctime() == right.ctime()
        && left.ctime_nsec() == right.ctime_nsec()
        && left.len() == right.len()
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests;
