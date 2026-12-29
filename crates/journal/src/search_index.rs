use std::ffi::{CStr, OsStr};
use std::fs::{self, File, Metadata};
use std::io::{self, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard, OnceLock, TryLockError};

use nessa_storage_project::{MAX_SEARCH_BATCH, SearchIndex};

use super::coordinator_identity::IDENTITY_FILE;
use super::{FileJournal, invalid, safe_record, same_record};

mod format;
use format::{FRAME_BYTES, Header, MAX_INDEX_BYTES};

const NAME: &CStr = c"search-index";

#[derive(Default)]
pub(super) struct SearchState {
    claim: OnceLock<Claim>,
    verified: Mutex<Option<Metadata>>,
}

struct Claim {
    header: Header,
    identity: Metadata,
}

impl SearchState {
    pub(super) fn bind(&self, journal: &str, id: &[u8; 32], identity: Metadata) {
        self.claim.get_or_init(|| Claim {
            header: Header::new(journal, id),
            identity,
        });
    }

    pub(super) fn is_bound(&self) -> bool {
        self.claim.get().is_some()
    }

    fn claim(&self) -> io::Result<&Claim> {
        self.claim
            .get()
            .ok_or_else(|| invalid("search index has no coordinator identity"))
    }

    fn verified(&self) -> io::Result<MutexGuard<'_, Option<Metadata>>> {
        self.verified.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::ErrorKind::WouldBlock.into(),
            TryLockError::Poisoned(_) => io::Error::other("search index lock poisoned"),
        })
    }
}

impl Claim {
    fn verify(&self, journal: &FileJournal) -> io::Result<()> {
        let parent = journal.verify_directory()?;
        let identity = fs::symlink_metadata(journal.lock_path.join(IDENTITY_FILE))?;
        if !safe_record(&identity, parent.uid()) || !same_record(&identity, &self.identity) {
            return Err(invalid("search index coordinator identity changed"));
        }
        Ok(())
    }
}

impl SearchIndex for FileJournal {
    fn visit(&self, receiver: &mut dyn FnMut(&[u8])) -> io::Result<()> {
        let claim = self.search.claim()?;
        let mut verified = self.search.verified()?;
        *verified = None;
        let Some((mut file, metadata)) = self.open_index(claim, libc::O_RDONLY)? else {
            return Ok(());
        };
        claim.header.visit(&mut file, metadata.len(), receiver)?;
        self.verify_index_unchanged(claim, &file, &metadata)?;
        *verified = Some(metadata);
        Ok(())
    }

    fn append(&self, payload: &[u8]) -> io::Result<()> {
        if payload.is_empty() || payload.len() > MAX_SEARCH_BATCH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid search index batch length",
            ));
        }

        let claim = self.search.claim()?;
        let mut verified = self.search.verified()?;
        let existing = self.open_index(claim, libc::O_RDWR)?;
        let length = existing
            .as_ref()
            .map_or(Header::BYTES, |(_, metadata)| metadata.len());
        let batch_bytes = FRAME_BYTES + payload.len() as u64;
        let rotate = length + batch_bytes > MAX_INDEX_BYTES;
        let offset = if rotate { Header::BYTES } else { length };
        let end = offset + batch_bytes;
        check_file_size_limit(end)?;

        let previous = verified.take();
        let mut file = match existing {
            Some((mut file, metadata)) => {
                if previous.is_none_or(|prior| !same_record(&prior, &metadata)) {
                    claim.header.visit(&mut file, metadata.len(), &mut |_| {})?;
                    self.verify_index_unchanged(claim, &file, &metadata)?;
                }
                file
            }
            None => {
                let mut file = self.open_index_at(libc::O_RDWR | libc::O_CREAT | libc::O_EXCL)?;
                if self.verify_index(claim, &file)?.len() != 0 {
                    return Err(invalid("new search index is not empty"));
                }
                file.write_all(claim.header.bytes())?;
                file
            }
        };
        if rotate {
            file.set_len(offset)?;
        }
        file.seek(SeekFrom::Start(offset))?;
        claim.header.append(&mut file, payload)?;
        let metadata = self.verify_index(claim, &file)?;
        if metadata.len() != end {
            return Err(invalid("search index length changed while appending"));
        }
        *verified = Some(metadata);
        Ok(())
    }
}

impl FileJournal {
    fn search_path(&self) -> PathBuf {
        self.lock_path.join(OsStr::from_bytes(NAME.to_bytes()))
    }

    fn open_index(&self, claim: &Claim, access: i32) -> io::Result<Option<(File, Metadata)>> {
        claim.verify(self)?;
        let metadata = match fs::symlink_metadata(self.search_path()) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if !safe_record(&metadata, claim.identity.uid()) {
            return Err(invalid(
                "search index must be a private regular file with one link",
            ));
        }
        if metadata.len() > MAX_INDEX_BYTES {
            return Err(invalid("search index exceeds the size limit"));
        }
        let file = self.open_index_at(access)?;
        self.verify_index_unchanged(claim, &file, &metadata)?;
        Ok(Some((file, metadata)))
    }

    fn open_index_at(&self, access: i32) -> io::Result<File> {
        let descriptor = unsafe {
            libc::openat(
                self.lock.as_raw_fd(),
                NAME.as_ptr(),
                access | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
                0o600 as libc::c_uint,
            )
        };
        if descriptor < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { File::from_raw_fd(descriptor) })
    }

    fn verify_index(&self, claim: &Claim, file: &File) -> io::Result<Metadata> {
        claim.verify(self)?;
        let opened = file.metadata()?;
        let resolved = fs::symlink_metadata(self.search_path())?;
        if !safe_record(&opened, claim.identity.uid())
            || !safe_record(&resolved, claim.identity.uid())
            || !same_record(&opened, &resolved)
        {
            return Err(invalid("search index changed while open"));
        }
        Ok(resolved)
    }

    fn verify_index_unchanged(
        &self,
        claim: &Claim,
        file: &File,
        expected: &Metadata,
    ) -> io::Result<()> {
        if !same_record(expected, &self.verify_index(claim, file)?) {
            return Err(invalid("search index changed while open"));
        }
        Ok(())
    }
}

fn file_size_limits() -> io::Result<libc::rlimit> {
    let mut limits = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    if unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &raw mut limits) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(limits)
}

fn check_file_size_limit(end: u64) -> io::Result<()> {
    if u128::from(end) > u128::from(file_size_limits()?.rlim_cur) {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
