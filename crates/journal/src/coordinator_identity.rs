use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use nessa_storage_project::digest;

use super::{FileJournal, invalid, private, safe_record, same_file, same_record};

pub(super) const IDENTITY_FILE: &str = "coordinator-id";
pub(super) const STAGING_FILE: &str = "coordinator-id.tmp";
const MAGIC: &[u8; 8] = b"NESSAO01";
const ID_BYTES: usize = 32;
const RECORD_BYTES: usize = MAGIC.len() + 2 * ID_BYTES;

struct Record {
    file: File,
    metadata: Metadata,
    id: [u8; ID_BYTES],
}

impl FileJournal {
    pub fn coordinator_id(&self) -> io::Result<[u8; ID_BYTES]> {
        self.coordinator_id_with_sync(File::sync_all)
    }

    pub(super) fn coordinator_id_with_sync(
        &self,
        sync: impl Fn(&File) -> io::Result<()>,
    ) -> io::Result<[u8; ID_BYTES]> {
        let mut current = self.current()?;
        let pending = current.record()?.as_deref();
        self.verify(pending)?;
        let owner = self.parent.metadata()?.uid();
        let path = self.lock_path.join(IDENTITY_FILE);
        let staging = self.lock_path.join(STAGING_FILE);
        let mut record = match open(&path, &staging, owner, &self.identity)? {
            Some(record) => record,
            None => {
                if let Some(metadata) = find(&staging)? {
                    if !safe_record(&metadata, owner) {
                        return Err(invalid("coordinator identity staging file is not private"));
                    }
                    fs::remove_file(&staging)?;
                }
                install(&staging, &path, owner, &self.identity)?;
                open(&path, &staging, owner, &self.identity)?.ok_or_else(|| {
                    invalid("coordinator identity disappeared during installation")
                })?
            }
        };
        if record.metadata.nlink() == 2 {
            fs::remove_file(&staging)?;
            let installed = open(&path, &staging, owner, &self.identity)?
                .ok_or_else(|| invalid("coordinator identity disappeared during installation"))?;
            if installed.id != record.id || !same_file(&record.metadata, &installed.metadata) {
                return Err(invalid("coordinator identity changed while opening"));
            }
            record = installed;
        }
        sync(&record.file)?;
        sync(&self.lock)?;
        sync(&self.parent)?;
        self.verify(pending)?;
        if !same_record(&record.metadata, &fs::symlink_metadata(path)?) {
            return Err(invalid("coordinator identity changed while syncing"));
        }
        self.search
            .bind(&self.identity, &record.id, record.metadata);
        Ok(record.id)
    }
}

pub(super) fn validate(directory: &Path, owner: u32, binding: &str) -> io::Result<()> {
    open(
        &directory.join(IDENTITY_FILE),
        &directory.join(STAGING_FILE),
        owner,
        binding,
    )?;
    Ok(())
}

fn find(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn open(path: &Path, staging: &Path, owner: u32, binding: &str) -> io::Result<Option<Record>> {
    let Some(metadata) = find(path)? else {
        return Ok(None);
    };
    if !metadata.is_file() || !private(&metadata, owner) {
        return Err(invalid(
            "coordinator identity must be a private regular file",
        ));
    }
    if metadata.nlink() != 1
        && !(metadata.nlink() == 2
            && find(staging)?.is_some_and(|stage| same_file(&metadata, &stage)))
    {
        return Err(invalid("coordinator identity has an unexpected link"));
    }
    if metadata.len() != RECORD_BYTES as u64 {
        return Err(invalid("malformed coordinator identity"));
    }
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    if !same_record(&metadata, &file.metadata()?) {
        return Err(invalid("coordinator identity changed while opening"));
    }
    let mut bytes = [0; RECORD_BYTES];
    file.read_exact(&mut bytes)?;
    let id = bytes[MAGIC.len()..MAGIC.len() + ID_BYTES]
        .try_into()
        .expect("identity is a fixed-size field");
    if bytes != encode(binding, &id) {
        return Err(invalid(
            "coordinator identity is malformed or belongs to another journal",
        ));
    }
    if !same_record(&metadata, &fs::symlink_metadata(path)?) {
        return Err(invalid("coordinator identity changed while reading"));
    }
    Ok(Some(Record { file, metadata, id }))
}

fn install(staging: &Path, path: &Path, owner: u32, binding: &str) -> io::Result<()> {
    let mut id = [0; ID_BYTES];
    File::open("/dev/urandom")?.read_exact(&mut id)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(staging)?;
    if !safe_record(&file.metadata()?, owner) {
        return Err(invalid("coordinator identity staging file is not private"));
    }
    file.write_all(&encode(binding, &id))?;
    file.sync_all()?;
    if !same_record(&file.metadata()?, &fs::symlink_metadata(staging)?) {
        return Err(invalid(
            "coordinator identity staging file changed while writing",
        ));
    }
    fs::hard_link(staging, path)
}

fn encode(binding: &str, id: &[u8; ID_BYTES]) -> [u8; RECORD_BYTES] {
    let mut bytes = [0; RECORD_BYTES];
    bytes[..MAGIC.len()].copy_from_slice(MAGIC);
    bytes[MAGIC.len()..MAGIC.len() + ID_BYTES].copy_from_slice(id);
    let binding_digest = digest(binding.as_bytes());
    let mut proof = [0; 2 * ID_BYTES];
    proof[..ID_BYTES].copy_from_slice(id);
    proof[ID_BYTES..].copy_from_slice(&binding_digest);
    bytes[MAGIC.len() + ID_BYTES..].copy_from_slice(&digest(&proof));
    bytes
}
