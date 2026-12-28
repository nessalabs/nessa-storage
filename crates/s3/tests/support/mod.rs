use std::io;
use std::sync::Mutex;

use nessa_storage_project::{Journal, Pending};
use nessa_storage_records::{decode_pending, encode_pending};

const IDENTITY: &str = "s3-index-fixture";

#[derive(Default)]
pub struct EncodedJournal {
    record: Mutex<Option<Vec<u8>>>,
}

impl EncodedJournal {
    pub fn reopen(&self) -> Self {
        Self {
            record: Mutex::new(self.record.lock().unwrap().clone()),
        }
    }
}

impl Journal for EncodedJournal {
    fn load(&self) -> io::Result<Option<Pending>> {
        self.record
            .lock()
            .unwrap()
            .as_ref()
            .map(|bytes| decode_pending(IDENTITY, bytes))
            .transpose()
    }

    fn save(&self, pending: &Pending) -> io::Result<()> {
        let bytes = encode_pending(IDENTITY, pending)?;
        *self.record.lock().unwrap() = Some(bytes);
        Ok(())
    }

    fn clear(&self) -> io::Result<()> {
        *self.record.lock().unwrap() = None;
        Ok(())
    }
}
