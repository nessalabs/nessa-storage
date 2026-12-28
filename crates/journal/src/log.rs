use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};

use nessa_storage_project::{Pending, digest};
use nessa_storage_records::{MAX_JOURNAL_BYTES, decode_delta, decode_pending};

use crate::invalid;

pub(super) const MAGIC: &[u8; 8] = b"NSSAJNL1";
const LINK_BYTES: usize = 40;
const HEADER_DATA_BYTES: usize = LINK_BYTES + size_of::<u64>();
pub(super) const HEADER_BYTES: usize = HEADER_DATA_BYTES + 32;
const FRAME_BYTES: usize = HEADER_BYTES + 32;
pub(super) const MAX_DELTA_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_DELTAS: u64 = 512;
const MAX_LOG_BYTES: usize = MAGIC.len() + FRAME_BYTES + MAX_JOURNAL_BYTES + MAX_DELTA_BYTES;

#[derive(Clone, Copy)]
struct Link {
    sequence: u64,
    previous: [u8; 32],
}

const CHECKPOINT: Link = Link {
    sequence: 0,
    previous: [0; 32],
};

impl Link {
    fn bytes(self) -> [u8; LINK_BYTES] {
        let mut bytes = [0; LINK_BYTES];
        bytes[..8].copy_from_slice(&self.sequence.to_le_bytes());
        bytes[8..].copy_from_slice(&self.previous);
        bytes
    }

    fn next(self, checksum: [u8; 32]) -> Self {
        Self {
            sequence: self.sequence + 1,
            previous: checksum,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Log {
    link: Link,
    delta_bytes: usize,
}

impl Log {
    pub(super) fn checkpoint(file: &mut File, payload: &[u8]) -> io::Result<Self> {
        file.write_all(MAGIC)?;
        let checksum = write_frame(file, CHECKPOINT, payload)?;
        Ok(Self {
            link: CHECKPOINT.next(checksum),
            delta_bytes: 0,
        })
    }

    pub(super) fn can_append(self) -> bool {
        self.link.sequence <= MAX_DELTAS && MAX_DELTA_BYTES - self.delta_bytes > FRAME_BYTES
    }

    pub(super) fn fits(self, payload_bytes: usize) -> bool {
        payload_bytes.saturating_add(FRAME_BYTES) <= MAX_DELTA_BYTES - self.delta_bytes
    }

    pub(super) fn append(self, file: &mut File, payload: &[u8]) -> io::Result<Self> {
        file.seek(SeekFrom::End(0))?;
        let checksum = write_frame(file, self.link, payload)?;
        Ok(Self {
            link: self.link.next(checksum),
            delta_bytes: self.delta_bytes + FRAME_BYTES + payload.len(),
        })
    }
}

pub(super) struct Replay {
    pub(super) pending: Pending,
    pub(super) log: Option<Log>,
    pub(super) complete_bytes: u64,
}

pub(super) fn replay(file: &mut File, bytes: u64, identity: &str) -> io::Result<Replay> {
    if bytes > MAX_LOG_BYTES as u64 {
        return Err(invalid("journal exceeds the size limit"));
    }
    let bytes = bytes as usize;
    let mut magic = [0; MAGIC.len()];
    if bytes >= magic.len() {
        file.read_exact(&mut magic)?;
        if &magic == MAGIC {
            let remaining = bytes - MAGIC.len();
            match read_frame(file, remaining, CHECKPOINT, MAX_JOURNAL_BYTES) {
                Ok(Some(checkpoint)) => return replay_log(file, bytes, identity, checkpoint),
                Err(error) if error.kind() != io::ErrorKind::InvalidData => return Err(error),
                _ => {}
            }
        }
    }

    if bytes > MAX_JOURNAL_BYTES {
        return Err(invalid("legacy journal exceeds the size limit"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut contents = vec![0; bytes];
    file.read_exact(&mut contents)?;
    let pending = decode_pending(identity, &contents)?;
    if pending.sparse_base.is_some() {
        return Err(invalid("sparse journal requires a checksummed checkpoint"));
    }
    Ok(Replay {
        pending,
        log: None,
        complete_bytes: bytes as u64,
    })
}

fn replay_log(
    file: &mut File,
    bytes: usize,
    identity: &str,
    checkpoint: Frame,
) -> io::Result<Replay> {
    let mut pending = decode_pending(identity, &checkpoint.payload)?;
    let mut complete_bytes = MAGIC.len() + checkpoint.size();
    let mut log = Log {
        link: CHECKPOINT.next(checkpoint.checksum),
        delta_bytes: 0,
    };
    drop(checkpoint);
    while complete_bytes < bytes {
        let remaining = bytes - complete_bytes;
        let budget = MAX_DELTA_BYTES - log.delta_bytes;
        if log.link.sequence > MAX_DELTAS || budget <= FRAME_BYTES || remaining > budget {
            return Err(invalid("journal deltas exceed the log limit"));
        }
        let Some(frame) = read_frame(file, remaining, log.link, budget - FRAME_BYTES)? else {
            break;
        };
        pending = decode_delta(identity, &pending, &frame.payload)?;
        complete_bytes += frame.size();
        log.delta_bytes += frame.size();
        log.link = log.link.next(frame.checksum);
    }
    Ok(Replay {
        pending,
        log: Some(log),
        complete_bytes: complete_bytes as u64,
    })
}

struct Frame {
    payload: Vec<u8>,
    checksum: [u8; 32],
}

impl Frame {
    fn size(&self) -> usize {
        FRAME_BYTES + self.payload.len()
    }
}

fn read_frame(
    file: &mut File,
    remaining: usize,
    link: Link,
    max_payload: usize,
) -> io::Result<Option<Frame>> {
    let mut header = [0; HEADER_BYTES];
    let header_bytes = remaining.min(header.len());
    file.read_exact(&mut header[..header_bytes])?;
    let link_bytes = header_bytes.min(LINK_BYTES);
    if header[..link_bytes] != link.bytes()[..link_bytes] {
        return Err(invalid("journal frame is out of order"));
    }
    let length = u64::from_le_bytes(header[LINK_BYTES..HEADER_DATA_BYTES].try_into().unwrap());
    if length > max_payload as u64 || (header_bytes >= HEADER_DATA_BYTES && length == 0) {
        return Err(invalid("invalid journal frame length"));
    }
    if header_bytes < HEADER_DATA_BYTES {
        return Ok(None);
    }
    let header_sum = digest(&header[..HEADER_DATA_BYTES]);
    if header[HEADER_DATA_BYTES..header_bytes] != header_sum[..header_bytes - HEADER_DATA_BYTES] {
        return Err(invalid("journal frame header checksum mismatch"));
    }
    let length = length as usize;
    if remaining < HEADER_BYTES + length {
        return Ok(None);
    }

    let mut payload = vec![0; length];
    file.read_exact(&mut payload)?;
    let checksum = frame_checksum(header_sum, &payload);
    let mut trailer = [0; 32];
    let trailer_bytes = (remaining - HEADER_BYTES - length).min(trailer.len());
    file.read_exact(&mut trailer[..trailer_bytes])?;
    if trailer[..trailer_bytes] != checksum[..trailer_bytes] {
        return Err(invalid("journal frame checksum mismatch"));
    }
    if trailer_bytes < trailer.len() {
        return Ok(None);
    }
    Ok(Some(Frame { payload, checksum }))
}

fn write_frame(file: &mut File, link: Link, payload: &[u8]) -> io::Result<[u8; 32]> {
    let mut header = [0; HEADER_BYTES];
    header[..LINK_BYTES].copy_from_slice(&link.bytes());
    header[LINK_BYTES..HEADER_DATA_BYTES].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    let header_sum = digest(&header[..HEADER_DATA_BYTES]);
    header[HEADER_DATA_BYTES..].copy_from_slice(&header_sum);
    let checksum = frame_checksum(header_sum, payload);
    file.write_all(&header)?;
    file.write_all(payload)?;
    file.write_all(&checksum)?;
    Ok(checksum)
}

fn frame_checksum(header_sum: [u8; 32], payload: &[u8]) -> [u8; 32] {
    let mut sums = [0; 64];
    sums[..32].copy_from_slice(&header_sum);
    sums[32..].copy_from_slice(&digest(payload));
    digest(&sums)
}
