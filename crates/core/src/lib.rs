//! Object locations, byte ranges and versioned project trees.

use std::fmt;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::str::FromStr;

pub mod identity;
pub mod project;

const MAX_KEY_BYTES: usize = 1024;

/// Maximum UTF-8 byte length of a mounted filename.
pub const MAX_FILENAME_BYTES: usize = 255;

/// An invalid object location or mount filename.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainError {
    /// The location lacks the required URI scheme or separator.
    InvalidObjectUri,
    /// The bucket is empty or contains an unsupported character.
    InvalidBucket,
    /// The key is empty, too long, or contains a null character.
    InvalidKey,
    /// The filename is not a valid single path component.
    InvalidFilename,
}

impl fmt::Display for DomainError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidObjectUri => "expected s3://bucket/key",
            Self::InvalidBucket => "expected an S3 bucket name",
            Self::InvalidKey => "expected an S3 object key of 1–1024 bytes without NUL",
            Self::InvalidFilename => {
                "expected a single filename of 1–255 bytes without slash or NUL"
            }
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for DomainError {}

/// A bucket and literal object key parsed from an S3 URI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectLocation {
    bucket: String,
    key: String,
}

impl FromStr for ObjectLocation {
    type Err = DomainError;

    fn from_str(uri: &str) -> Result<Self, Self::Err> {
        let (bucket, key) = uri
            .strip_prefix("s3://")
            .and_then(|location| location.split_once('/'))
            .ok_or(DomainError::InvalidObjectUri)?;

        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
        {
            return Err(DomainError::InvalidBucket);
        }
        if key.is_empty() || key.len() > MAX_KEY_BYTES || key.contains('\0') {
            return Err(DomainError::InvalidKey);
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }
}

impl ObjectLocation {
    /// Returns the bucket from the location.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Returns the key with its original characters.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Returns the final component of the key if it can be mounted as a filename.
    pub fn filename(&self) -> Result<&str, DomainError> {
        let name = self.key.rsplit('/').next().unwrap_or_default();
        validate_filename(name)?;
        Ok(name)
    }
}

/// Validates a single filename for a mount.
pub fn validate_filename(name: &str) -> Result<(), DomainError> {
    if matches!(name, "" | "." | "..")
        || name.len() > MAX_FILENAME_BYTES
        || name.contains(['/', '\0'])
    {
        return Err(DomainError::InvalidFilename);
    }
    Ok(())
}

/// The size and aligned block layout of one object.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockLayout {
    size: u64,
    block_size: NonZeroUsize,
}

impl BlockLayout {
    /// Describes an object of the given size with a positive block size.
    pub fn new(size: u64, block_size: NonZeroUsize) -> Self {
        Self { size, block_size }
    }

    /// Returns the size of the object in bytes.
    pub fn size(self) -> u64 {
        self.size
    }

    /// Returns the configured aligned block size in bytes.
    pub fn block_size(self) -> usize {
        self.block_size.get()
    }

    /// Clips a requested byte range to the object size.
    pub fn clip_read(self, offset: u64, length: usize) -> Range<u64> {
        offset.min(self.size)..offset.saturating_add(length as u64).min(self.size)
    }

    /// Returns the block index containing the supplied byte offset.
    pub fn block_index(self, offset: u64) -> u64 {
        offset / self.block_size.get() as u64
    }

    /// Returns the byte offset within the block containing the supplied offset.
    pub fn offset_in_block(self, offset: u64) -> usize {
        (offset % self.block_size.get() as u64) as usize
    }

    /// Returns the exclusive block index covering bytes before this end offset.
    pub fn end_block(self, end: u64) -> u64 {
        end.min(self.size).div_ceil(self.block_size.get() as u64)
    }

    /// Returns the byte boundary for a block index, clamped to EOF.
    pub fn boundary(self, block: u64) -> u64 {
        block
            .saturating_mul(self.block_size.get() as u64)
            .min(self.size)
    }
}
