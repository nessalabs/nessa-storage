//! Version-checked S3 byte ranges and immutable project revisions.
//!
//! Each request has a 30-second deadline, including retries and
//! response streaming.

mod aws;
mod project;
mod runtime;

#[cfg(test)]
mod tests;

use std::io::{self, ErrorKind};

use nessa_storage_core::ObjectLocation;
use nessa_storage_reader::RangeSource;

pub use aws::{S3ProviderOrigin, S3Settings};
pub use project::{Fork, ProjectCacheBudget, S3Project, validate_project_location};

use aws::AwsTransport;

/// One S3 object, pinned to the length and strong ETag returned by HEAD.
pub struct S3Object {
    transport: AwsTransport,
    location: ObjectLocation,
    size: u64,
    etag: String,
}

impl S3Object {
    /// Opens a validated object location with the supplied S3 settings and fetches its metadata.
    pub fn open(location: &ObjectLocation, settings: &S3Settings) -> io::Result<Self> {
        Self::open_with_transport(
            location,
            AwsTransport::from_settings(settings, location.bucket())?,
        )
    }

    fn open_with_transport(location: &ObjectLocation, transport: AwsTransport) -> io::Result<Self> {
        let metadata = transport.head(location)?;
        Ok(Self {
            transport,
            location: location.clone(),
            size: metadata.size,
            etag: metadata.etag,
        })
    }

    /// Object length in bytes as observed at open.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Strong ETag as observed at open, including its quotes.
    pub fn etag(&self) -> &str {
        &self.etag
    }
}

impl RangeSource for S3Object {
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        if start > end || end > self.size {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "byte range is outside the S3 object",
            ));
        }
        if start == end {
            return Ok(Vec::new());
        }

        self.transport.read_range(
            self.location.bucket(),
            self.location.key(),
            &self.etag,
            start..end,
            self.size,
        )
    }
}
