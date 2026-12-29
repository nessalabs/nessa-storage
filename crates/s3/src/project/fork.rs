use std::{
    io::{self, ErrorKind},
    num::NonZeroU64,
    sync::Arc,
};

use nessa_storage_core::ObjectLocation;
use nessa_storage_records::RevisionIndex;

use super::{
    ProjectCacheBudget, REVISION_PREFIX, S3Project, missing_revision, validate_project_location,
    validate_revision_key,
};
use crate::aws::{AwsTransport, S3Settings};

/// A writable S3 namespace bound to an immutable revision of its parent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Fork {
    location: ObjectLocation,
    history: ForkHistory,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ForkHistory {
    pub(super) base: NonZeroU64,
    pub(super) prefix: String,
}

impl Fork {
    /// Validates the fork name and checks that its derived S3 keys fit.
    pub fn new(parent: &ObjectLocation, name: &str, base: NonZeroU64) -> io::Result<Self> {
        validate_project_location(parent)?;
        if !(1..=64).contains(&name.len())
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(io::Error::new(ErrorKind::InvalidInput, "invalid fork name"));
        }
        if base.get() == u64::MAX {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "fork base leaves no writable revision",
            ));
        }
        let key = parent.key();
        let location = format!("s3://{}/{key}/.nessa/forks/{base}/{name}", parent.bucket())
            .parse()
            .map_err(|error| io::Error::new(ErrorKind::InvalidInput, error))?;
        validate_revision_key(&location)?;
        Ok(Self {
            location,
            history: ForkHistory {
                base,
                prefix: format!("{key}{REVISION_PREFIX}"),
            },
        })
    }

    /// Returns the physical S3 namespace for the fork and its write claim.
    pub fn location(&self) -> &ObjectLocation {
        &self.location
    }
}

impl S3Project {
    /// Opens the fork after checking the parent revision's immutable index.
    pub fn open_fork(fork: &Fork, settings: &S3Settings) -> io::Result<Self> {
        Self::open_fork_with_cache_budget(fork, settings, ProjectCacheBudget::default())
    }

    /// Opens a fork with the supplied read cache budget.
    pub fn open_fork_with_cache_budget(
        fork: &Fork,
        settings: &S3Settings,
        budget: ProjectCacheBudget,
    ) -> io::Result<Self> {
        Self::open_fork_with_transport(
            fork,
            AwsTransport::from_settings(settings, fork.location().bucket())?,
            budget,
        )
    }

    pub(crate) fn open_fork_with_transport(
        fork: &Fork,
        transport: AwsTransport,
        budget: ProjectCacheBudget,
    ) -> io::Result<Self> {
        let mut project = Self::with_transport(fork.location(), transport, budget);
        project.history = Some(fork.history.clone());
        let base = fork.history.base.get();
        let record = project.load_index(base)?.ok_or_else(missing_revision)?;
        let cache = project.cache.get_mut().expect("project cache");
        cache.origins.put(base, record.body.origin);
        if let RevisionIndex::Paged(root) = record.index {
            cache.accept_root(Arc::new(root));
        }
        Ok(project)
    }
}
