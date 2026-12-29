use std::{
    io::{self, ErrorKind},
    num::NonZeroU64,
    path::{Component, Path, PathBuf},
};

use nessa_storage_core::ObjectLocation;

use super::{ForkArgs, ProjectLocation, invalid_location, link::ServiceScope, project_location};

pub(super) fn resolve(
    root: &str,
    tenant: String,
    project: String,
    fork: ForkArgs,
    trace_mount_reads: bool,
) -> io::Result<(ProjectLocation, ServiceScope)> {
    validate_identifier(&tenant, "invalid tenant identifier")?;
    validate_identifier(&project, "invalid project identifier")?;
    let root: ObjectLocation = root.parse().map_err(invalid_location)?;
    let parent = format!(
        "s3://{}/{}/tenants/{tenant}/projects/{project}",
        root.bucket(),
        root.key(),
    );
    let location = project_location(&parent, &fork)?;
    let scope = ServiceScope {
        tenant,
        project,
        fork: fork.fork,
        base: fork.from.map(NonZeroU64::get),
        trace_mount_reads,
    };
    Ok((location, scope))
}

fn validate_identifier(value: &str, message: &'static str) -> io::Result<()> {
    if !(1..=64).contains(&value.len())
        || !value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
        })
    {
        return Err(io::Error::new(ErrorKind::InvalidInput, message));
    }
    Ok(())
}

pub(super) fn state_directory(path: &Path) -> io::Result<PathBuf> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "state directory must be an absolute path without parent traversal",
        ));
    }
    Ok(path.components().collect())
}
