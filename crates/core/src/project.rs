use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::fmt;
use std::sync::Arc;

use crate::{MAX_FILENAME_BYTES, validate_filename};

pub const CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_CHUNKS: usize = 65_536;
pub const MAX_FILE_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_WHOLE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_PENDING_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_ENTRIES: usize = 20_480;
pub const MAX_PAGED_ENTRIES: usize = 1_250_000;
pub const MAX_PATH_BYTES: usize = 1024;
pub const MAX_AUTHOR_BYTES: usize = 32;

pub type Tree = BTreeMap<String, Entry>;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Span {
    pub revision: u64,
    pub offset: u64,
    pub size: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Debug)]
pub enum Blob {
    Local {
        data: Arc<[u8]>,
        digest: [u8; 32],
    },
    Stored(Span),
    Chunks {
        parts: Arc<[Blob]>,
        size: u64,
        digest: [u8; 32],
    },
}

impl Blob {
    pub fn size(&self) -> u64 {
        match self {
            Self::Local { data, .. } => data.len() as u64,
            Self::Stored(span) => span.size,
            Self::Chunks { size, .. } => *size,
        }
    }

    pub fn digest(&self) -> [u8; 32] {
        match self {
            Self::Local { digest, .. } => *digest,
            Self::Stored(span) => span.digest,
            Self::Chunks { digest, .. } => *digest,
        }
    }

    /// Returns the ordered pieces of a chunked file, or the whole blob as one piece.
    pub fn parts(&self) -> &[Blob] {
        match self {
            Self::Chunks { parts, .. } => parts,
            whole => std::slice::from_ref(whole),
        }
    }
}

impl PartialEq for Blob {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Chunks {
                    parts: left,
                    size: left_size,
                    ..
                },
                Self::Chunks {
                    parts: right,
                    size: right_size,
                    ..
                },
            ) => left_size == right_size && left == right,
            (Self::Chunks { .. }, _) | (_, Self::Chunks { .. }) => false,
            _ => self.size() == other.size() && self.digest() == other.digest(),
        }
    }
}

impl Eq for Blob {}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Entry {
    Directory,
    File { blob: Blob, executable: bool },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Snapshot {
    pub revision: u64,
    pub author: String,
    pub tree: Tree,
}

impl Snapshot {
    pub fn empty() -> Self {
        Self {
            revision: 0,
            author: String::new(),
            tree: Tree::new(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectError {
    InvalidPath(String),
    InvalidAuthor,
    MissingDirectory(String),
    InvalidSpan(String),
    InvalidLayout(String),
    FileTooLarge(String),
    TooManyChunks,
    TooManyEntries,
    PendingTooLarge,
    InvalidPreviousEntry(String),
    StructuralConflict(String),
    ConflictPathTooLong(String),
}

impl fmt::Display for ProjectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath(path) => write!(formatter, "invalid project path {path:?}"),
            Self::InvalidAuthor => formatter.write_str("invalid project author"),
            Self::MissingDirectory(path) => {
                write!(
                    formatter,
                    "project entry {path:?} requires a parent directory"
                )
            }
            Self::InvalidSpan(path) => write!(formatter, "invalid blob span for {path:?}"),
            Self::InvalidLayout(path) => write!(formatter, "invalid chunk layout for {path:?}"),
            Self::FileTooLarge(path) => {
                write!(formatter, "project file {path:?} exceeds its size limit")
            }
            Self::TooManyChunks => write!(formatter, "project exceeds {MAX_CHUNKS} chunks"),
            Self::TooManyEntries => write!(formatter, "project exceeds {MAX_ENTRIES} entries"),
            Self::PendingTooLarge => {
                write!(
                    formatter,
                    "pending project files exceed {MAX_PENDING_BYTES} bytes"
                )
            }
            Self::InvalidPreviousEntry(path) => {
                write!(
                    formatter,
                    "previous entry {path:?} exceeds measured project usage"
                )
            }
            Self::StructuralConflict(path) => {
                write!(formatter, "incompatible project changes at {path:?}")
            }
            Self::ConflictPathTooLong(path) => {
                write!(formatter, "no valid conflict sibling for {path:?}")
            }
        }
    }
}

impl std::error::Error for ProjectError {}

pub fn validate_path(path: &str) -> Result<(), ProjectError> {
    validate_path_components(path, path.split('/'))
}

fn validate_path_components<'a>(
    path: &str,
    mut components: impl Iterator<Item = &'a str>,
) -> Result<(), ProjectError> {
    if path.len() > MAX_PATH_BYTES
        || components.any(|component| validate_filename(component).is_err())
    {
        return Err(ProjectError::InvalidPath(path.to_owned()));
    }
    Ok(())
}

pub fn validate_author(author: &str) -> Result<(), ProjectError> {
    if author.is_empty()
        || author.len() > MAX_AUTHOR_BYTES
        || matches!(author, "." | "..")
        || !author
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
    {
        return Err(ProjectError::InvalidAuthor);
    }
    Ok(())
}

/// Validates the layout, spans, and size of a blob.
pub fn validate_blob(blob: &Blob) -> Result<(), ProjectError> {
    if validate_blob_layout(blob, "")? > MAX_PENDING_BYTES {
        return Err(ProjectError::PendingTooLarge);
    }
    Ok(())
}

fn validate_blob_layout(blob: &Blob, path: &str) -> Result<usize, ProjectError> {
    let Blob::Chunks { parts, size, .. } = blob else {
        if blob.size() > MAX_WHOLE_BYTES as u64 {
            return Err(ProjectError::FileTooLarge(path.to_owned()));
        }
        return validate_leaf(blob, path);
    };
    if *size > MAX_FILE_BYTES as u64 || parts.len() > MAX_FILE_BYTES / CHUNK_BYTES {
        return Err(ProjectError::FileTooLarge(path.to_owned()));
    }
    if parts.len() < 2 {
        return Err(ProjectError::InvalidLayout(path.to_owned()));
    }

    let mut actual_size = 0;
    let mut pending = 0;
    for (index, part) in parts.iter().enumerate() {
        let part_size = part.size();
        if part_size == 0
            || part_size > CHUNK_BYTES as u64
            || (index + 1 < parts.len() && part_size != CHUNK_BYTES as u64)
        {
            return Err(ProjectError::InvalidLayout(path.to_owned()));
        }
        pending += validate_leaf(part, path)?;
        actual_size += part_size;
    }
    if actual_size != *size {
        return Err(ProjectError::InvalidLayout(path.to_owned()));
    }
    Ok(pending)
}

fn validate_leaf(blob: &Blob, path: &str) -> Result<usize, ProjectError> {
    match blob {
        Blob::Local { data, .. } => Ok(data.len()),
        Blob::Stored(span) => {
            if span.revision == 0
                || !span
                    .offset
                    .checked_add(span.size)
                    .is_some_and(|end| end <= MAX_PENDING_BYTES as u64)
            {
                return Err(ProjectError::InvalidSpan(path.to_owned()));
            }
            Ok(0)
        }
        Blob::Chunks { .. } => Err(ProjectError::InvalidLayout(path.to_owned())),
    }
}

pub fn validate_tree(tree: &Tree) -> Result<(), ProjectError> {
    TreeUsage::validate(tree).map(|_| ())
}

#[derive(Clone, Copy, Default)]
pub struct TreeUsage {
    entries: usize,
    chunks: usize,
    pending: usize,
}

impl TreeUsage {
    pub fn validate(tree: &Tree) -> Result<Self, ProjectError> {
        let mut usage = Self {
            entries: tree.len(),
            ..Self::default()
        };
        usage.check()?;
        let mut validated_parent = None;
        for (path, entry) in tree {
            if let Some((parent, leaf)) = path.rsplit_once('/') {
                if validated_parent != Some(parent) {
                    if tree.get(parent) != Some(&Entry::Directory) {
                        validate_path(path)?;
                        return Err(ProjectError::MissingDirectory(path.clone()));
                    }
                    validated_parent = Some(parent);
                }
                validate_path_components(path, std::iter::once(leaf))?;
            } else {
                validate_path(path)?;
            }
            let (chunks, pending) = entry_usage(path, entry)?;
            usage.chunks += chunks;
            usage.pending += pending;
            usage.check()?;
        }
        Ok(usage)
    }

    /// Checks the budget after replacing an entry from the measured tree or inserting a new one.
    pub fn replacing(
        self,
        path: &str,
        previous: Option<&Entry>,
        entry: &Entry,
    ) -> Result<Self, ProjectError> {
        let (old_chunks, old_pending) = previous
            .map(|entry| entry_usage(path, entry))
            .transpose()?
            .unwrap_or_default();
        let invalid_previous = || ProjectError::InvalidPreviousEntry(path.to_owned());
        let retained_chunks = self
            .chunks
            .checked_sub(old_chunks)
            .ok_or_else(invalid_previous)?;
        let retained_pending = self
            .pending
            .checked_sub(old_pending)
            .ok_or_else(invalid_previous)?;
        let (chunks, pending) = entry_usage(path, entry)?;
        let next = Self {
            entries: self.entries + usize::from(previous.is_none()),
            chunks: retained_chunks + chunks,
            pending: retained_pending + pending,
        };
        next.check()?;
        Ok(next)
    }

    fn check(self) -> Result<(), ProjectError> {
        if self.entries > MAX_ENTRIES {
            return Err(ProjectError::TooManyEntries);
        }
        if self.pending > MAX_PENDING_BYTES {
            return Err(ProjectError::PendingTooLarge);
        }
        if self.chunks > MAX_CHUNKS {
            return Err(ProjectError::TooManyChunks);
        }
        Ok(())
    }
}

fn entry_usage(path: &str, entry: &Entry) -> Result<(usize, usize), ProjectError> {
    match entry {
        Entry::File { blob, .. } => {
            let chunks = match blob {
                Blob::Chunks { parts, .. } => parts.len(),
                _ => 0,
            };
            Ok((chunks, validate_blob_layout(blob, path)?))
        }
        Entry::Directory => Ok((0, 0)),
    }
}

/// Identifies an uncontested sparse file merge against a validated working tree.
/// Other shapes and conflicts need the general merge.
pub fn sparse_file_update<'a>(
    base: &Tree,
    desired: &'a Tree,
    working: &Tree,
) -> Result<Option<(&'a str, &'a Entry)>, ProjectError> {
    let mut files = desired
        .iter()
        .filter(|(_, entry)| matches!(entry, Entry::File { .. }));
    let Some((path, entry)) = files.next() else {
        return Ok(None);
    };
    if files.next().is_some()
        || matches!(base.get(path), Some(Entry::Directory))
        || base.get(path) != working.get(path)
        || base.len() + usize::from(!base.contains_key(path)) != desired.len()
        || desired.iter().any(|(name, context)| {
            name != path && (base.get(name) != Some(context) || working.get(name) != Some(context))
        })
    {
        return Ok(None);
    }
    validate_tree(base)?;
    validate_tree(desired)?;
    Ok(Some((path, entry)))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Merge {
    pub tree: Tree,
    pub conflicts: Vec<String>,
}

pub fn merge(
    base: &Tree,
    local: &Tree,
    remote: &Tree,
    author: &str,
) -> Result<Merge, ProjectError> {
    merge_with_occupancy(base, local, remote, author, |_| Ok(false)).map_err(domain_error)
}

#[derive(Debug)]
pub enum MergeError<E> {
    Domain(ProjectError),
    Occupancy(E),
}

impl<E> From<ProjectError> for MergeError<E> {
    fn from(error: ProjectError) -> Self {
        Self::Domain(error)
    }
}

fn domain_error(error: MergeError<Infallible>) -> ProjectError {
    match error {
        MergeError::Domain(error) => error,
        MergeError::Occupancy(error) => match error {},
    }
}

/// Merges projected trees, consulting additional occupied names for conflicts.
pub fn merge_with_occupancy<E>(
    base: &Tree,
    local: &Tree,
    remote: &Tree,
    author: &str,
    mut occupied: impl FnMut(&str) -> Result<bool, E>,
) -> Result<Merge, MergeError<E>> {
    validate_author(author)?;
    validate_tree(base)?;
    validate_tree(local)?;
    validate_tree(remote)?;

    let paths: BTreeSet<&str> = base
        .keys()
        .chain(local.keys())
        .chain(remote.keys())
        .map(String::as_str)
        .collect();
    let mut tree = Tree::new();
    let mut conflicts = Vec::new();
    let mut siblings = ConflictNames::new(author);
    for &path in &paths {
        let original = base.get(path);
        let ours = local.get(path);
        let theirs = remote.get(path);
        let merged = if ours == theirs || ours == original {
            theirs
        } else if theirs == original {
            ours
        } else {
            match (ours, theirs) {
                (Some(file @ Entry::File { .. }), Some(Entry::File { .. }) | None) => {
                    let sibling = siblings.allocate(path, |name| {
                        if paths.contains(name) || tree.contains_key(name) {
                            Ok(true)
                        } else {
                            occupied(name).map_err(MergeError::Occupancy)
                        }
                    })?;
                    tree.insert(sibling.clone(), file.clone());
                    conflicts.push(sibling);
                }
                (None, Some(Entry::File { .. })) => {}
                _ => return Err(ProjectError::StructuralConflict(path.to_owned()).into()),
            }
            theirs
        };
        if let Some(entry) = merged {
            tree.insert(path.to_owned(), entry.clone());
        }
    }
    validate_tree(&tree).map_err(|error| match error {
        ProjectError::MissingDirectory(path) => ProjectError::StructuralConflict(path),
        other => other,
    })?;
    Ok(Merge { tree, conflicts })
}

pub fn merge_file(
    base: &Tree,
    local: &Tree,
    remote: &Tree,
    author: &str,
) -> Result<Merge, ProjectError> {
    merge_file_with_occupancy(base, local, remote, author, |_| Ok(false)).map_err(domain_error)
}

/// Merges a staged file and checks conflict names outside the supplied projection.
pub fn merge_file_with_occupancy<E>(
    base: &Tree,
    local: &Tree,
    remote: &Tree,
    author: &str,
    mut occupied: impl FnMut(&str) -> Result<bool, E>,
) -> Result<Merge, MergeError<E>> {
    let error = match merge_with_occupancy(base, local, remote, author, &mut occupied) {
        Err(MergeError::Domain(
            error @ (ProjectError::StructuralConflict(_) | ProjectError::ConflictPathTooLong(_)),
        )) => error.into(),
        result => return result,
    };
    let mut changed = local
        .iter()
        .filter(|(path, entry)| base.get(*path) != Some(entry));
    let Some((path, file @ Entry::File { .. })) = changed.next() else {
        return Err(error);
    };
    if changed.next().is_some()
        || matches!(base.get(path), Some(Entry::Directory))
        || base.keys().any(|path| !local.contains_key(path))
    {
        return Err(error);
    }

    let basename = path.rsplit('/').next().unwrap_or(path);
    let recovery = ConflictNames::new(author).allocate(basename, |name| {
        if base.contains_key(name) || local.contains_key(name) || remote.contains_key(name) {
            Ok(true)
        } else {
            occupied(name).map_err(MergeError::Occupancy)
        }
    })?;
    let mut tree = remote.clone();
    tree.insert(recovery.clone(), file.clone());
    validate_tree(&tree)?;
    Ok(Merge {
        tree,
        conflicts: vec![recovery],
    })
}

struct ConflictNames {
    suffix: String,
    next_number: BTreeMap<String, usize>,
}

impl ConflictNames {
    fn new(author: &str) -> Self {
        Self {
            suffix: format!(".conflict-{author}"),
            next_number: BTreeMap::new(),
        }
    }

    fn allocate<E>(
        &mut self,
        path: &str,
        mut taken: impl FnMut(&str) -> Result<bool, MergeError<E>>,
    ) -> Result<String, MergeError<E>> {
        let directory_end = path.rfind('/').map_or(0, |index| index + 1);
        let budget = MAX_FILENAME_BYTES.min(MAX_PATH_BYTES - directory_end);
        let Some(stem_budget) = budget.checked_sub(self.suffix.len()) else {
            return Err(ProjectError::ConflictPathTooLong(path.to_owned()).into());
        };
        let directory = &path[..directory_end];
        let stem = &path[directory_end..];
        let candidate = format!("{directory}{}{}", truncate(stem, stem_budget), self.suffix);
        if !taken(&candidate)? {
            return Ok(candidate);
        }

        let mut number = 2;
        loop {
            let digits = number.to_string().len();
            let Some(stem_budget) = stem_budget.checked_sub(digits + 1) else {
                return Err(ProjectError::ConflictPathTooLong(path.to_owned()).into());
            };
            let prefix = format!("{directory}{}{}-", truncate(stem, stem_budget), self.suffix);
            let next = self.next_number.entry(prefix.clone()).or_insert(2);
            number = number.max(*next);
            if number.to_string().len() != digits {
                continue;
            }
            *next = number + 1;
            let candidate = format!("{prefix}{number}");
            if !taken(&candidate)? {
                return Ok(candidate);
            }
            number += 1;
        }
    }
}

fn truncate(value: &str, bytes: usize) -> &str {
    &value[..value.floor_char_boundary(bytes)]
}
