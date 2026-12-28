use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use crate::{MAX_FILENAME_BYTES, validate_filename};

pub const CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_CHUNKS: usize = 65_536;
pub const MAX_FILE_BYTES: usize = 256 * 1024 * 1024;
pub const MAX_WHOLE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_PENDING_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_ENTRIES: usize = 16_384;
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
    if path.len() > MAX_PATH_BYTES
        || path
            .split('/')
            .any(|component| validate_filename(component).is_err())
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
    if tree.len() > MAX_ENTRIES {
        return Err(ProjectError::TooManyEntries);
    }
    let mut pending = 0;
    let mut chunks = 0;
    for (path, entry) in tree {
        validate_path(path)?;
        if let Some((parent, _)) = path.rsplit_once('/')
            && tree.get(parent) != Some(&Entry::Directory)
        {
            return Err(ProjectError::MissingDirectory(path.clone()));
        }
        let Entry::File { blob, .. } = entry else {
            continue;
        };
        pending += validate_blob_layout(blob, path)?;
        if pending > MAX_PENDING_BYTES {
            return Err(ProjectError::PendingTooLarge);
        }
        if let Blob::Chunks { parts, .. } = blob {
            chunks += parts.len();
            if chunks > MAX_CHUNKS {
                return Err(ProjectError::TooManyChunks);
            }
        }
    }
    Ok(())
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
                    let sibling = siblings
                        .allocate(path, |name| paths.contains(name) || tree.contains_key(name))?;
                    tree.insert(sibling.clone(), file.clone());
                    conflicts.push(sibling);
                }
                (None, Some(Entry::File { .. })) => {}
                _ => return Err(ProjectError::StructuralConflict(path.to_owned())),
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
    let error = match merge(base, local, remote, author) {
        Err(
            error @ (ProjectError::StructuralConflict(_) | ProjectError::ConflictPathTooLong(_)),
        ) => error,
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
        base.contains_key(name) || local.contains_key(name) || remote.contains_key(name)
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

    fn allocate(
        &mut self,
        path: &str,
        taken: impl Fn(&str) -> bool,
    ) -> Result<String, ProjectError> {
        let directory_end = path.rfind('/').map_or(0, |index| index + 1);
        let budget = MAX_FILENAME_BYTES.min(MAX_PATH_BYTES - directory_end);
        let Some(stem_budget) = budget.checked_sub(self.suffix.len()) else {
            return Err(ProjectError::ConflictPathTooLong(path.to_owned()));
        };
        let directory = &path[..directory_end];
        let stem = &path[directory_end..];
        let candidate = format!("{directory}{}{}", truncate(stem, stem_budget), self.suffix);
        if !taken(&candidate) {
            return Ok(candidate);
        }

        let mut number = 2;
        loop {
            let digits = number.to_string().len();
            let Some(stem_budget) = stem_budget.checked_sub(digits + 1) else {
                return Err(ProjectError::ConflictPathTooLong(path.to_owned()));
            };
            let prefix = format!("{directory}{}{}-", truncate(stem, stem_budget), self.suffix);
            let next = self.next_number.entry(prefix.clone()).or_insert(2);
            number = number.max(*next);
            if number.to_string().len() != digits {
                continue;
            }
            *next = number + 1;
            let candidate = format!("{prefix}{number}");
            if !taken(&candidate) {
                return Ok(candidate);
            }
            number += 1;
        }
    }
}

fn truncate(value: &str, bytes: usize) -> &str {
    &value[..value.floor_char_boundary(bytes)]
}
