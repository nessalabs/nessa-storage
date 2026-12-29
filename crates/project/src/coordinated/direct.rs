mod scan;

use crate::{Blob, Entry, ProjectView, Workspace, validate_path};

use super::engine::State;
use super::names::parent_name;
use super::{Fault, Kind, MAX_IO};

pub(super) use scan::SearchCache;

pub const MAX_NEEDLE_BYTES: usize = 4096;
pub const MAX_SEARCH_PATHS: usize = 32;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DirectRequest {
    List {
        path: String,
    },
    Cat {
        path: String,
        offset: u64,
        length: Option<u64>,
    },
    Search {
        needle: Vec<u8>,
        paths: Vec<String>,
    },
    Put {
        path: String,
        data: Vec<u8>,
        create_only: bool,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Item<'a> {
    Listing {
        path: &'a str,
        kind: Kind,
        size: u64,
        executable: bool,
    },
    Match(&'a str),
    Bytes(&'a [u8]),
}

pub trait Output {
    fn emit(&mut self, item: Item<'_>) -> Result<(), Fault>;

    fn check(&mut self) -> Result<(), Fault> {
        Ok(())
    }
}

impl DirectRequest {
    pub fn validate(&self) -> Result<(), Fault> {
        match self {
            Self::List { path } if path.is_empty() => Ok(()),
            Self::List { path } => checked_path(path),
            Self::Cat {
                path,
                offset,
                length,
            } => {
                if length.is_some_and(|length| offset.checked_add(length).is_none()) {
                    return Err(Fault::Invalid);
                }
                checked_path(path)
            }
            Self::Search { needle, paths } => {
                if needle.is_empty() {
                    return Err(Fault::Invalid);
                }
                if needle.len() > MAX_NEEDLE_BYTES || paths.len() > MAX_SEARCH_PATHS {
                    return Err(Fault::TooLarge);
                }
                paths.iter().try_for_each(|path| checked_path(path))
            }
            Self::Put { path, data, .. } => {
                if data.len() > MAX_IO {
                    return Err(Fault::TooLarge);
                }
                checked_path(path)
            }
        }
    }
}

fn checked_path(path: &str) -> Result<(), Fault> {
    validate_path(path).map_err(|_| Fault::Invalid)
}

pub(super) fn run_scan(
    view: &ProjectView,
    workspace: &Workspace,
    cache: &SearchCache,
    request: &DirectRequest,
    output: &mut dyn Output,
) -> Result<(), Fault> {
    scan::run(view, workspace, cache, request, output)
}

pub(super) struct Target {
    pub(super) ino: Option<u64>,
    parent: Option<u64>,
    executable: bool,
}

impl State {
    pub(super) fn put_target(
        &self,
        workspace: &Workspace,
        path: &str,
        create_only: bool,
    ) -> Result<Target, Fault> {
        let view = workspace.view();
        let parent = parent_name(path);
        match view.get(parent)? {
            Some(Entry::Directory) => {}
            Some(Entry::File { .. }) => return Err(Fault::NotDirectory),
            None => return Err(Fault::Missing),
        }
        let executable = match view.get(path)? {
            Some(_) if create_only => return Err(Fault::Exists),
            Some(Entry::Directory) => return Err(Fault::IsDirectory),
            Some(Entry::File { executable, .. }) => executable,
            None => false,
        };
        Ok(Target {
            ino: self.registry.ino(path),
            parent: self.registry.ino(parent),
            executable,
        })
    }

    pub(super) fn put(
        &mut self,
        workspace: &Workspace,
        path: &str,
        blob: Blob,
        target: Target,
    ) -> Result<(), Fault> {
        let generation = self.next_generation()?;
        workspace.edit_paths(&[path], &[], |tree| {
            tree.insert(
                path.to_owned(),
                Entry::File {
                    blob,
                    executable: target.executable,
                },
            );
            Ok(())
        })?;
        self.changed(generation, target.parent.into_iter().chain(target.ino));
        Ok(())
    }
}
