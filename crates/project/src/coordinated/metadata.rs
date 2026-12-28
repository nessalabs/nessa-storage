use std::collections::HashMap;

use crate::view::WeakProjectView;
use crate::{Entry, ProjectView, Workspace};

use super::directory::Cursor;
use super::engine::{State, kind};
use super::{Attr, Fault, Kind};

const MAX_CACHED_PATHS: usize = 256;
const MAX_CACHED_CURSORS: usize = 32;

#[derive(Default)]
pub(super) struct Metadata {
    view: Option<WeakProjectView>,
    paths: HashMap<String, Option<Facts>>,
    cursors: HashMap<String, Cursor>,
}

#[derive(Clone, Copy)]
pub(super) struct Facts {
    pub(super) kind: Kind,
    size: u64,
    executable: bool,
}

impl From<&Entry> for Facts {
    fn from(entry: &Entry) -> Self {
        let (size, executable) = match entry {
            Entry::Directory => (0, true),
            Entry::File { blob, executable } => (blob.size(), *executable),
        };
        Self {
            kind: kind(entry),
            size,
            executable,
        }
    }
}

impl Metadata {
    pub(super) fn get(&mut self, view: &ProjectView, path: &str) -> Result<Option<Facts>, Fault> {
        self.reset_for_view(view);
        if let Some(facts) = self.paths.get(path) {
            return Ok(*facts);
        }
        let facts = view.get(path)?.as_ref().map(Facts::from);
        if self.paths.len() == MAX_CACHED_PATHS {
            self.paths.clear();
        }
        self.paths.insert(path.to_owned(), facts);
        Ok(facts)
    }

    pub(super) fn first_cursor(&mut self, view: &ProjectView, path: &str) -> Option<Cursor> {
        self.reset_for_view(view);
        self.cursors.get(path).cloned()
    }

    pub(super) fn remember_first_cursor(
        &mut self,
        view: &ProjectView,
        path: &str,
        cursor: &Cursor,
    ) {
        self.reset_for_view(view);
        if self.cursors.contains_key(path) {
            return;
        }
        if self.cursors.len() == MAX_CACHED_CURSORS {
            self.cursors.clear();
        }
        self.cursors.insert(path.to_owned(), cursor.clone());
    }

    fn reset_for_view(&mut self, view: &ProjectView) {
        if !self
            .view
            .as_ref()
            .is_some_and(|cached| cached.matches(view))
        {
            self.paths.clear();
            self.cursors.clear();
            self.view = Some(view.downgrade());
        }
    }
}

impl State {
    pub(super) fn current_attr(&mut self, workspace: &Workspace, ino: u64) -> Result<Attr, Fault> {
        let facts = match self.registry.path(ino)? {
            Some(path) => self
                .metadata
                .get(&workspace.view(), path)?
                .ok_or(Fault::Stale)?,
            None => Facts::from(&self.registry.detached(ino).ok_or(Fault::Stale)?.entry),
        };
        self.attr_for(ino, facts)
    }

    pub(super) fn attr_for(&self, ino: u64, facts: Facts) -> Result<Attr, Fault> {
        Ok(Attr {
            ino,
            kind: facts.kind,
            size: facts.size,
            executable: facts.executable,
            linked: self.registry.path(ino)?.is_some(),
            generation: self.registry.generation(ino)?,
        })
    }
}
