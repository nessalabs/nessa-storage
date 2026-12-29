use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use crate::view::{VisibleDirectory, WeakProjectView};
use crate::{Entry, ProjectView, Workspace};

use super::directory::Cursor;
use super::engine::{State, kind};
use super::names::parent_name;
use super::{Attr, Fault, Kind, WINDOW};

const MAX_CACHED_PATHS: usize = WINDOW + 2;
const MAX_CACHED_CURSORS: usize = 32;

#[derive(Default)]
pub(super) struct Metadata {
    view: Option<WeakProjectView>,
    paths: HashMap<Arc<str>, CachedPath>,
    path_order: VecDeque<Arc<str>>,
    cursors: HashMap<String, Cursor>,
}

struct CachedPath {
    facts: Option<Facts>,
    directory: Option<VisibleDirectory>,
}

#[derive(Clone, Copy)]
pub(super) struct Facts {
    pub(super) kind: Kind,
    pub(super) size: u64,
    pub(super) executable: bool,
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
        self.resolve(view, path, None)
    }

    pub(super) fn get_child(
        &mut self,
        view: &ProjectView,
        parent: &str,
        path: &str,
    ) -> Result<Option<Facts>, Fault> {
        self.resolve(view, path, Some(parent))
    }

    fn resolve(
        &mut self,
        view: &ProjectView,
        path: &str,
        parent: Option<&str>,
    ) -> Result<Option<Facts>, Fault> {
        self.reset_for_view(view);
        if let Some(cached) = self.paths.get(path) {
            return Ok(cached.facts);
        }
        let directory = if let Some((parent, cached)) =
            parent.and_then(|parent| self.paths.get_mut(parent).map(|cached| (parent, cached)))
        {
            if cached.directory.is_none() {
                cached.directory = view
                    .resolve_metadata(&Arc::from(parent), None)?
                    .and_then(|(_, directory)| directory);
            }
            cached.directory.as_ref()
        } else {
            None
        };
        let path = Arc::from(path);
        let (facts, directory) = view
            .resolve_metadata(&path, directory)?
            .map_or((None, None), |(entry, directory)| {
                (Some(Facts::from(&entry)), directory)
            });
        self.insert_path(path, facts, directory);
        Ok(facts)
    }

    pub(super) fn remember_page(
        &mut self,
        view: &ProjectView,
        path: &str,
        entries: &[(String, Facts)],
    ) {
        self.reset_for_view(view);
        let directory = Facts::from(&Entry::Directory);
        let mut page = Vec::with_capacity(entries.len() + 2);
        let mut take_path = |path: Arc<str>, facts| {
            let directory = self.paths.remove(&path).and_then(|cached| cached.directory);
            (path, facts, directory)
        };
        if !path.is_empty() {
            page.push(take_path(Arc::from(parent_name(path)), directory));
        }
        page.push(take_path(Arc::from(path), directory));
        let prefix = if path.is_empty() {
            String::new()
        } else {
            format!("{path}/")
        };
        page.extend(
            entries
                .iter()
                .map(|(name, facts)| take_path(Arc::from(format!("{prefix}{name}")), *facts)),
        );
        self.path_order.retain(|path| self.paths.contains_key(path));
        for (path, facts, directory) in page {
            self.insert_path(path, Some(facts), directory);
        }
    }

    fn insert_path(
        &mut self,
        path: Arc<str>,
        facts: Option<Facts>,
        directory: Option<VisibleDirectory>,
    ) {
        if self.paths.len() == MAX_CACHED_PATHS {
            let oldest = self.path_order.pop_front().expect("full path cache");
            self.paths.remove(&oldest);
        }
        self.path_order.push_back(path.clone());
        self.paths.insert(path, CachedPath { facts, directory });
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
            self.path_order.clear();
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
