use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use nessa_storage_core::identity::INODE_HINT_BIT;

use crate::{Entry, ProjectView, Workspace};

use super::engine::{Handle, State};
use super::metadata::{Facts, Metadata};
use super::names::parent_name;
use super::{Fault, Kind, Response, Row, WINDOW};

const FIRST_CHILD: u64 = 2;
const MAX_PINNED_VIEWS: usize = 8;

pub(super) struct Directory {
    view: ProjectView,
    path: String,
    parent: u64,
    cursor: Cursor,
    hints: RandomState,
}

#[derive(Clone)]
pub(super) struct Cursor {
    start: u64,
    entries: Arc<[(String, Facts)]>,
    exhausted: bool,
    seeded: bool,
}

impl State {
    pub(super) fn open_directory(
        &mut self,
        workspace: &Workspace,
        session: u64,
        ino: u64,
    ) -> Result<Response, Fault> {
        let view = workspace.view();
        let path = self.directory_path(&view, ino)?.to_owned();
        self.check_view_budget(&view)?;
        let attr = self.attr(ino, &Entry::Directory)?;
        let parent = parent_name(&path).to_owned();
        let cursor = self.metadata.first_cursor(&view, &path);
        let metadata = &mut self.metadata;
        let mut rows = None;
        let handle = self.registry.open_dir(session, ino, &parent, |parent| {
            let warm = cursor.is_some();
            let mut directory = Directory {
                view,
                path,
                parent,
                cursor: cursor.unwrap_or_else(Cursor::new),
                hints: RandomState::new(),
            };
            rows = warm.then(|| {
                directory.seed_page(metadata);
                directory.rows(ino, 0, &directory.cursor.entries)
            });
            Handle::Directory(directory)
        })?;
        Ok(Response::Directory { attr, handle, rows })
    }

    fn check_view_budget(&self, view: &ProjectView) -> Result<(), Fault> {
        let mut pinned: Vec<&ProjectView> = Vec::new();
        for handle in self.registry.handles() {
            let Handle::Directory(dir) = handle else {
                continue;
            };
            if dir.view.same_snapshot(view) {
                return Ok(());
            }
            if !pinned.iter().any(|other| dir.view.same_snapshot(other)) {
                pinned.push(&dir.view);
            }
        }
        if pinned.len() >= MAX_PINNED_VIEWS {
            return Err(Fault::Full);
        }
        Ok(())
    }

    pub(super) fn read_directory(
        &mut self,
        workspace: &Workspace,
        session: u64,
        ino: u64,
        handle: u64,
        offset: u64,
    ) -> Result<Response, Fault> {
        let Handle::Directory(dir) = self.registry.handle_mut(session, ino, handle)? else {
            return Err(Fault::NotDirectory);
        };
        let rows = dir.read(ino, offset)?;
        let seed_page = !rows.is_empty() && !dir.cursor.seeded;
        if (seed_page || offset == 0) && dir.view.same_snapshot(&workspace.view()) {
            if seed_page {
                dir.seed_page(&mut self.metadata);
            }
            if offset == 0 {
                self.metadata
                    .remember_first_cursor(&dir.view, &dir.path, &dir.cursor);
            }
        }
        Ok(Response::Rows(rows))
    }
}

impl Directory {
    fn seed_page(&mut self, metadata: &mut Metadata) {
        metadata.remember_page(&self.view, &self.path, &self.cursor.entries);
        self.cursor.seeded = true;
    }

    fn read(&mut self, ino: u64, offset: u64) -> Result<Vec<Row>, Fault> {
        if offset >= self.view.len() as u64 + FIRST_CHILD {
            return Ok(Vec::new());
        }
        let child_offset = offset.max(FIRST_CHILD);
        let mut cursor = if child_offset < self.cursor.start {
            Cursor::new()
        } else {
            self.cursor.clone()
        };
        let entries = cursor.remainder(&self.view, &self.path, child_offset)?;
        let rows = self.rows(ino, offset, entries);
        self.cursor = cursor;
        Ok(rows)
    }

    fn rows(&self, ino: u64, offset: u64, entries: &[(String, Facts)]) -> Vec<Row> {
        let mut rows = Vec::new();
        for (name, ino) in [(".", ino), ("..", self.parent)]
            .into_iter()
            .skip(offset.min(FIRST_CHILD) as usize)
        {
            rows.push(Row {
                ino,
                name: name.to_owned(),
                kind: Kind::Directory,
            });
        }
        rows.extend(entries.iter().map(|(name, facts)| Row {
            ino: INODE_HINT_BIT | (self.hints.hash_one(name) & (INODE_HINT_BIT - 1)),
            name: name.clone(),
            kind: facts.kind,
        }));
        rows
    }
}

impl Cursor {
    fn new() -> Self {
        Self {
            start: FIRST_CHILD,
            entries: Arc::default(),
            exhausted: false,
            seeded: false,
        }
    }

    fn remainder(
        &mut self,
        view: &ProjectView,
        path: &str,
        offset: u64,
    ) -> Result<&[(String, Facts)], Fault> {
        while offset >= self.start + self.entries.len() as u64 {
            if self.exhausted {
                return Ok(&[]);
            }
            let after = self.entries.last().map(|(name, _)| name.as_str());
            let limit = if after.is_some() {
                WINDOW
            } else {
                WINDOW - FIRST_CHILD as usize
            };
            let next = view.children(path, after, limit)?;
            self.exhausted = next.len() < limit;
            if next.is_empty() {
                return Ok(&[]);
            }
            self.start += self.entries.len() as u64;
            self.seeded = false;
            self.entries = next
                .into_iter()
                .map(|(name, entry)| (name, Facts::from(&entry)))
                .collect();
        }
        Ok(&self.entries[(offset - self.start) as usize..])
    }
}
