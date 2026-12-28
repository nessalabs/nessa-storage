use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use nessa_storage_core::identity::INODE_HINT_BIT;

use crate::{Entry, ProjectView, Workspace};

use super::engine::{Handle, State, kind};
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
struct Cursor {
    start: u64,
    entries: Arc<[(String, Kind)]>,
    exhausted: bool,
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
        let handle = self.registry.open_dir(session, ino, &parent, |parent| {
            Handle::Directory(Directory {
                view,
                path,
                parent,
                cursor: Cursor::new(),
                hints: RandomState::new(),
            })
        })?;
        Ok(Response::Opened { attr, handle })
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
        session: u64,
        ino: u64,
        handle: u64,
        offset: u64,
    ) -> Result<Response, Fault> {
        let Handle::Directory(dir) = self.registry.handle_mut(session, ino, handle)? else {
            return Err(Fault::NotDirectory);
        };
        dir.read(ino, offset).map(Response::Rows)
    }
}

impl Directory {
    fn read(&mut self, ino: u64, mut offset: u64) -> Result<Vec<Row>, Fault> {
        if offset >= self.view.len() as u64 + FIRST_CHILD {
            return Ok(Vec::new());
        }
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
            offset += 1;
        }
        let mut cursor = if offset < self.cursor.start {
            Cursor::new()
        } else {
            self.cursor.clone()
        };
        rows.extend(
            cursor
                .remainder(&self.view, &self.path, offset)?
                .iter()
                .map(|(name, kind)| Row {
                    ino: INODE_HINT_BIT | (self.hints.hash_one(name) & (INODE_HINT_BIT - 1)),
                    name: name.clone(),
                    kind: *kind,
                }),
        );
        self.cursor = cursor;
        Ok(rows)
    }
}

impl Cursor {
    fn new() -> Self {
        Self {
            start: FIRST_CHILD,
            entries: Arc::default(),
            exhausted: false,
        }
    }

    fn remainder(
        &mut self,
        view: &ProjectView,
        path: &str,
        offset: u64,
    ) -> Result<&[(String, Kind)], Fault> {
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
            if next.is_empty() {
                self.exhausted = true;
                return Ok(&[]);
            }
            self.start += self.entries.len() as u64;
            self.entries = next
                .into_iter()
                .map(|(name, entry)| (name, kind(&entry)))
                .collect();
        }
        Ok(&self.entries[(offset - self.start) as usize..])
    }
}
