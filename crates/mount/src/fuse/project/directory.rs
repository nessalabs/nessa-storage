use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::io;
use std::sync::{Arc, Mutex};

use fuser::{FileHandle, FileType, INodeNo};
use nessa_storage_project::ProjectView;

use super::{Project, kind};

const WINDOW_ENTRIES: usize = 256;
const FIRST_CHILD: u64 = 2;
pub(super) const INODE_HINT_BIT: u64 = 1 << 62;

pub(super) struct Directory {
    view: ProjectView,
    path: String,
    pub(super) ino: INodeNo,
    pub(super) parent: INodeNo,
    cursor: Mutex<Cursor>,
    inode_hints: RandomState,
}

impl Directory {
    pub(super) fn new(
        view: ProjectView,
        path: String,
        ino: INodeNo,
        parent: INodeNo,
        inode_hints: RandomState,
    ) -> Self {
        Self {
            view,
            path,
            ino,
            parent,
            cursor: Mutex::new(Cursor::new()),
            inode_hints,
        }
    }

    pub(super) fn read(
        &self,
        mut offset: u64,
        mut add: impl FnMut(INodeNo, u64, FileType, &str) -> bool,
    ) -> io::Result<()> {
        if offset >= self.view.len() as u64 + FIRST_CHILD {
            return Ok(());
        }
        let mut saved = self.cursor.lock().unwrap();
        for (name, ino) in [(".", self.ino), ("..", self.parent)]
            .into_iter()
            .skip(offset.min(FIRST_CHILD) as usize)
        {
            if !add(ino, offset + 1, FileType::Directory, name) {
                return Ok(());
            }
            offset += 1;
        }

        let mut cursor = if offset < saved.start {
            Cursor::new()
        } else {
            saved.clone()
        };
        while let Some((name, kind)) = cursor.at(&self.view, &self.path, offset)? {
            let inode = INodeNo(
                INODE_HINT_BIT
                    | (self.inode_hints.hash_one((&self.path, name)) & (INODE_HINT_BIT - 1)),
            );
            if !add(inode, offset + 1, *kind, name) {
                break;
            }
            offset += 1;
        }
        *saved = cursor;
        Ok(())
    }
}

#[derive(Clone)]
struct Cursor {
    start: u64,
    entries: Arc<[(String, FileType)]>,
    exhausted: bool,
}

impl Cursor {
    fn new() -> Self {
        Self {
            start: FIRST_CHILD,
            entries: Arc::default(),
            exhausted: false,
        }
    }

    fn at(
        &mut self,
        view: &ProjectView,
        path: &str,
        offset: u64,
    ) -> io::Result<Option<&(String, FileType)>> {
        while offset >= self.start + self.entries.len() as u64 {
            if self.exhausted {
                return Ok(None);
            }
            let after = self.entries.last().map(|(name, _)| name.as_str());
            let next = view.children(path, after, WINDOW_ENTRIES)?;
            if next.is_empty() {
                self.exhausted = true;
                return Ok(None);
            }
            self.start += self.entries.len() as u64;
            self.entries = next
                .into_iter()
                .map(|(name, entry)| (name, kind(&entry)))
                .collect();
        }
        Ok(self.entries.get((offset - self.start) as usize))
    }
}

impl Project {
    pub(super) fn read_directory(
        &self,
        ino: INodeNo,
        id: FileHandle,
        offset: u64,
        add: impl FnMut(INodeNo, u64, FileType, &str) -> bool,
    ) -> io::Result<()> {
        let directory = self.state.lock().unwrap().directory(ino, id)?;
        directory.read(offset, add)
    }
}
