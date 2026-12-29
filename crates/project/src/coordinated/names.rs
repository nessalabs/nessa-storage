use std::io::{self, ErrorKind};

use nessa_storage_core::{MAX_FILENAME_BYTES, validate_filename};

use crate::{Entry, MAX_PATH_BYTES, ProjectView, Tree, Workspace, local_blob, validate_path};

use super::engine::{State, kind};
use super::files::{Detached, check_access};
use super::{Access, Fault, Kind, Response};

impl State {
    pub(super) fn lookup(
        &mut self,
        workspace: &Workspace,
        session: u64,
        parent: u64,
        name: &str,
    ) -> Result<Response, Fault> {
        let view = workspace.view();
        let parent_path = self.registry.path(parent)?.ok_or(Fault::Stale)?;
        require_directory(
            self.metadata
                .get(&view, parent_path)?
                .map(|facts| facts.kind),
        )?;
        let path = match name {
            "." => parent_path.to_owned(),
            ".." => parent_name(parent_path).to_owned(),
            _ => child(parent_path, name)?,
        };
        let facts = match name {
            "." | ".." => self.metadata.get(&view, &path)?,
            _ => self.metadata.get_child(&view, parent_path, &path)?,
        };
        let Some(facts) = facts else {
            return match name {
                "." | ".." => Err(Fault::Missing),
                _ => Ok(Response::MissingChild),
            };
        };
        let ino = self.registry.bind(session, &path)?;
        self.attr_for(ino, facts).map(Response::Attr)
    }

    pub(super) fn create(
        &mut self,
        workspace: &Workspace,
        session: u64,
        target: (u64, &str),
        executable: bool,
        exclusive: bool,
        access: Access,
    ) -> Result<Response, Fault> {
        check_access(access)?;
        let (parent, name) = target;
        let view = workspace.view();
        let path = self.create_path(&view, parent, name)?;
        let before = view.get(&path)?;
        if before.is_some() && exclusive {
            return Err(Fault::Exists);
        }
        self.registry.check_bind(session, &path)?;
        self.registry.check_open(session)?;
        let created = before.is_none();
        let (entry, changed) = match before {
            Some(entry) => self.prepare_open(workspace, &path, entry, access)?,
            None => {
                let generation = self.next_generation()?;
                let entry = Entry::File {
                    blob: local_blob(Vec::new()),
                    executable,
                };
                insert(workspace, &path, &entry)?;
                (entry, Some(generation))
            }
        };
        let ino = self.registry.bind(session, &path)?;
        if let Some(generation) = changed {
            self.changed(
                generation,
                [ino].into_iter().chain(created.then_some(parent)),
            );
        }
        self.open_file(session, ino, access, &entry)
    }

    pub(super) fn create_path(
        &self,
        view: &ProjectView,
        parent: u64,
        name: &str,
    ) -> Result<String, Fault> {
        child(self.directory_path(view, parent)?, name)
    }

    pub(super) fn mkdir(
        &mut self,
        workspace: &Workspace,
        session: u64,
        parent: u64,
        name: &str,
    ) -> Result<Response, Fault> {
        let path = child(self.directory_path(&workspace.view(), parent)?, name)?;
        self.registry.check_bind(session, &path)?;
        let generation = self.next_generation()?;
        insert(workspace, &path, &Entry::Directory)?;
        let ino = self.registry.bind(session, &path)?;
        self.changed(generation, [parent, ino]);
        self.attr(ino, &Entry::Directory).map(Response::Attr)
    }

    pub(super) fn remove(
        &mut self,
        workspace: &Workspace,
        parent: u64,
        name: &str,
        directory: bool,
    ) -> Result<Response, Fault> {
        let view = workspace.view();
        let path = child(self.directory_path(&view, parent)?, name)?;
        let entry = view.get(&path)?.ok_or(Fault::Missing)?;
        let names = [&*path];
        let subtrees = match (&entry, directory) {
            (Entry::Directory, true) => {
                require_empty(&view, &path)?;
                &names[..]
            }
            (Entry::Directory, false) => return Err(Fault::IsDirectory),
            (Entry::File { .. }, true) => return Err(Fault::NotDirectory),
            (Entry::File { .. }, false) => &[],
        };
        let generation = self.next_generation()?;
        let ino = self.registry.ino(&path);
        let retained = self.retain_detached(ino, Some(entry))?;
        workspace.edit_paths(&names, subtrees, |tree| {
            tree.remove(&path).ok_or(ErrorKind::NotFound)?;
            Ok(())
        })?;
        self.registry.detach(&path, retained);
        self.changed(generation, [parent].into_iter().chain(ino));
        Ok(Response::Done)
    }

    pub(super) fn rename(
        &mut self,
        workspace: &Workspace,
        from: (u64, &str),
        to: (u64, &str),
        exclusive: bool,
    ) -> Result<Response, Fault> {
        let view = workspace.view();
        let source = child(self.directory_path(&view, from.0)?, from.1)?;
        let target = child(self.directory_path(&view, to.0)?, to.1)?;
        let moving = view.get(&source)?.ok_or(Fault::Missing)?;
        let replaced = view.get(&target)?;
        if exclusive && replaced.is_some() {
            return Err(Fault::Exists);
        }
        if source == target {
            return Ok(Response::Done);
        }
        if target
            .strip_prefix(&source)
            .is_some_and(|suffix| suffix.starts_with('/'))
        {
            return Err(Fault::Invalid);
        }
        match (&moving, &replaced) {
            (Entry::Directory, Some(Entry::Directory)) => require_empty(&view, &target)?,
            (Entry::Directory, Some(Entry::File { .. })) => return Err(Fault::NotDirectory),
            (Entry::File { .. }, Some(Entry::Directory)) => return Err(Fault::IsDirectory),
            _ => {}
        }

        let generation = self.next_generation()?;
        let replacing = self.registry.ino(&target);
        let moving_ino = self.registry.ino(&source);
        let retained = self.retain_detached(replacing, replaced)?;
        let paths = [&*source, &*target];
        let subtrees = if moving == Entry::Directory {
            &paths[..]
        } else {
            &[]
        };
        workspace.edit_paths(&paths, subtrees, |tree| {
            move_entries(tree, &source, &target, moving == Entry::Directory)
        })?;
        self.registry.rename(&source, &target, retained);
        self.changed(
            generation,
            [from.0, to.0]
                .into_iter()
                .chain(moving_ino)
                .chain(replacing),
        );
        Ok(Response::Done)
    }

    pub(super) fn directory_path<'a>(
        &'a self,
        view: &ProjectView,
        ino: u64,
    ) -> Result<&'a str, Fault> {
        let path = self.registry.path(ino)?.ok_or(Fault::Stale)?;
        require_directory(view.get(path)?.as_ref().map(kind))?;
        Ok(path)
    }

    fn retain_detached(
        &self,
        ino: Option<u64>,
        entry: Option<Entry>,
    ) -> Result<Option<Detached>, Fault> {
        entry
            .filter(|_| ino.is_some_and(|ino| self.registry.is_open(ino)))
            .map(|entry| self.prepare_detached(None, entry))
            .transpose()
    }
}

fn require_directory(kind: Option<Kind>) -> Result<(), Fault> {
    match kind {
        Some(Kind::Directory) => Ok(()),
        Some(Kind::File) => Err(Fault::NotDirectory),
        None => Err(Fault::Stale),
    }
}

pub(super) fn parent_name(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}

fn child(parent: &str, name: &str) -> Result<String, Fault> {
    if name.len() > MAX_FILENAME_BYTES {
        return Err(Fault::TooLarge);
    }
    validate_filename(name).map_err(|_| Fault::Invalid)?;
    let path = if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    };
    if path.len() > MAX_PATH_BYTES {
        return Err(Fault::TooLarge);
    }
    validate_path(&path).map_err(|_| Fault::Invalid)?;
    Ok(path)
}

fn insert(workspace: &Workspace, path: &str, entry: &Entry) -> io::Result<()> {
    workspace.edit_paths(&[path], &[], |tree| {
        if tree.contains_key(path) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        tree.insert(path.to_owned(), entry.clone());
        Ok(())
    })
}

fn require_empty(view: &ProjectView, path: &str) -> Result<(), Fault> {
    if !view.children(path, None, 1)?.is_empty() {
        return Err(Fault::NotEmpty);
    }
    Ok(())
}

fn move_entries(tree: &mut Tree, source: &str, target: &str, directory: bool) -> io::Result<()> {
    let entry = tree.remove(source).ok_or(ErrorKind::NotFound)?;
    if directory {
        let prefix = format!("{source}/");
        let children: Vec<_> = tree
            .range(prefix.clone()..)
            .take_while(|(name, _)| name.starts_with(&prefix))
            .map(|(name, _)| name.clone())
            .collect();
        for child in children {
            let new_path = format!("{target}{}", &child[source.len()..]);
            if new_path.len() > MAX_PATH_BYTES {
                return Err(ErrorKind::FileTooLarge.into());
            }
            let entry = tree.remove(&child).ok_or(ErrorKind::NotFound)?;
            tree.insert(new_path, entry);
        }
    }
    tree.insert(target.to_owned(), entry);
    Ok(())
}
