use std::io::{self, ErrorKind};

use crate::{Blob, Entry, MAX_CHUNKS, MAX_FILE_BYTES, ProjectView, Workspace};

use super::engine::{Dispatch, Handle, State};
use super::{Access, Attr, Fault, Kind, MAX_IO, Response};

const MAX_DETACHED_BYTES: usize = 2 * MAX_FILE_BYTES;

pub(super) struct Detached {
    pub(super) entry: Entry,
    payload_bytes: usize,
    descriptors: usize,
}

impl Detached {
    fn new(entry: Entry) -> Self {
        let (payload_bytes, descriptors) = match &entry {
            Entry::Directory => (0, 0),
            Entry::File { blob, .. } => {
                let parts = blob.parts();
                let payload_bytes = parts
                    .iter()
                    .map(|part| match part {
                        Blob::Local { data, .. } => data.len(),
                        _ => 0,
                    })
                    .sum();
                (payload_bytes, parts.len())
            }
        };
        Self {
            entry,
            payload_bytes,
            descriptors,
        }
    }

    fn prepare<'a>(
        retained: impl Iterator<Item = &'a Self>,
        before: Option<&Self>,
        entry: Entry,
    ) -> Result<Self, Fault> {
        let next = Self::new(entry);
        let before_bytes = before.map_or(0, |file| file.payload_bytes);
        let before_descriptors = before.map_or(0, |file| file.descriptors);
        if next.payload_bytes > before_bytes || next.descriptors > before_descriptors {
            let (bytes, descriptors) = retained.fold((0, 0), |(bytes, descriptors), file| {
                (bytes + file.payload_bytes, descriptors + file.descriptors)
            });
            if bytes - before_bytes + next.payload_bytes > MAX_DETACHED_BYTES
                || descriptors - before_descriptors + next.descriptors > MAX_CHUNKS
            {
                return Err(Fault::Full);
            }
        }
        Ok(next)
    }
}

pub(super) struct SelectedRead {
    source: ReadSource,
    key: (u64, u64, u64),
    offset: u64,
    size: usize,
    generation: u64,
    matched: bool,
    delegate: bool,
}

enum ReadSource {
    Linked(ProjectView, String),
    Detached(Entry),
}

pub(super) struct ReadReply {
    key: (u64, u64, u64),
    path: Option<String>,
    generation: u64,
    file_size: u64,
    bytes: Option<Vec<u8>>,
    delegate: bool,
}

impl SelectedRead {
    pub(super) fn fetch(self, workspace: &Workspace) -> Result<ReadReply, Fault> {
        let (entry, path) = match self.source {
            ReadSource::Linked(view, path) => (view.get(&path)?.ok_or(Fault::Stale)?, Some(path)),
            ReadSource::Detached(entry) => (entry, None),
        };
        let (blob, _) = file(&entry)?;
        let bytes = if self.matched {
            None
        } else {
            Some(workspace.read_range(blob, self.offset, self.size)?)
        };
        Ok(ReadReply {
            key: self.key,
            path,
            generation: self.generation,
            file_size: blob.size(),
            bytes,
            delegate: self.delegate && self.matched,
        })
    }
}

impl ReadReply {
    pub(super) fn finish(self, state: &mut State) -> Result<Response, Fault> {
        let (session, ino, handle) = self.key;
        let delegated = self.delegate
            && state
                .registry
                .generation(ino)
                .is_ok_and(|generation| generation == self.generation)
            && state
                .registry
                .path(ino)
                .is_ok_and(|path| path == self.path.as_deref())
            && state
                .file_access(session, ino, handle)
                .is_ok_and(|access| access.read)
            && state.grant(session, ino)?;
        Ok(Response::Data {
            generation: self.generation,
            file_size: self.file_size,
            bytes: self.bytes,
            delegated,
        })
    }
}

impl State {
    pub(super) fn open(
        &mut self,
        workspace: &Workspace,
        session: u64,
        ino: u64,
        access: Access,
    ) -> Result<Response, Fault> {
        check_access(access)?;
        self.registry.check_open(session)?;
        let path = self.registry.path(ino)?.ok_or(Fault::Stale)?;
        if !access.truncate {
            let attr = self.current_attr(workspace, ino)?;
            if attr.kind != Kind::File {
                return Err(Fault::IsDirectory);
            }
            return self.open_with_attr(session, access, attr);
        }
        let entry = workspace.view().get(path)?.ok_or(Fault::Stale)?;
        let (entry, generation) = self.prepare_open(workspace, path, entry, access)?;
        if let Some(generation) = generation {
            self.changed(generation, [ino]);
        }
        self.open_file(session, ino, access, &entry)
    }

    pub(super) fn prepare_open(
        &self,
        workspace: &Workspace,
        path: &str,
        entry: Entry,
        access: Access,
    ) -> Result<(Entry, Option<u64>), Fault> {
        let (blob, executable) = file(&entry)?;
        if !access.truncate || blob.size() == 0 {
            return Ok((entry, None));
        }
        let generation = self.next_generation()?;
        let entry = Entry::File {
            blob: workspace.resize(blob, 0)?,
            executable,
        };
        replace_linked(workspace, path, &entry)?;
        Ok((entry, Some(generation)))
    }

    pub(super) fn open_file(
        &mut self,
        session: u64,
        ino: u64,
        access: Access,
        entry: &Entry,
    ) -> Result<Response, Fault> {
        let attr = self.attr(ino, entry)?;
        self.open_with_attr(session, access, attr)
    }

    fn open_with_attr(
        &mut self,
        session: u64,
        access: Access,
        attr: Attr,
    ) -> Result<Response, Fault> {
        let handle = self
            .registry
            .open(session, attr.ino, Handle::File(access))?;
        Ok(Response::Opened { attr, handle })
    }

    pub(super) fn file_access(&self, session: u64, ino: u64, handle: u64) -> Result<Access, Fault> {
        match self.registry.handle(session, ino, handle)? {
            Handle::File(access) => Ok(*access),
            Handle::Directory(_) => Err(Fault::IsDirectory),
        }
    }

    pub(super) fn select_read(
        &self,
        workspace: &Workspace,
        key: (u64, u64, u64),
        range: (u64, u32),
        known: Option<u64>,
        delegate: bool,
    ) -> Result<Dispatch, Fault> {
        let (session, ino, handle) = key;
        let (offset, size) = range;
        let size = size as usize;
        if size > MAX_IO {
            return Err(Fault::TooLarge);
        }
        if delegate && known.is_none() {
            return Err(Fault::Invalid);
        }
        if !self.file_access(session, ino, handle)?.read {
            return Err(Fault::BadHandle);
        }
        let source = match self.registry.path(ino)? {
            Some(path) => ReadSource::Linked(workspace.view(), path.to_owned()),
            None => ReadSource::Detached(
                self.registry
                    .detached(ino)
                    .ok_or(Fault::Stale)?
                    .entry
                    .clone(),
            ),
        };
        let generation = self.registry.generation(ino)?;
        Ok(Dispatch::Read(SelectedRead {
            source,
            key,
            offset,
            size,
            generation,
            matched: known == Some(generation),
            delegate,
        }))
    }

    pub(super) fn write(
        &mut self,
        workspace: &Workspace,
        key: (u64, u64, u64),
        offset: u64,
        data: &[u8],
        append: bool,
    ) -> Result<Dispatch, Fault> {
        let (session, ino, handle) = key;
        if data.len() > MAX_IO {
            return Err(Fault::TooLarge);
        }
        let access = self.file_access(session, ino, handle)?;
        if !access.write {
            return Err(Fault::BadHandle);
        }
        let mut content = None;
        if !data.is_empty() {
            let entry = self.entry(workspace, ino)?;
            let (blob, executable) = file(&entry)?;
            let offset = if append { blob.size() } else { offset };
            let generation = self.next_generation()?;
            let updated = Entry::File {
                blob: workspace.write_range(blob, offset, data)?,
                executable,
            };
            let linked = self.replace_file(workspace, ino, &updated)?;
            self.changed(generation, [ino]);
            if linked && let Entry::File { blob, .. } = updated {
                content = Some((blob, offset));
            }
        }
        Ok(Dispatch::Written {
            count: data.len() as u32,
            content,
        })
    }

    pub(super) fn set_attr(
        &mut self,
        workspace: &Workspace,
        session: u64,
        ino: u64,
        handle: Option<u64>,
        size: Option<u64>,
        executable: Option<bool>,
    ) -> Result<Response, Fault> {
        if let Some(handle) = handle {
            self.registry.handle(session, ino, handle)?;
            if size.is_some() && !self.file_access(session, ino, handle)?.write {
                return Err(Fault::BadHandle);
            }
        }
        let entry = self.entry(workspace, ino)?;
        let updated = match &entry {
            Entry::Directory if size.is_some() => return Err(Fault::IsDirectory),
            Entry::Directory => Entry::Directory,
            Entry::File {
                blob,
                executable: old,
            } => Entry::File {
                blob: match size {
                    Some(size) => workspace.resize(blob, size)?,
                    None => blob.clone(),
                },
                executable: executable.unwrap_or(*old),
            },
        };
        if updated != entry {
            let generation = self.next_generation()?;
            self.replace_file(workspace, ino, &updated)?;
            self.changed(generation, [ino]);
        }
        self.attr(ino, &updated).map(Response::Attr)
    }

    fn replace_file(
        &mut self,
        workspace: &Workspace,
        ino: u64,
        after: &Entry,
    ) -> Result<bool, Fault> {
        if let Some(path) = self.registry.path(ino)? {
            replace_linked(workspace, path, after)?;
            Ok(true)
        } else {
            let before = self.registry.detached(ino).ok_or(Fault::Stale)?;
            let after = self.prepare_detached(Some(before), after.clone())?;
            *self.registry.detached_mut(ino).ok_or(Fault::Stale)? = after;
            Ok(false)
        }
    }

    pub(super) fn prepare_detached(
        &self,
        before: Option<&Detached>,
        entry: Entry,
    ) -> Result<Detached, Fault> {
        Detached::prepare(self.registry.detached_values(), before, entry)
    }
}

pub(super) fn check_access(access: Access) -> Result<(), Fault> {
    if !access.read && !access.write {
        return Err(Fault::Invalid);
    }
    if access.truncate && !access.write {
        return Err(Fault::Denied);
    }
    Ok(())
}

fn replace_linked(workspace: &Workspace, path: &str, entry: &Entry) -> io::Result<()> {
    workspace.edit_paths(&[path], &[], |tree| {
        let target = tree.get_mut(path).ok_or(ErrorKind::NotFound)?;
        *target = entry.clone();
        Ok(())
    })
}

fn file(entry: &Entry) -> Result<(&Blob, bool), Fault> {
    match entry {
        Entry::File { blob, executable } => Ok((blob, *executable)),
        Entry::Directory => Err(Fault::IsDirectory),
    }
}

#[cfg(test)]
mod tests {
    use nessa_storage_core::identity::Registry;

    use crate::{CHUNK_BYTES, MAX_PENDING_BYTES, chunks_blob, local_blob};

    use super::*;

    #[test]
    fn detached_local_bytes_are_bounded_and_released_at_close() {
        let mut registry = Registry::new();
        let session = registry.connect().unwrap();
        let access = Access {
            read: true,
            write: true,
            truncate: false,
        };
        let piece = local_blob(vec![0; CHUNK_BYTES]);
        let blob = chunks_blob(vec![piece; MAX_PENDING_BYTES / CHUNK_BYTES]).unwrap();
        let entry = Entry::File {
            blob,
            executable: false,
        };
        let mut handles = Vec::new();
        for index in 0..MAX_DETACHED_BYTES / MAX_PENDING_BYTES {
            let path = format!("file-{index}");
            let ino = registry.bind(session, &path).unwrap();
            let handle = registry.open(session, ino, Handle::File(access)).unwrap();
            let detached =
                Detached::prepare(registry.detached_values(), None, entry.clone()).unwrap();
            registry.detach(&path, Some(detached));
            handles.push((ino, handle));
        }
        let additional = Entry::File {
            blob: local_blob(vec![1]),
            executable: false,
        };
        assert!(matches!(
            Detached::prepare(registry.detached_values(), None, additional.clone()),
            Err(Fault::Full)
        ));
        let (ino, handle) = handles[0];
        registry.close(session, ino, handle).unwrap();
        assert!(Detached::prepare(registry.detached_values(), None, additional).is_ok());
    }
}
