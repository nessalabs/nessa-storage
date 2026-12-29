use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use fuser::{FileAttr, FileHandle, FileType, INodeNo, OpenFlags};
use nessa_storage_project::{
    Blob, Entry, IndexPin, MAX_FILE_BYTES, ProjectView, ReadView, Tree, Workspace, local_blob,
};

use super::directory::{Directory, INODE_HINT_BIT};
use super::flush::{FlushKey, FlushResult};
use super::{Attributes, Project, checked_entry, file_attr, os, parent_of, under};

type Handle = Arc<Mutex<File>>;

pub(super) struct State {
    paths: BTreeMap<String, INodeNo>,
    nodes: HashMap<INodeNo, Node>,
    pub(super) files: HashMap<FileHandle, Handle>,
    dirs: HashMap<FileHandle, Arc<Directory>>,
    next_ino: u64,
    next_handle: u64,
    stored_revision: u64,
}

struct Node {
    name: Option<String>,
    kind: FileType,
    lookups: u64,
    opens: u64,
    observed: Option<ObservedFile>,
}

struct ObservedFile {
    digest: [u8; 32],
    executable: bool,
    modified: SystemTime,
}

impl State {
    pub(super) fn new() -> Self {
        let mut state = Self {
            paths: BTreeMap::new(),
            nodes: HashMap::new(),
            files: HashMap::new(),
            dirs: HashMap::new(),
            next_ino: INodeNo::ROOT.0,
            next_handle: 1,
            stored_revision: 0,
        };
        state.intern("", FileType::Directory);
        state
    }

    pub(super) fn file(&self, ino: INodeNo, id: FileHandle) -> io::Result<Handle> {
        let handle = self.files.get(&id).ok_or_else(|| os(libc::EBADF))?;
        if handle.lock().unwrap().ino != ino {
            return Err(os(libc::EBADF));
        }
        Ok(Arc::clone(handle))
    }

    pub(super) fn name(&self, ino: INodeNo) -> io::Result<&str> {
        self.nodes
            .get(&ino)
            .and_then(|node| node.name.as_deref())
            .ok_or_else(|| os(libc::ENOENT))
    }

    pub(super) fn binding(&self, ino: INodeNo) -> io::Result<(&str, FileType)> {
        Ok((self.name(ino)?, self.nodes[&ino].kind))
    }

    pub(super) fn named_entry(&self, ino: INodeNo, view: &ProjectView) -> io::Result<Entry> {
        let (path, expected) = self.binding(ino)?;
        checked_entry(view, path, expected)
    }

    fn intern(&mut self, path: &str, kind: FileType) -> INodeNo {
        if let Some(ino) = self.paths.get(path) {
            if self.nodes[ino].kind == kind {
                return *ino;
            }
            self.detach_name(path);
        }
        assert!(self.next_ino < INODE_HINT_BIT);
        let ino = INodeNo(self.next_ino);
        self.next_ino += 1;
        self.paths.insert(path.into(), ino);
        self.nodes.insert(
            ino,
            Node {
                name: Some(path.into()),
                kind,
                lookups: 0,
                opens: 0,
                observed: None,
            },
        );
        ino
    }

    pub(super) fn reference(&mut self, path: &str, kind: FileType) -> INodeNo {
        let ino = self.intern(path, kind);
        self.nodes.get_mut(&ino).unwrap().lookups += 1;
        ino
    }

    pub(super) fn observe(
        &mut self,
        ino: INodeNo,
        entry: &Entry,
        clock: fn() -> SystemTime,
        mounted: SystemTime,
    ) -> SystemTime {
        let Entry::File { blob, executable } = entry else {
            return mounted;
        };
        let digest = blob.digest();
        let observed = &mut self.nodes.get_mut(&ino).unwrap().observed;
        let Some(previous) = observed else {
            let modified = clock().max(mounted);
            *observed = Some(ObservedFile {
                digest,
                executable: *executable,
                modified,
            });
            return modified;
        };
        if previous.digest != digest || previous.executable != *executable {
            previous.digest = digest;
            previous.executable = *executable;
            previous.modified = next_time(previous.modified, clock());
        }
        previous.modified
    }

    pub(super) fn forget(&mut self, ino: INodeNo, count: u64) {
        if let Some(node) = self.nodes.get_mut(&ino) {
            node.lookups = node.lookups.saturating_sub(count);
        }
        self.collect(ino);
    }

    fn collect(&mut self, ino: INodeNo) {
        if ino != INodeNo::ROOT
            && self
                .nodes
                .get(&ino)
                .is_some_and(|node| node.lookups == 0 && node.opens == 0)
            && let Some(name) = self.nodes.remove(&ino).unwrap().name
        {
            self.paths.remove(&name);
        }
    }

    fn next_handle(&mut self) -> FileHandle {
        let id = FileHandle(self.next_handle);
        self.next_handle += 1;
        id
    }

    pub(super) fn open(&mut self, ino: INodeNo, file: File) -> FileHandle {
        let id = self.next_handle();
        self.nodes.get_mut(&ino).unwrap().opens += 1;
        self.files.insert(id, Arc::new(Mutex::new(file)));
        id
    }

    fn close_inode(&mut self, ino: INodeNo) {
        self.nodes.get_mut(&ino).unwrap().opens -= 1;
        self.collect(ino);
    }

    pub(super) fn close_file(&mut self, id: FileHandle, ino: INodeNo) {
        let binding = self.files.remove(&id).unwrap().lock().unwrap().binding;
        if binding != ino {
            self.close_inode(binding);
        }
        self.close_inode(ino);
    }

    pub(super) fn detach_name(&mut self, path: &str) {
        if let Some(ino) = self.paths.remove(path) {
            self.nodes.get_mut(&ino).unwrap().name = None;
        }
    }

    pub(super) fn detach(&mut self, target: &str, entry: Option<&Entry>) {
        let replaced = self.paths.get(target).copied();
        self.detach_name(target);
        for handle in self.files.values() {
            let mut file = handle.lock().unwrap();
            if Some(file.binding) == replaced
                && file.target.as_deref() == Some(target)
                && entry.is_some_and(|entry| file.starts_from(entry))
            {
                file.target = None;
            }
        }
    }

    fn move_paths(&mut self, source: &str, target: &str, replaced: Option<&Entry>) {
        self.detach(target, replaced);
        let moved: Vec<_> = self
            .paths
            .range(source.to_owned()..)
            .take_while(|(path, _)| path.starts_with(source))
            .filter(|(path, _)| under(path, source))
            .map(|(path, ino)| (path.clone(), *ino))
            .collect();
        for handle in self.files.values() {
            let mut file = handle.lock().unwrap();
            let binding = file.binding;
            if let Some(path) = &mut file.target
                && self.paths.get(path) == Some(&binding)
                && under(path, source)
            {
                *path = format!("{target}{}", &path[source.len()..]);
            }
        }
        for (path, ino) in moved {
            self.paths.remove(&path);
            let path = format!("{target}{}", &path[source.len()..]);
            self.nodes.get_mut(&ino).unwrap().name = Some(path.clone());
            self.paths.insert(path, ino);
        }
    }

    pub(super) fn rename_entries(
        &mut self,
        workspace: &Workspace,
        source: &str,
        target: &str,
        change: impl FnOnce(&mut Tree) -> io::Result<Option<Entry>>,
    ) -> io::Result<()> {
        let mut drafts: Vec<_> = self
            .files
            .values()
            .filter_map(|handle| {
                let file = handle.lock().unwrap();
                let path = file.target.as_deref()?;
                if !file.dirty
                    || self.paths.get(path) != Some(&file.binding)
                    || !under(path, source)
                {
                    return None;
                }
                let blob = file.working_blob().clone();
                Some((file, blob))
            })
            .collect();
        let names = [source, target];
        let replaced = workspace.edit_paths(&names, &names, |tree| {
            for (file, blob) in &drafts {
                let path = file.target.as_ref().unwrap();
                let desired = file.entry_with(blob.clone(), file.executable);
                let starting = file.entry_with(file.blob.clone(), file.starting_executable);
                if !tree
                    .get(path)
                    .is_some_and(|entry| *entry == starting || *entry == desired)
                {
                    return Err(os(libc::EAGAIN));
                }
                tree.insert(path.clone(), desired);
            }
            change(tree)
        })?;
        for (file, blob) in &mut drafts {
            file.accept(blob.clone());
        }
        drop(drafts);
        self.move_paths(source, target, replaced.as_ref());
        Ok(())
    }

    fn bind_conflict(&mut self, file: &mut File) {
        if file.binding != file.ino {
            self.close_inode(file.binding);
        }
        file.binding = self.intern(file.target.as_deref().unwrap(), FileType::RegularFile);
        if file.binding != file.ino {
            self.nodes.get_mut(&file.binding).unwrap().opens += 1;
        }
    }

    fn stage_file(&mut self, workspace: &Workspace, file: &mut File) -> io::Result<Vec<String>> {
        let conflicts = file.stage(workspace)?;
        if !conflicts.is_empty() {
            self.bind_conflict(file);
        }
        Ok(conflicts)
    }

    pub(super) fn clean_read_only_handle(&self, ino: INodeNo, id: FileHandle) -> bool {
        self.files.get(&id).is_some_and(|handle| {
            handle.try_lock().is_ok_and(|file| {
                file.ino == ino && !file.writable && !file.dirty && !file.reserved && !file.released
            })
        })
    }

    pub(super) fn stage_flushes(
        &mut self,
        workspace: &Workspace,
        keys: impl Iterator<Item = FlushKey>,
    ) -> (Vec<FlushResult>, Vec<String>) {
        let mut handles = Vec::new();
        let mut selected = HashMap::new();
        let requests: Vec<_> = keys
            .map(|key @ (ino, id)| {
                if let Some(&index) = selected.get(&key) {
                    return Some(index);
                }
                let handle = self.files.get(&id)?;
                if handle.lock().unwrap().ino != ino {
                    return None;
                }
                let index = handles.len();
                handles.push(Arc::clone(handle));
                selected.insert(key, index);
                Some(index)
            })
            .collect();
        let mut files: Vec<_> = handles
            .iter()
            .map(|handle| handle.lock().unwrap())
            .collect();
        let mut results = vec![Ok(()); files.len()];
        let mut staged = Vec::new();
        let mut pairs = Vec::new();
        let mut preserved = Vec::new();
        for (index, file) in files.iter_mut().enumerate() {
            if let Some(pair) = file.stage_pair() {
                staged.push(index);
                pairs.push(pair);
            }
        }
        if !pairs.is_empty() {
            match workspace.stage_group(&pairs) {
                Ok(outcomes) => {
                    assert_eq!(staged.len(), outcomes.len());
                    for (index, outcome) in staged.into_iter().zip(outcomes) {
                        match outcome {
                            Ok(conflicts) => {
                                let conflicts = files[index].finish_stage(workspace, conflicts);
                                if !conflicts.is_empty() {
                                    self.bind_conflict(&mut files[index]);
                                    preserved.extend(conflicts);
                                }
                            }
                            Err(error) => results[index] = Err(Arc::new(error)),
                        }
                    }
                }
                Err(error) => {
                    let error = Arc::new(error);
                    for index in staged {
                        results[index] = Err(Arc::clone(&error));
                    }
                }
            }
        }
        let outcomes = requests
            .into_iter()
            .map(|index| match index {
                Some(index) => results[index].clone(),
                None => Err(Arc::new(os(libc::EBADF))),
            })
            .collect();
        (outcomes, preserved)
    }

    pub(super) fn stage_released(
        &mut self,
        workspace: &Workspace,
        closing: bool,
    ) -> (io::Result<()>, Vec<String>) {
        let mut preserved = Vec::new();
        let mut closed = Vec::new();
        let mut result = Ok(());
        let handles: Vec<_> = self
            .files
            .iter()
            .map(|(id, handle)| (*id, Arc::clone(handle)))
            .collect();
        for (id, handle) in handles {
            let mut file = handle.lock().unwrap();
            if file.released || closing {
                match self.stage_file(workspace, &mut file) {
                    Ok(conflicts) => {
                        preserved.extend(conflicts);
                        if file.released {
                            closed.push((id, file.ino));
                        }
                    }
                    Err(error) => result = Err(error),
                }
            }
        }
        for (id, ino) in closed {
            self.close_file(id, ino);
        }
        (result, preserved)
    }

    pub(super) fn refresh_stored(&mut self, workspace: &Workspace) {
        let revision = workspace.revision();
        if revision == self.stored_revision {
            return;
        }
        for handle in self.files.values() {
            handle.lock().unwrap().reuse_stored(workspace);
        }
        self.stored_revision = revision;
    }

    pub(super) fn open_directory(
        &mut self,
        view: ProjectView,
        path: String,
        ino: INodeNo,
        inode_hints: RandomState,
    ) -> FileHandle {
        let parent = self.intern(parent_of(&path), FileType::Directory);
        self.nodes.get_mut(&ino).unwrap().opens += 1;
        self.nodes.get_mut(&parent).unwrap().opens += 1;
        let id = self.next_handle();
        let directory = Directory::new(view, path, ino, parent, inode_hints);
        self.dirs.insert(id, Arc::new(directory));
        id
    }

    pub(super) fn directory(&self, ino: INodeNo, id: FileHandle) -> io::Result<Arc<Directory>> {
        match self.dirs.get(&id) {
            Some(directory) if directory.ino == ino => Ok(Arc::clone(directory)),
            _ => Err(os(libc::EBADF)),
        }
    }

    pub(super) fn close_directory(&mut self, ino: INodeNo, id: FileHandle) -> io::Result<()> {
        let directory = self.directory(ino, id)?;
        self.dirs.remove(&id);
        self.close_inode(ino);
        self.close_inode(directory.parent);
        Ok(())
    }
}

pub(super) struct File {
    ino: INodeNo,
    target: Option<String>,
    binding: INodeNo,
    blob: Blob,
    starting_executable: bool,
    executable: bool,
    edited: Option<Blob>,
    content_generation: u64,
    read_view: Option<Arc<ReadView>>,
    _index_pin: Option<Arc<dyn IndexPin>>,
    dirty: bool,
    pub(super) reserved: bool,
    readable: bool,
    writable: bool,
    append: bool,
    released: bool,
    modified: SystemTime,
}

impl File {
    pub(super) fn new(
        ino: INodeNo,
        path: String,
        entry: &Entry,
        flags: OpenFlags,
        modified: SystemTime,
    ) -> io::Result<Self> {
        let Entry::File { blob, executable } = entry else {
            return Err(os(libc::EISDIR));
        };
        let access = flags.0 & libc::O_ACCMODE;
        Ok(Self {
            ino,
            target: Some(path),
            binding: ino,
            blob: blob.clone(),
            starting_executable: *executable,
            executable: *executable,
            edited: None,
            content_generation: 0,
            read_view: None,
            _index_pin: None,
            dirty: false,
            reserved: false,
            readable: access != libc::O_WRONLY,
            writable: access != libc::O_RDONLY,
            append: flags.0 & libc::O_APPEND != 0,
            released: false,
            modified,
        })
    }

    fn check_writable(&self) -> io::Result<()> {
        if !self.writable || self.released {
            return Err(os(libc::EBADF));
        }
        Ok(())
    }

    fn size(&self) -> u64 {
        self.working_blob().size()
    }

    pub(super) fn attr(&self, attributes: Attributes, ino: INodeNo) -> FileAttr {
        let mode = if self.executable { 0o755 } else { 0o644 };
        let mut attr = file_attr(
            attributes,
            ino,
            self.size(),
            mode,
            u32::from(self.target.is_some()),
            FileType::RegularFile,
        );
        attr.mtime = self.modified;
        attr.ctime = self.modified;
        attr
    }

    fn stage(&mut self, workspace: &Workspace) -> io::Result<Vec<String>> {
        let Some((base, desired)) = self.stage_pair() else {
            return Ok(Vec::new());
        };
        let conflicts = if self.dirty {
            workspace.stage(&base, &desired)?
        } else {
            workspace.ensure_journaled()?;
            Vec::new()
        };
        Ok(self.finish_stage(workspace, conflicts))
    }

    fn stage_pair(&mut self) -> Option<(Tree, Tree)> {
        let Some(path) = self.target.as_deref() else {
            self.dirty = false;
            self.reserved = false;
            return None;
        };
        if !self.dirty {
            return self.reserved.then(|| (Tree::new(), Tree::new()));
        }
        let mut base = Tree::new();
        let mut parent = parent_of(path);
        while !parent.is_empty() {
            base.insert(parent.into(), Entry::Directory);
            parent = parent_of(parent);
        }
        base.insert(
            path.into(),
            self.entry_with(self.blob.clone(), self.starting_executable),
        );
        let mut desired = base.clone();
        desired.insert(
            path.into(),
            self.entry_with(self.working_blob().clone(), self.executable),
        );
        Some((base, desired))
    }

    fn finish_stage(&mut self, workspace: &Workspace, conflicts: Vec<String>) -> Vec<String> {
        if !self.dirty {
            self.reserved = false;
            return Vec::new();
        }
        if let Some(conflict) = conflicts.last() {
            self.target = Some(conflict.clone());
        }
        self.accept(self.working_blob().clone());
        self.reuse_stored(workspace);
        conflicts
    }

    fn reuse_stored(&mut self, workspace: &Workspace) {
        let path = self.target.as_deref().unwrap_or_default();
        let mut changed = false;
        if let Some(blob) = workspace.reuse_stored(&self.blob, path) {
            self.blob = blob;
            changed = true;
        }
        if let Some(edited) = &mut self.edited
            && let Some(blob) = workspace.reuse_stored(edited, path)
        {
            *edited = blob;
            changed = true;
        }
        if changed {
            self.content_changed();
        }
    }

    fn working_blob(&self) -> &Blob {
        self.edited.as_ref().unwrap_or(&self.blob)
    }

    pub(super) fn read_view(&mut self) -> io::Result<Arc<ReadView>> {
        if let Some(view) = &self.read_view {
            return Ok(Arc::clone(view));
        }
        let view = Arc::new(ReadView::new(self.working_blob())?);
        self.read_view = Some(Arc::clone(&view));
        Ok(view)
    }

    #[cfg(test)]
    pub(super) fn cached_read_view(&self) -> Option<&Arc<ReadView>> {
        self.read_view.as_ref()
    }

    fn content_changed(&mut self) {
        self.content_generation = self.content_generation.wrapping_add(1);
        self.read_view = None;
    }

    fn edit(&mut self, blob: Blob) {
        self.edited = Some(blob);
        self.content_changed();
        self.dirty = true;
    }

    fn starts_from(&self, entry: &Entry) -> bool {
        matches!(entry, Entry::File { blob, executable }
            if *blob == self.blob && *executable == self.starting_executable)
    }

    fn entry_with(&self, blob: Blob, executable: bool) -> Entry {
        Entry::File { blob, executable }
    }

    fn accept(&mut self, blob: Blob) {
        self.blob = blob;
        self.starting_executable = self.executable;
        self.edited = None;
        self.content_changed();
        self.dirty = false;
        self.reserved = false;
    }
}

fn next_time(previous: SystemTime, now: SystemTime) -> SystemTime {
    previous
        .checked_add(Duration::from_nanos(1))
        .unwrap_or(previous)
        .max(now)
}

fn check_size(size: u64) -> io::Result<()> {
    if size > MAX_FILE_BYTES as u64 {
        return Err(os(libc::EFBIG));
    }
    Ok(())
}

impl Project {
    pub(super) fn open(&self, ino: INodeNo, flags: OpenFlags) -> io::Result<FileHandle> {
        self.with_named_view(
            ino,
            |view, path, expected| {
                let entry = checked_entry(view, path, expected)?;
                let pin = if matches!(entry, Entry::File { .. })
                    && flags.0 & libc::O_ACCMODE != libc::O_RDONLY
                {
                    self.workspace.pin(view, path)?
                } else {
                    None
                };
                Ok((entry, pin))
            },
            |state, path, _, (entry, pin)| {
                let modified = state.observe(ino, &entry, self.clock, self.attributes.now);
                let mut file = File::new(ino, path, &entry, flags, modified)?;
                file._index_pin = pin;
                if file.writable && flags.0 & libc::O_TRUNC != 0 {
                    file.edit(local_blob(Vec::new()));
                    file.modified = next_time(file.modified, (self.clock)());
                }
                Ok(state.open(ino, file))
            },
        )
    }

    fn file(&self, ino: INodeNo, id: FileHandle) -> io::Result<Handle> {
        self.state.lock().unwrap().file(ino, id)
    }

    pub(super) fn read(
        &self,
        ino: INodeNo,
        id: FileHandle,
        offset: u64,
        size: u32,
    ) -> io::Result<Vec<u8>> {
        let handle = self.file(ino, id)?;
        let mut file = handle.lock().unwrap();
        if !file.readable {
            return Err(os(libc::EBADF));
        }
        let view = file.read_view()?;
        drop(file);
        self.workspace.read_view(&view, offset, size as usize)
    }

    pub(super) fn write(
        &self,
        ino: INodeNo,
        id: FileHandle,
        offset: u64,
        data: &[u8],
    ) -> io::Result<u32> {
        let handle = self.file(ino, id)?;
        let append = {
            let file = handle.lock().unwrap();
            file.check_writable()?;
            file.append
        };
        if data.is_empty() {
            return Ok(0);
        }
        let mut file = self.edit_content(&handle, |blob| {
            let offset = if append { blob.size() } else { offset };
            let end = offset
                .checked_add(data.len() as u64)
                .ok_or_else(|| os(libc::EFBIG))?;
            check_size(end)?;
            self.workspace.write_range(blob, offset, data)
        })?;
        file.modified = next_time(file.modified, (self.clock)());
        Ok(data.len() as u32)
    }

    fn edit_content<'a>(
        &self,
        handle: &'a Mutex<File>,
        edit: impl Fn(&Blob) -> io::Result<Blob>,
    ) -> io::Result<MutexGuard<'a, File>> {
        let mut file = handle.lock().unwrap();
        loop {
            file.check_writable()?;
            let generation = file.content_generation;
            let blob = file.working_blob().clone();
            drop(file);
            let edited = edit(&blob);
            file = handle.lock().unwrap();
            if generation == file.content_generation {
                file.check_writable()?;
                file.edit(edited?);
                return Ok(file);
            }
        }
    }

    pub(super) fn release(&self, ino: INodeNo, id: FileHandle) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let handle = state
            .files
            .get(&id)
            .cloned()
            .ok_or_else(|| os(libc::EBADF))?;
        let mut file = handle.lock().unwrap();
        if file.ino != ino {
            return Err(os(libc::EBADF));
        }
        file.released = true;
        let conflicts = state.stage_file(&self.workspace, &mut file)?;
        drop(file);
        state.close_file(id, ino);
        drop(state);
        self.report_conflicts(conflicts);
        Ok(())
    }

    pub(super) fn opendir(&self, ino: INodeNo) -> io::Result<FileHandle> {
        self.with_named_view(ino, checked_entry, |state, path, view, entry| {
            if !matches!(entry, Entry::Directory) {
                return Err(os(libc::ENOTDIR));
            }
            Ok(state.open_directory(view, path, ino, RandomState::new()))
        })
    }

    pub(super) fn setattr(
        &self,
        ino: INodeNo,
        handle: Option<FileHandle>,
        size: Option<u64>,
        mode: Option<u32>,
    ) -> io::Result<FileAttr> {
        if let Some(size) = size {
            check_size(size)?;
        }
        if size.is_none() && mode.is_none() {
            return self.getattr(ino, handle);
        }
        let file = if let Some(id) = handle {
            self.file(ino, id)?
        } else {
            let mut state = self.state.lock().unwrap();
            let path = state.name(ino)?.to_owned();
            let entry = state.named_entry(ino, &self.workspace.view())?;
            if matches!(entry, Entry::Directory) && size.is_none() {
                return Ok(self.attr(ino, &entry));
            }
            let modified = state.observe(ino, &entry, self.clock, self.attributes.now);
            Arc::new(Mutex::new(File::new(
                ino,
                path,
                &entry,
                OpenFlags(libc::O_RDWR),
                modified,
            )?))
        };
        let mut edited = match size {
            Some(size) => self.edit_content(&file, |blob| self.workspace.resize(blob, size))?,
            None => file.lock().unwrap(),
        };
        if let Some(mode) = mode {
            edited.executable = mode & 0o111 != 0;
            edited.dirty = true;
        }
        edited.modified = next_time(edited.modified, (self.clock)());
        if handle.is_some() {
            return Ok(edited.attr(self.attributes, ino));
        }
        drop(edited);
        let state = self.state.lock().unwrap();
        let mut file = file.lock().unwrap();
        if file.target.as_deref() != Some(state.name(ino)?) {
            return Err(os(libc::ENOENT));
        }
        let conflicts = file.stage(&self.workspace)?;
        let attr = file.attr(self.attributes, ino);
        drop(file);
        drop(state);
        self.report_conflicts(conflicts);
        Ok(attr)
    }
}
