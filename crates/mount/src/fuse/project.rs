use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, SystemTime};

use fuser::{Config, FileAttr, FileHandle, FileType, INodeNo, MountOption, OpenFlags};
use nessa_storage_project::{Entry, ProjectView, Tree, Workspace, validate_path};

use super::{Attributes, BLOCK_SIZE, MountHost, native, prepare_mountpoint};
use flush::FlushQueue;
use handles::{File, State};

mod directory;
mod filesystem;
mod flush;
mod handles;
mod snapshot;
pub(crate) use snapshot::mount_snapshot;
#[cfg(test)]
mod tests;

pub(crate) fn mount_project(
    workspace: Arc<Workspace>,
    mountpoint: &Path,
    poll: Duration,
) -> io::Result<()> {
    let mut host = native::Native;
    let mountpoint = prepare_mountpoint(mountpoint)?;
    let project = Project::new(workspace, host.attributes(), native::now);
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("nessa-storage-project".into()),
        MountOption::RW,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::NoAtime,
    ];
    #[cfg(target_os = "linux")]
    {
        config.n_threads = Some(4);
    }
    project.serve(poll, |filesystem, attached| {
        native::serve(filesystem, &mountpoint, &config, attached)
    })
}

#[derive(Clone)]
struct Project {
    workspace: Arc<Workspace>,
    state: Arc<Mutex<State>>,
    flushes: Arc<FlushQueue>,
    attributes: Attributes,
    clock: fn() -> SystemTime,
}

impl Project {
    fn new(workspace: Arc<Workspace>, attributes: Attributes, clock: fn() -> SystemTime) -> Self {
        Self {
            workspace,
            state: Arc::new(Mutex::new(State::new())),
            flushes: Arc::default(),
            attributes,
            clock,
        }
    }

    fn observed_attr(&self, state: &mut State, ino: INodeNo, entry: &Entry) -> FileAttr {
        let mut attr = self.attr(ino, entry);
        let modified = state.observe(ino, entry, self.clock, self.attributes.now);
        attr.mtime = modified;
        attr.ctime = modified;
        attr
    }

    fn attr(&self, ino: INodeNo, entry: &Entry) -> FileAttr {
        project_attr(self.attributes, ino, entry)
    }

    fn getattr(&self, ino: INodeNo, id: Option<FileHandle>) -> io::Result<FileAttr> {
        {
            let state = self.state.lock().unwrap();
            if let Some(handle) = id.and_then(|id| state.files.get(&id)) {
                return Ok(handle.lock().unwrap().attr(self.attributes, ino));
            }
        }
        self.with_named_view(ino, checked_entry, |state, _, _, entry| {
            Ok(self.observed_attr(state, ino, &entry))
        })
    }

    fn lookup(&self, parent: INodeNo, name: &OsStr) -> io::Result<FileAttr> {
        self.with_named_view(
            parent,
            |view, path, expected| lookup_entry(view, path, expected, name),
            |state, _, _, (path, entry)| {
                let Some(entry) = entry else {
                    state.detach_name(&path);
                    return Err(os(libc::ENOENT));
                };
                let ino = state.reference(&path, kind(&entry));
                Ok(self.observed_attr(state, ino, &entry))
            },
        )
    }

    fn with_named_view<T, R>(
        &self,
        ino: INodeNo,
        resolve: impl Fn(&ProjectView, &str, FileType) -> io::Result<T>,
        finish: impl FnOnce(&mut State, String, ProjectView, T) -> io::Result<R>,
    ) -> io::Result<R> {
        loop {
            let (path, expected, view) = {
                let state = self.state.lock().unwrap();
                let (path, kind) = state.binding(ino)?;
                (path.to_owned(), kind, self.workspace.view())
            };
            let result = resolve(&view, &path, expected);
            let mut state = self.state.lock().unwrap();
            if state.binding(ino)? == (path.as_str(), expected)
                && view.same_snapshot(&self.workspace.view())
            {
                return finish(&mut state, path, view, result?);
            }
        }
    }

    fn insert(
        &self,
        parent: INodeNo,
        name: &OsStr,
        entry: Entry,
        open: Option<OpenFlags>,
    ) -> io::Result<(FileAttr, Option<FileHandle>)> {
        let mut state = self.state.lock().unwrap();
        let parent = state.name(parent)?;
        let path = child(parent, name)?;
        if let Some(flags) = open {
            let Entry::File { blob, executable } = &entry else {
                return Err(os(libc::EISDIR));
            };
            if blob.size() != 0 || flags.0 & libc::O_ACCMODE == libc::O_ACCMODE {
                return Err(os(libc::EINVAL));
            }
            self.workspace.reserve_file(&path, *executable)?;
        } else {
            self.workspace.edit_paths(&[&path], &[], |tree| {
                check_directory(tree, parent)?;
                if tree.contains_key(&path) {
                    return Err(os(libc::EEXIST));
                }
                tree.insert(path.clone(), entry.clone());
                Ok(())
            })?;
        }
        state.detach_name(&path);
        let ino = state.reference(&path, kind(&entry));
        let attr = self.observed_attr(&mut state, ino, &entry);
        let handle = match open {
            Some(flags) => {
                let mut file = File::new(ino, path, &entry, flags, attr.mtime)?;
                file.reserved = true;
                Some(state.open(ino, file))
            }
            None => None,
        };
        Ok((attr, handle))
    }

    fn remove(&self, parent: INodeNo, name: &OsStr, directory: bool) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let parent_path = state.name(parent)?;
        let path = child(parent_path, name)?;
        if directory {
            let view = self.workspace.view();
            if !matches!(state.named_entry(parent, &view)?, Entry::Directory) {
                return Err(os(libc::ENOTDIR));
            }
            if !view.children(&path, None, 1)?.is_empty() {
                return Err(os(libc::ENOTEMPTY));
            }
        }
        let subtrees = [&*path];
        let subtrees = if directory { &subtrees[..] } else { &[] };
        let removed = self.workspace.edit_paths(&[&path], subtrees, |tree| {
            check_directory(tree, parent_path)?;
            match entry(tree, &path)? {
                Entry::Directory if !directory => return Err(os(libc::EISDIR)),
                Entry::File { .. } if directory => return Err(os(libc::ENOTDIR)),
                _ => {}
            }
            if directory && descendants(tree, &path).next().is_some() {
                return Err(os(libc::ENOTEMPTY));
            }
            Ok(tree.remove(&path))
        })?;
        state.detach(&path, removed.as_ref());
        Ok(())
    }

    fn rename(
        &self,
        from: (INodeNo, &OsStr),
        to: (INodeNo, &OsStr),
        exclusive: bool,
    ) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        let from_parent = state.name(from.0)?.to_owned();
        let to_parent = state.name(to.0)?.to_owned();
        let source = child(&from_parent, from.1)?;
        let target = child(&to_parent, to.1)?;
        if target.starts_with(&format!("{source}/")) {
            return Err(os(libc::EINVAL));
        }
        if source == target {
            view_entry(&self.workspace.view(), &source)?;
            return Ok(());
        }
        let view = self.workspace.view();
        if !matches!(state.named_entry(from.0, &view)?, Entry::Directory)
            || !matches!(state.named_entry(to.0, &view)?, Entry::Directory)
        {
            return Err(os(libc::ENOTDIR));
        }
        let moving = view_entry(&view, &source)?;
        let replaced = view.get(&target)?;
        if replacing_directory(&moving, replaced.as_ref(), exclusive)?
            && !view.children(&target, None, 1)?.is_empty()
        {
            return Err(os(libc::ENOTEMPTY));
        }
        state.rename_entries(&self.workspace, &source, &target, |tree| {
            check_directory(tree, &from_parent)?;
            check_directory(tree, &to_parent)?;
            let moving = entry(tree, &source)?;
            if replacing_directory(moving, tree.get(&target), exclusive)?
                && descendants(tree, &target).next().is_some()
            {
                return Err(os(libc::ENOTEMPTY));
            }
            let children: Vec<_> = descendants(tree, &source)
                .map(|(path, _)| path.clone())
                .collect();
            let moving = tree.remove(&source).unwrap();
            for path in children {
                let entry = tree.remove(&path).unwrap();
                let moved = format!("{target}{}", &path[source.len()..]);
                validate_path(&moved).map_err(|_| os(libc::ENAMETOOLONG))?;
                tree.insert(moved, entry);
            }
            Ok(tree.insert(target.clone(), moving))
        })
    }

    fn serve(
        &self,
        poll: Duration,
        serve: impl FnOnce(Self, Box<dyn FnOnce() -> io::Result<()> + '_>) -> io::Result<()>,
    ) -> io::Result<()> {
        thread::scope(|scope| {
            let (stop, stopped) = mpsc::channel();
            let poll_project = self.clone();
            let mut worker = None;
            let mounted = serve(
                self.clone(),
                Box::new(|| {
                    worker = Some(
                        thread::Builder::new()
                            .name("nessa-project-sync".into())
                            .spawn_scoped(scope, move || poll_project.poll(stopped, poll))?,
                    );
                    Ok(())
                }),
            );
            let Some(worker) = worker else {
                return mounted;
            };
            let _ = stop.send(());
            worker
                .join()
                .map_err(|_| io::Error::other("project sync thread panicked"))?;
            let synced = self.sync(true);
            if let Err(error) = &synced
                && mounted.is_err()
            {
                eprintln!("Final project sync failed: {error}");
            }
            mounted.and(synced)
        })
    }

    fn poll(&self, stopped: mpsc::Receiver<()>, interval: Duration) {
        let mut previous_error = None;
        while let Err(mpsc::RecvTimeoutError::Timeout) = stopped.recv_timeout(interval) {
            let error = self.sync(false).err().map(|error| error.to_string());
            if let Some(error) = &error
                && previous_error.as_ref() != Some(error)
            {
                eprintln!("Project sync failed: {error}");
            }
            previous_error = error;
        }
    }

    fn sync(&self, closing: bool) -> io::Result<()> {
        let staged = self.stage_released(closing);
        let synced = self.sync_workspace();
        if closing && staged.is_err() && synced.is_ok() {
            self.stage_released(true)?;
            return self.sync_workspace();
        }
        staged.and(synced)
    }

    fn sync_workspace(&self) -> io::Result<()> {
        let result = self.workspace.sync_reporting_conflicts(|conflicts| {
            for path in conflicts {
                eprintln!("Project edit preserved at {path:?}");
            }
        });
        self.state.lock().unwrap().refresh_stored(&self.workspace);
        result.map(|_| ())
    }

    fn stage_released(&self, closing: bool) -> io::Result<()> {
        self.state
            .lock()
            .unwrap()
            .stage_released(&self.workspace, closing)
    }
}

fn project_attr(attributes: Attributes, ino: INodeNo, entry: &Entry) -> FileAttr {
    let (size, mode, links, kind) = match entry {
        Entry::Directory => (0, 0o755, 2, FileType::Directory),
        Entry::File { blob, executable } => (
            blob.size(),
            if *executable { 0o755 } else { 0o644 },
            1,
            FileType::RegularFile,
        ),
    };
    file_attr(attributes, ino, size, mode, links, kind)
}

fn file_attr(
    attributes: Attributes,
    ino: INodeNo,
    size: u64,
    perm: u16,
    nlink: u32,
    kind: FileType,
) -> FileAttr {
    let Attributes { now, uid, gid } = attributes;
    FileAttr {
        ino,
        size,
        blocks: size.div_ceil(512),
        atime: now,
        mtime: now,
        ctime: now,
        crtime: now,
        kind,
        perm,
        nlink,
        uid,
        gid,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

fn lookup_entry(
    view: &ProjectView,
    parent_path: &str,
    expected: FileType,
    name: &OsStr,
) -> io::Result<(String, Option<Entry>)> {
    if !matches!(
        checked_entry(view, parent_path, expected)?,
        Entry::Directory
    ) {
        return Err(os(libc::ENOTDIR));
    }
    let path = match name.to_str() {
        Some(".") => parent_path.to_owned(),
        Some("..") => parent_of(parent_path).to_owned(),
        _ => child(parent_path, name)?,
    };
    let entry = view.get(&path)?;
    Ok((path, entry))
}

fn kind(entry: &Entry) -> FileType {
    match entry {
        Entry::Directory => FileType::Directory,
        Entry::File { .. } => FileType::RegularFile,
    }
}

fn entry<'a>(tree: &'a Tree, path: &str) -> io::Result<&'a Entry> {
    if path.is_empty() {
        Ok(&Entry::Directory)
    } else {
        tree.get(path).ok_or_else(|| os(libc::ENOENT))
    }
}

fn checked_entry(view: &ProjectView, path: &str, expected: FileType) -> io::Result<Entry> {
    let entry = view_entry(view, path)?;
    if kind(&entry) != expected {
        return Err(os(libc::ESTALE));
    }
    Ok(entry)
}

fn view_entry(view: &ProjectView, path: &str) -> io::Result<Entry> {
    view.get(path)?.ok_or_else(|| os(libc::ENOENT))
}

fn check_directory(tree: &Tree, path: &str) -> io::Result<()> {
    if !matches!(entry(tree, path)?, Entry::Directory) {
        return Err(os(libc::ENOTDIR));
    }
    Ok(())
}

fn replacing_directory(
    source: &Entry,
    target: Option<&Entry>,
    exclusive: bool,
) -> io::Result<bool> {
    let Some(target) = target else {
        return Ok(false);
    };
    if exclusive {
        return Err(os(libc::EEXIST));
    }
    match (source, target) {
        (Entry::File { .. }, Entry::Directory) => Err(os(libc::EISDIR)),
        (Entry::Directory, Entry::File { .. }) => Err(os(libc::ENOTDIR)),
        (Entry::Directory, Entry::Directory) => Ok(true),
        (Entry::File { .. }, Entry::File { .. }) => Ok(false),
    }
}

fn child(parent: &str, name: &OsStr) -> io::Result<String> {
    let name = name.to_str().ok_or_else(|| os(libc::EINVAL))?;
    if name.contains('/') {
        return Err(os(libc::EINVAL));
    }
    validate_path(name).map_err(|_| os(libc::EINVAL))?;
    let path = if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    };
    validate_path(&path).map_err(|_| os(libc::ENAMETOOLONG))?;
    Ok(path)
}

fn parent_of(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(parent, _)| parent)
}

fn under(path: &str, root: &str) -> bool {
    path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}

fn descendants<'a>(tree: &'a Tree, path: &str) -> impl Iterator<Item = (&'a String, &'a Entry)> {
    let prefix = if path.is_empty() {
        String::new()
    } else {
        format!("{path}/")
    };
    tree.range(prefix.clone()..)
        .take_while(move |(path, _)| path.starts_with(&prefix))
}

fn os(errno: i32) -> io::Error {
    io::Error::from_raw_os_error(errno)
}
