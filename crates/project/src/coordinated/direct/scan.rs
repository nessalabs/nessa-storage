mod cache;
mod matcher;
mod summary;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::view::exclusive_start;
use crate::{Blob, CHUNK_BYTES, Entry, ProjectView, ReadView, Workspace, digest};

use super::super::metadata::Facts;
use super::super::{Fault, MAX_IO, WINDOW};
use super::{DirectRequest, Item, Output};

pub(crate) use cache::SearchCache;
use cache::{Content, SummaryCheck};
use matcher::Matcher;
use summary::{Builder, Probes};

pub(super) fn run(
    view: &ProjectView,
    workspace: &Workspace,
    cache: &SearchCache,
    request: &DirectRequest,
    output: &mut dyn Output,
) -> Result<(), Fault> {
    match request {
        DirectRequest::List { path } => list(view, path, output),
        DirectRequest::Cat {
            path,
            offset,
            length,
        } => cat(view, workspace, path, *offset, *length, output),
        DirectRequest::Search { needle, paths } => Search {
            workspace,
            cache,
            query: cache.query(needle),
            matcher: Matcher::new(needle),
            probes: Probes::new(needle),
        }
        .run(view, paths, output),
        DirectRequest::Put { .. } => Err(Fault::Unsupported),
    }
}

fn list(view: &ProjectView, dir: &str, output: &mut dyn Output) -> Result<(), Fault> {
    let mut after = None;
    loop {
        output.check()?;
        let entries = view.children(dir, after.as_deref(), WINDOW)?;
        for (name, entry) in &entries {
            let path = if dir.is_empty() {
                name.clone()
            } else {
                format!("{dir}/{name}")
            };
            let facts = Facts::from(entry);
            output.emit(Item::Listing {
                path: &path,
                kind: facts.kind,
                size: facts.size,
                executable: facts.executable,
            })?;
        }
        if entries.len() < WINDOW {
            return Ok(());
        }
        after = entries.into_iter().last().map(|(name, _)| name);
    }
}

fn cat(
    view: &ProjectView,
    workspace: &Workspace,
    path: &str,
    mut offset: u64,
    length: Option<u64>,
    output: &mut dyn Output,
) -> Result<(), Fault> {
    output.check()?;
    let blob = match view.get(path)? {
        Some(Entry::File { blob, .. }) => blob,
        Some(Entry::Directory) => return Err(Fault::IsDirectory),
        None => return Err(Fault::Missing),
    };
    let read = ReadView::new(&blob)?;
    let available = blob.size().saturating_sub(offset);
    let mut remaining = length.unwrap_or(available).min(available);
    while remaining != 0 {
        output.check()?;
        let count = read_size(&blob, remaining, offset);
        let bytes = workspace.read_view(&read, offset, count)?;
        for chunk in bytes.chunks(MAX_IO) {
            output.check()?;
            output.emit(Item::Bytes(chunk))?;
        }
        offset += count as u64;
        remaining -= count as u64;
    }
    Ok(())
}

fn read_size(blob: &Blob, remaining: u64, offset: u64) -> usize {
    if matches!(blob, Blob::Chunks { .. }) {
        (remaining as usize).min(MAX_IO - offset as usize % CHUNK_BYTES)
    } else {
        remaining as usize
    }
}

enum Scope<'a> {
    File(&'a str, Blob),
    Directory(String),
}

impl Scope<'_> {
    fn start(&self) -> &str {
        match self {
            Self::File(path, _) => path,
            Self::Directory(prefix) => prefix,
        }
    }
}

struct Search<'a> {
    workspace: &'a Workspace,
    cache: &'a SearchCache,
    query: Arc<()>,
    matcher: Matcher<'a>,
    probes: Probes,
}

impl Search<'_> {
    fn run(
        &self,
        view: &ProjectView,
        paths: &[String],
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        if paths.is_empty() {
            return self.range(view, "", output);
        }

        let mut scopes = Vec::with_capacity(paths.len());
        for path in paths {
            output.check()?;
            let scope = match view.get(path)? {
                Some(Entry::Directory) => Scope::Directory(format!("{path}/")),
                Some(Entry::File { blob, .. }) => Scope::File(path, blob),
                None => return Err(Fault::Missing),
            };
            scopes.push(scope);
        }
        scopes.sort_unstable_by(|left, right| left.start().cmp(right.start()));
        scopes.dedup_by(|left, right| left.start() == right.start());

        let mut covered = None;
        for scope in &scopes {
            if covered.is_some_and(|prefix| scope.start().starts_with(prefix)) {
                continue;
            }
            match scope {
                Scope::File(path, blob) => self.file(path, blob, output)?,
                Scope::Directory(prefix) => {
                    self.range(view, prefix, output)?;
                    covered = Some(prefix.as_str());
                }
            }
        }
        Ok(())
    }

    fn range(
        &self,
        view: &ProjectView,
        prefix: &str,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let mut start = prefix.to_owned();
        loop {
            output.check()?;
            let entries = view.scan_prefix(&start, prefix, WINDOW)?;
            for (path, entry) in &entries {
                if let Entry::File { blob, .. } = entry {
                    self.file(path, blob, output)?;
                }
            }
            if entries.len() < WINDOW {
                return Ok(());
            }
            let last = entries.into_keys().next_back().expect("full scan window");
            start = exclusive_start(last);
        }
    }

    fn file(&self, path: &str, blob: &Blob, output: &mut dyn Output) -> Result<(), Fault> {
        output.check()?;
        let read = ReadView::new(blob)?;
        let content = Content::new(blob)?;
        let found = match self.cache.get(&self.query, &content) {
            Some(found) => {
                validate_local(blob)?;
                found
            }
            None => {
                let found = match self.cache.check_summary(&content, &self.probes) {
                    SummaryCheck::Excluded => {
                        validate_local(blob)?;
                        false
                    }
                    SummaryCheck::Read => self.verify(blob, &read, content, None, output)?,
                    SummaryCheck::Build => {
                        let builder = Builder::new(blob.size());
                        self.verify(blob, &read, content, Some(builder), output)?
                    }
                };
                self.cache.insert(&self.query, content, found);
                found
            }
        };
        if found {
            output.emit(Item::Match(path))?;
        }
        Ok(())
    }

    fn verify(
        &self,
        blob: &Blob,
        read: &ReadView,
        content: Content,
        mut builder: Option<Builder>,
        output: &mut dyn Output,
    ) -> Result<bool, Fault> {
        let mut offset = 0;
        let mut matched = 0;
        let mut found = false;
        while offset < blob.size() {
            output.check()?;
            let count = read_size(blob, blob.size() - offset, offset);
            let bytes = self.workspace.read_view(read, offset, count)?;
            if let Some(builder) = &mut builder {
                builder.extend(&bytes);
            }
            if !found {
                found = self.matcher.contains(&bytes, &mut matched);
            }
            offset += count as u64;
        }
        if let Some(builder) = builder {
            self.cache.summarize(content, builder.finish());
        }
        Ok(found)
    }
}

fn validate_local(blob: &Blob) -> Result<(), Fault> {
    for part in blob.parts() {
        if let Blob::Local {
            data,
            digest: expected,
        } = part
            && digest(data) != *expected
        {
            return Err(Fault::Io);
        }
    }
    Ok(())
}
