mod cache;
mod matcher;
mod parallel;
mod summary;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use crate::view::exclusive_start;
use crate::{Blob, CHUNK_BYTES, Entry, ProjectView, ReadView, Span, Workspace, digest};

use super::super::metadata::Facts;
use super::super::{Fault, MAX_IO, WINDOW};
use super::{DirectRequest, Item, Output};

pub(crate) use cache::SearchCache;
use cache::{Content, SummaryCheck};
use matcher::Matcher;
use parallel::{Batch, Pool};
use summary::{Builder, Probes, Summary};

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
        DirectRequest::Search { needle, paths } => parallel::run(
            &Search {
                workspace,
                cache,
                query: cache.query(needle),
                matcher: Matcher::new(needle),
                probes: Probes::new(needle),
            },
            view,
            paths,
            output,
        ),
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
    fn paths<'env>(
        &'env self,
        view: &ProjectView,
        paths: &[String],
        pool: &mut Pool<'_, 'env>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        if paths.is_empty() {
            return self.range(view, "", pool, output);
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
        for group in scopes
            .chunk_by(|left, right| matches!((left, right), (Scope::File(..), Scope::File(..))))
        {
            if let Scope::Directory(prefix) = &group[0] {
                if !covered.is_some_and(|outer| prefix.starts_with(outer)) {
                    self.range(view, prefix, pool, output)?;
                    covered = Some(prefix.as_str());
                }
            } else {
                let files = group.iter().filter_map(|scope| match scope {
                    Scope::File(path, blob)
                        if !covered.is_some_and(|prefix| path.starts_with(prefix)) =>
                    {
                        Some((*path, blob))
                    }
                    _ => None,
                });
                self.files(files, pool, output)?;
            }
        }
        Ok(())
    }

    fn range<'env>(
        &'env self,
        view: &ProjectView,
        prefix: &str,
        pool: &mut Pool<'_, 'env>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let mut start = prefix.to_owned();
        loop {
            output.check()?;
            let entries = view.scan_prefix(&start, prefix, WINDOW)?;
            let files = entries.iter().filter_map(|(path, entry)| match entry {
                Entry::File { blob, .. } => Some((path.as_str(), blob)),
                Entry::Directory => None,
            });
            self.files(files, pool, output)?;
            if entries.len() < WINDOW {
                return Ok(());
            }
            let last = entries.into_keys().next_back().expect("full scan window");
            start = exclusive_start(last);
        }
    }

    fn files<'env, 'file>(
        &'env self,
        files: impl Iterator<Item = (&'file str, &'file Blob)>,
        pool: &mut Pool<'_, 'env>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let mut batch = Batch::default();
        for (path, blob) in files {
            output.check()?;
            if let Err(fault) = self.file(path, blob, &mut batch, pool, output) {
                batch.flush(pool, output)?;
                return Err(fault);
            }
        }
        batch.flush(pool, output)
    }

    fn file<'env, 'file>(
        &'env self,
        path: &'file str,
        blob: &Blob,
        batch: &mut Batch<'file>,
        pool: &mut Pool<'_, 'env>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let read = ReadView::new(blob)?;
        let content = Content::new(blob)?;
        if let Some(found) = self.cache.get(&self.query, &content) {
            validate_local(blob)?;
            return batch.decided(path, found, output);
        }
        if batch.reuse(path, blob, content)? {
            return Ok(());
        }
        let build = match self.cache.check_summary(&content, &self.probes) {
            SummaryCheck::Decided(found) => {
                validate_local(blob)?;
                self.cache.insert(&self.query, content, found);
                return batch.decided(path, found, output);
            }
            SummaryCheck::Read => false,
            SummaryCheck::Build => true,
        };
        let candidate = Candidate {
            blob: blob.clone(),
            read,
            content,
            build,
        };
        if let Some(span) = candidate.parallel_span()
            && pool.available()
        {
            return batch.schedule(path, candidate, span, pool, output);
        }
        batch.flush(pool, output)?;
        let found = self.save(content, self.verify(candidate, || output.check())?);
        emit_match(path, found, output)
    }

    fn verify(
        &self,
        candidate: Candidate,
        mut check: impl FnMut() -> Result<(), Fault>,
    ) -> Result<Verified, Fault> {
        let Candidate {
            blob, read, build, ..
        } = candidate;
        let mut builder = build.then(|| Builder::new(blob.size()));
        let mut offset = 0;
        let mut matched = 0;
        let mut found = false;
        while offset < blob.size() {
            check()?;
            let count = read_size(&blob, blob.size() - offset, offset);
            let bytes = self.workspace.read_view(&read, offset, count)?;
            if let Some(builder) = &mut builder {
                builder.extend(&bytes);
            }
            if !found {
                found = self.matcher.contains(&bytes, &mut matched);
            }
            offset += count as u64;
        }
        Ok(Verified {
            found,
            summary: builder.map(Builder::finish),
        })
    }

    fn save(&self, content: Content, result: Verified) -> bool {
        if let Some(summary) = result.summary {
            self.cache.summarize(content, summary);
        }
        self.cache.insert(&self.query, content, result.found);
        result.found
    }
}

struct Candidate {
    blob: Blob,
    read: ReadView,
    content: Content,
    build: bool,
}

impl Candidate {
    fn parallel_span(&self) -> Option<Span> {
        match self.blob {
            Blob::Stored(span) if (1..=MAX_IO as u64).contains(&span.size) => Some(span),
            _ => None,
        }
    }
}

struct Verified {
    found: bool,
    summary: Option<Summary>,
}

fn emit_match(path: &str, found: bool, output: &mut dyn Output) -> Result<(), Fault> {
    if found {
        output.emit(Item::Match(path))?;
    }
    Ok(())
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
