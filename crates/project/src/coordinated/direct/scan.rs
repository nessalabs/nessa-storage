mod cache;
mod groups;
mod leaves;
mod matcher;
mod parallel;
mod slices;
mod summary;
#[cfg(test)]
mod tests;

use std::sync::{Arc, OnceLock};

use crate::content::verify_size;
use crate::view::exclusive_start;
use crate::{Blob, CHUNK_BYTES, Entry, ProjectView, ReadMode, ReadView, Span, Workspace, digest};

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
                needle,
                group_query: OnceLock::new(),
                slice_query: OnceLock::new(),
                matcher: Matcher::new(needle),
                probes: OnceLock::new(),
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
    needle: &'a [u8],
    group_query: OnceLock<groups::Query>,
    slice_query: OnceLock<slices::Query>,
    matcher: Matcher<'a>,
    probes: OnceLock<Probes>,
}

impl Search<'_> {
    fn slice_query(&self) -> &slices::Query {
        self.slice_query
            .get_or_init(|| self.cache.slices.query(self.needle))
    }

    fn probes(&self) -> &Probes {
        self.probes.get_or_init(|| Probes::new(self.needle))
    }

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
                let mut plan = ReadPlan::new(group.len() == 1);
                let eager_signature = group.len() <= EAGER_SIGNATURE_EXPLICIT_FILES;
                self.files(
                    files,
                    &mut plan,
                    ScanWindow {
                        eager_signature,
                        complete: true,
                        training: None,
                    },
                    pool,
                    output,
                )?;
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
        let mut plan = ReadPlan::new(false);
        let query = self
            .group_query
            .get_or_init(|| groups::Query::new(self.needle));
        loop {
            output.check()?;
            let missing = match self
                .cache
                .groups
                .lookup(view, prefix, &start, query, || self.slice_query())
            {
                groups::Lookup::Missing => true,
                groups::Lookup::Possible => false,
                groups::Lookup::Excluded(next) => {
                    plan.record_excluded_group();
                    let Some(next) = next else {
                        return Ok(());
                    };
                    start = next;
                    continue;
                }
            };
            let entries = view.scan_prefix(&start, prefix, WINDOW)?;
            let files = entries.iter().filter_map(|(path, entry)| match entry {
                Entry::File { blob, .. } => Some((path.as_str(), blob)),
                Entry::Directory => None,
            });
            let single_file =
                start == prefix && entries.len() < WINDOW && files.clone().nth(1).is_none();
            let complete = entries.len() < WINDOW;
            let training = if missing && files.clone().nth(groups::MIN_FILES - 1).is_some() {
                let bytes = files
                    .clone()
                    .fold(0u64, |bytes, (_, blob)| bytes.saturating_add(blob.size()));
                self.cache.groups.train(bytes)
            } else {
                None
            };
            self.files(
                files,
                &mut plan,
                ScanWindow {
                    eager_signature: single_file,
                    complete,
                    training: training.as_ref(),
                },
                pool,
                output,
            )?;
            let next = (!complete).then(|| {
                let last = entries.into_keys().next_back().expect("full scan window");
                exclusive_start(last)
            });
            if let Some(training) = training {
                output.check()?;
                training.publish(view, prefix, &start, next.clone(), &self.cache.slices);
            }
            let Some(next) = next else {
                return Ok(());
            };
            start = next;
        }
    }

    fn files<'env, 'file>(
        &'env self,
        mut files: impl Iterator<Item = (&'file str, &'file Blob)> + Clone,
        plan: &mut ReadPlan,
        window: ScanWindow<'_>,
        pool: &mut Pool<'_, 'env>,
        output: &mut dyn Output,
    ) -> Result<(), Fault> {
        let mut batch = Batch::default();
        let mut first_candidate = true;
        while let Some((path, blob)) = files.next() {
            output.check()?;
            let mut candidate = match self.prepare(path, blob, &mut batch, &window) {
                Ok(Prepared::Decided(found)) => {
                    plan.record_no_read();
                    batch.decided(path, found, output)?;
                    continue;
                }
                Ok(Prepared::Reused) => {
                    plan.record_no_read();
                    continue;
                }
                Ok(Prepared::Verify(candidate)) => candidate,
                Err(fault) => {
                    batch.flush(pool, output)?;
                    return Err(fault);
                }
            };
            let leading = std::mem::take(&mut first_candidate);
            let span = candidate.parallel_span();
            candidate.exact = self.exact_read(plan, leading, span, files.clone(), window.complete);
            if let Some(span) = span
                && pool.available()
            {
                plan.record_read();
                batch.schedule(path, candidate, span, pool, output)?;
                continue;
            }
            batch.flush(pool, output)?;
            let content = candidate.content;
            let verified = self.verify(candidate, || output.check())?;
            if verified.read {
                plan.record_read();
            } else {
                plan.record_no_read();
            }
            emit_match(path, self.save(content, verified), output)?;
        }
        batch.flush(pool, output)
    }

    fn exact_read<'file>(
        &self,
        plan: &ReadPlan,
        leading: bool,
        span: Option<Span>,
        files: impl Iterator<Item = (&'file str, &'file Blob)> + Clone,
        complete: bool,
    ) -> bool {
        if plan.isolated {
            return true;
        }
        let following_decisions = if leading {
            files
                .clone()
                .take(usize::from(SPARSE_DECISIONS))
                .take_while(|(_, blob)| self.can_skip_read(blob))
                .count()
        } else {
            0
        };
        if let Some(span) = span
            && (plan.decided != 0 || following_decisions != 0)
            && let Some(mode) = self.estimate_read(span, files, complete)
        {
            return mode == ReadMode::Exact;
        }
        plan.decided >= SPARSE_DECISIONS || following_decisions == usize::from(SPARSE_DECISIONS)
    }

    fn estimate_read<'file>(
        &self,
        span: Span,
        mut files: impl Iterator<Item = (&'file str, &'file Blob)>,
        complete: bool,
    ) -> Option<ReadMode> {
        let mut demands = [span; SEARCH_LOOKAHEAD];
        let mut used = 0;
        for (_, blob) in files.by_ref().take(SEARCH_LOOKAHEAD) {
            if blob.size() == 0 || self.can_skip_read(blob) {
                continue;
            }
            if let Blob::Stored(demand) = blob {
                demands[used] = *demand;
                used += 1;
            } else if !matches!(blob, Blob::Local { .. }) {
                return None;
            }
        }
        self.workspace.store.estimate_search_read(
            span,
            &demands[..used],
            complete && files.next().is_none(),
        )
    }

    fn can_skip_read(&self, blob: &Blob) -> bool {
        self.cache
            .can_skip_read(blob, &self.query, self.slice_query(), self.probes())
    }

    fn prepare<'file>(
        &self,
        path: &'file str,
        blob: &Blob,
        batch: &mut Batch<'file>,
        window: &ScanWindow<'_>,
    ) -> Result<Prepared, Fault> {
        let read = ReadView::new(blob)?;
        let content = Content::new(blob)?;
        if let Some(training) = window.training {
            training.record(content);
        }
        if let Some(found) = self.cache.get(&self.query, &content) {
            validate_local(blob)?;
            if let Some(training) = window.training {
                training.require(content);
            }
            return Ok(Prepared::Decided(found));
        }
        if batch.reuse(path, blob, content)? {
            return Ok(Prepared::Reused);
        }
        let summary = if self.cache.slices.excludes(self.slice_query(), content) {
            SummaryCheck::Decided(false)
        } else {
            self.cache.check_summary(&content, self.probes())
        };
        let (build_summary, reuse) = match summary {
            SummaryCheck::Decided(found) => {
                validate_local(blob)?;
                if let Some(training) = window.training {
                    training.require(content);
                }
                self.cache.insert(&self.query, content, found);
                return Ok(Prepared::Decided(found));
            }
            SummaryCheck::Read => (false, false),
            SummaryCheck::Reuse => (false, true),
            SummaryCheck::Build => (true, false),
        };
        Ok(Prepared::Verify(Candidate {
            read,
            content,
            build_summary,
            build_signature: window.eager_signature || reuse,
            group: window.training.and_then(|training| training.file(content)),
            exact: false,
        }))
    }

    fn verify(
        &self,
        mut candidate: Candidate,
        mut check: impl FnMut() -> Result<(), Fault>,
    ) -> Result<Verified, Fault> {
        let read = &candidate.read;
        let blob = read.blob();
        if matches!(blob, Blob::Chunks { .. }) {
            check()?;
            let mut validated_local = false;
            if let Some(found) =
                self.cache
                    .leaves
                    .verify(blob, &self.matcher, self.probes(), |offset, count| {
                        check()?;
                        if !validated_local {
                            validate_local(blob)?;
                            validated_local = true;
                        }
                        Ok(self.workspace.read_view_exact(read, offset, count)?)
                    })?
            {
                if !validated_local {
                    validate_local(blob)?;
                }
                check()?;
                if let Some(file) = candidate.group.take() {
                    file.abandon();
                }
                return Ok(Verified {
                    found,
                    read: validated_local,
                    built: Built::default(),
                });
            }
        }

        let group = candidate.group.take();
        let mut builders = self.builders_for(&candidate, group);
        let mut offset = 0;
        let mut matched = 0;
        let mut found = false;
        while offset < blob.size() {
            check()?;
            let count = read_size(blob, blob.size() - offset, offset);
            let bytes = if candidate.exact {
                self.workspace.read_view_exact(read, offset, count)?
            } else {
                self.workspace.read_view(read, offset, count)?
            };
            builders.extend(&bytes);
            if !found {
                found = self.matcher.contains(&bytes, &mut matched);
            }
            offset += count as u64;
        }
        let built = builders.finish();
        check()?;
        Ok(Verified {
            found,
            read: offset != 0,
            built,
        })
    }

    fn verify_stored(&self, mut candidate: Candidate, bytes: &[u8]) -> Result<Verified, Fault> {
        let Some(span) = candidate.parallel_span() else {
            return Err(Fault::Io);
        };
        verify_size(span.size, bytes.len())?;
        let group = candidate.group.take();
        let mut builders = self.builders_for(&candidate, group);
        builders.extend(bytes);
        let mut matched = 0;
        Ok(Verified {
            found: self.matcher.contains(bytes, &mut matched),
            read: true,
            built: builders.finish(),
        })
    }

    fn builders_for(&self, candidate: &Candidate, group: Option<groups::File>) -> Builders {
        let blob = candidate.read.blob();
        let mut builders = Builders {
            summary: candidate.build_summary.then(|| Builder::new(blob.size())),
            signature: None,
            group: group.map(|file| file.builder(candidate.content)),
            leaves: self.cache.leaves.builder(blob),
        };
        if candidate.build_signature {
            builders.signature = self.cache.slices.builder(candidate.content);
        }
        builders
    }

    fn save(&self, content: Content, result: Verified) -> bool {
        if let Some(summary) = result.built.summary {
            self.cache.summarize(content, summary);
        }
        if let Some(signature) = result.built.signature {
            self.cache.slices.insert(content, signature);
        }
        if let Some(leaves) = result.built.leaves {
            self.cache.leaves.insert(leaves);
        }
        self.cache.insert(&self.query, content, result.found);
        result.found
    }
}

const EAGER_SIGNATURE_EXPLICIT_FILES: usize = 8;
const SPARSE_DECISIONS: u8 = 8;
const SEARCH_LOOKAHEAD: usize = 16;

struct ReadPlan {
    isolated: bool,
    decided: u8,
}

impl ReadPlan {
    fn new(isolated: bool) -> Self {
        Self {
            isolated,
            decided: 0,
        }
    }

    fn record_no_read(&mut self) {
        self.decided = self.decided.saturating_add(1);
    }

    fn record_excluded_group(&mut self) {
        self.decided = self.decided.max(SPARSE_DECISIONS);
    }

    fn record_read(&mut self) {
        self.decided = 0;
    }
}

struct ScanWindow<'a> {
    eager_signature: bool,
    complete: bool,
    training: Option<&'a groups::Training<'a>>,
}

enum Prepared {
    Decided(bool),
    Reused,
    Verify(Candidate),
}

struct Candidate {
    read: ReadView,
    content: Content,
    build_summary: bool,
    build_signature: bool,
    group: Option<groups::File>,
    exact: bool,
}

impl Candidate {
    fn parallel_span(&self) -> Option<Span> {
        match *self.read.blob() {
            Blob::Stored(span) if (1..=MAX_IO as u64).contains(&span.size) => Some(span),
            _ => None,
        }
    }
}

struct Verified {
    found: bool,
    read: bool,
    built: Built,
}

struct Builders {
    summary: Option<Builder>,
    signature: Option<slices::Builder>,
    group: Option<groups::Builder>,
    leaves: Option<leaves::Builder>,
}

impl Builders {
    fn extend(&mut self, bytes: &[u8]) {
        if let Some(summary) = &mut self.summary {
            summary.extend(bytes);
        }
        if let Some(signature) = &mut self.signature {
            signature.extend(bytes);
        }
        if let Some(group) = &mut self.group {
            group.extend(bytes);
        }
        if let Some(leaves) = &mut self.leaves {
            leaves.extend(bytes);
        }
    }

    fn finish(self) -> Built {
        if let Some(group) = self.group {
            group.finish();
        }
        Built {
            summary: self.summary.map(Builder::finish),
            signature: self.signature.map(slices::Builder::finish),
            leaves: self.leaves.map(leaves::Builder::finish),
        }
    }
}

#[derive(Default)]
struct Built {
    summary: Option<Summary>,
    signature: Option<slices::Signature>,
    leaves: Option<leaves::Built>,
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
