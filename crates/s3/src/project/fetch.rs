use std::{
    collections::{HashSet, VecDeque},
    io,
    ops::Range,
    sync::{Arc, Condvar, Mutex},
    thread,
};

use nessa_storage_project::{
    CHUNK_BYTES, MAX_PENDING_BYTES, MAX_WHOLE_BYTES, ReadMode, Span, verify_span,
};

use super::{
    CHUNK_BATCH_BYTES, Origin, ReadBatch, S3Project, SMALL_WINDOW_BYTES, invalid_data,
    small_window_start,
};

const PARALLEL_GETS: usize = 4;
const SEARCH_DEMANDS: usize = 128;
const SEARCH_RANGE_BYTES: u64 = 1024 * 1024;
const SEARCH_GAP_BYTES: u64 = 4 * 1024;
const SEARCH_OVERFETCH_DIVISOR: u64 = 4;
const REQUEST_CHARGE_BYTES: u64 = 4 * 1024;
const TRANSFER_RATE_BYTES_PER_SECOND: u64 = 32 * 1024 * 1024;
const REQUEST_LATENCY_MILLIS: u64 = 1;
const REQUEST_COST_BYTES: u64 =
    REQUEST_CHARGE_BYTES + TRANSFER_RATE_BYTES_PER_SECOND * REQUEST_LATENCY_MILLIS / 1000;

#[derive(Clone, Copy, PartialEq, Eq)]
enum FetchKey {
    Range { revision: u64, start: u64, end: u64 },
    Origin(u64),
}

impl FetchKey {
    fn range(revision: u64, bytes: &Range<u64>) -> Self {
        Self::Range {
            revision,
            start: bytes.start,
            end: bytes.end,
        }
    }
}

#[derive(Default)]
pub(super) struct PayloadGets {
    slots: Mutex<[Option<FetchKey>; PARALLEL_GETS]>,
    available: Condvar,
}

struct Permit<'a> {
    pool: &'a PayloadGets,
    slot: usize,
}

impl PayloadGets {
    fn acquire(&self, keys: impl Iterator<Item = FetchKey> + Clone) -> Vec<(usize, Permit<'_>)> {
        let slots = self.slots.lock().expect("project payload GETs");
        let mut slots = self
            .available
            .wait_while(slots, |slots| {
                slots.iter().all(Option::is_some)
                    || keys.clone().all(|key| slots.contains(&Some(key)))
            })
            .expect("project payload GETs");
        let mut permits = Vec::with_capacity(PARALLEL_GETS);
        for (index, key) in keys.enumerate() {
            let Some(slot) = slots.iter().position(Option::is_none) else {
                break;
            };
            if !slots.contains(&Some(key)) {
                slots[slot] = Some(key);
                permits.push((index, Permit { pool: self, slot }));
            }
        }
        permits
    }

    fn one(&self, key: FetchKey) -> Permit<'_> {
        self.acquire(std::iter::once(key))
            .pop()
            .expect("one payload GET permit")
            .1
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        self.pool.slots.lock().expect("project payload GETs")[self.slot] = None;
        self.pool.available.notify_all();
    }
}

struct Demand {
    index: usize,
    span: Span,
    end: u64,
}

struct FetchRange {
    revision: u64,
    origin: Arc<Origin>,
    bytes: Range<u64>,
    demands: Vec<Demand>,
}

impl FetchRange {
    fn covers_adjacent(&self, demand: &Demand) -> bool {
        self.revision == demand.span.revision
            && demand.span.offset <= self.bytes.end
            && demand.end <= self.bytes.end.max(self.bytes.start + CHUNK_BATCH_BYTES)
    }

    fn append(&mut self, demand: Demand) {
        self.bytes.end = self.bytes.end.max(demand.end);
        self.demands.push(demand);
    }

    fn payload_range(&self, read_ahead: bool) -> Range<u64> {
        let mut bytes = self.bytes.clone();
        if read_ahead {
            bytes.end = bytes
                .end
                .max((bytes.start + CHUNK_BATCH_BYTES).min(self.origin.payload_size));
        }
        bytes
    }
}

fn span_end(span: Span) -> io::Result<u64> {
    span.offset
        .checked_add(span.size)
        .filter(|end| {
            span.revision != 0
                && span.size <= MAX_WHOLE_BYTES as u64
                && *end <= MAX_PENDING_BYTES as u64
        })
        .ok_or_else(|| invalid_data("invalid S3 project span"))
}

fn span_demands(spans: &[Span]) -> io::Result<Vec<Demand>> {
    spans
        .iter()
        .enumerate()
        .map(|(index, &span)| {
            Ok(Demand {
                index,
                span,
                end: span_end(span)?,
            })
        })
        .collect()
}

fn search_cover<'a>(mut demands: impl Iterator<Item = &'a Demand>) -> Option<Range<u64>> {
    let first = demands.next()?;
    let mut range = first.span.offset..first.end;
    if range.is_empty() || range.end - range.start > SEARCH_RANGE_BYTES {
        return None;
    }
    let mut distinct = false;
    let mut gaps = 0;
    for demand in demands {
        if demand.span.revision != first.span.revision || demand.span.size == 0 {
            return None;
        }
        let gap = demand.span.offset.saturating_sub(range.end);
        if gap > SEARCH_GAP_BYTES {
            return None;
        }
        distinct |= demand.span.offset != first.span.offset || demand.end != first.end;
        gaps += gap;
        range.end = range.end.max(demand.end);
        if range.end - range.start > SEARCH_RANGE_BYTES {
            return None;
        }
    }
    let demanded = range.end - range.start - gaps;
    (distinct && gaps <= demanded / SEARCH_OVERFETCH_DIVISOR).then_some(range)
}

pub(super) fn can_merge_search(spans: &[Span]) -> bool {
    if !(2..=SEARCH_DEMANDS).contains(&spans.len()) {
        return false;
    }
    let Ok(mut demands) = span_demands(spans) else {
        return false;
    };
    demands.sort_unstable_by_key(|demand| (demand.span.revision, demand.span.offset));
    search_cover(demands.iter()).is_some()
}

pub(super) fn estimate_search_read(
    span: Span,
    following: &[Span],
    complete: bool,
    payload_size: u64,
) -> Option<ReadMode> {
    if following.len() > SEARCH_DEMANDS {
        return None;
    }
    let mut end = span_end(span).ok()?;
    let start = small_window_start(span, end)?;
    let limit = start.checked_add(SMALL_WINDOW_BYTES)?.min(payload_size);
    if end > limit {
        return None;
    }
    let mut demanded = span.size;
    let mut saved_requests = 0_u64;
    let mut beyond_window = false;
    let mut contents = HashSet::new();
    contents.insert((span.size, span.digest));
    for &next in following {
        let next_end = span_end(next).ok()?;
        if next.revision != span.revision
            || next.size == 0
            || next.offset < end
            || next_end > payload_size
        {
            return None;
        }
        if next.offset >= limit {
            beyond_window = true;
        } else {
            if next_end > limit || !contents.insert((next.size, next.digest)) {
                return None;
            }
            if next.offset - end > SEARCH_GAP_BYTES {
                saved_requests += 1;
            }
            demanded = demanded.checked_add(next.size)?;
        }
        end = next_end;
    }
    if !complete && !beyond_window {
        return None;
    }
    let waste = (limit - start).checked_sub(demanded)?;
    let savings = saved_requests.checked_mul(REQUEST_COST_BYTES)?;
    if waste < savings {
        Some(ReadMode::Adaptive)
    } else if demanded == span.size && waste != 0 {
        Some(ReadMode::Exact)
    } else {
        None
    }
}

fn append_exact_range(ranges: &mut Vec<FetchRange>, origin: &Arc<Origin>, demand: Demand) {
    if let Some(last) = ranges
        .last_mut()
        .filter(|last| last.covers_adjacent(&demand))
    {
        last.append(demand);
    } else {
        ranges.push(FetchRange {
            revision: demand.span.revision,
            origin: origin.clone(),
            bytes: demand.span.offset..demand.end,
            demands: vec![demand],
        });
    }
}

impl S3Project {
    pub(super) fn cached_origin(&self, revision: u64) -> Option<Arc<Origin>> {
        let mut cache = self.cache.lock().expect("project cache");
        cache
            .origins
            .get(&revision)
            .cloned()
            .or_else(|| cache.known_origin(revision))
    }

    fn resolve_origin(
        &self,
        revision: u64,
        demands: impl IntoIterator<Item = (Span, u64)>,
    ) -> io::Result<Arc<Origin>> {
        if let Some(origin) = self.cached_origin(revision) {
            return Ok(origin);
        }
        let _permit = self.payload_gets.one(FetchKey::Origin(revision));
        match self.cached_origin(revision) {
            Some(origin) => Ok(origin),
            None => self.payload_origin(revision, demands),
        }
    }

    pub(super) fn read_span(&self, span: Span, mode: ReadMode) -> io::Result<Arc<[u8]>> {
        let end = span_end(span)?;
        let adaptive = mode == ReadMode::Adaptive;
        let (hit, read_ahead) = {
            let mut cache = self.cache.lock().expect("project cache");
            (cache.get(span), adaptive && cache.observe_read(span))
        };
        if let Some(bytes) = self.cached_span(span, hit)? {
            return Ok(bytes);
        }
        let origin = self.resolve_origin(span.revision, [(span, end)])?;
        if end > origin.payload_size {
            return Err(invalid_data("S3 project span extends into the index"));
        }
        let (range, max_span_size, is_window) = if read_ahead {
            (
                span.offset..(span.offset + CHUNK_BATCH_BYTES).min(origin.payload_size),
                CHUNK_BYTES as u64,
                false,
            )
        } else if adaptive && let Some(offset) = small_window_start(span, end) {
            (
                offset..(offset + SMALL_WINDOW_BYTES).min(origin.payload_size),
                SMALL_WINDOW_BYTES,
                true,
            )
        } else {
            (span.offset..end, span.size, false)
        };
        let _permit = self
            .payload_gets
            .one(FetchKey::range(span.revision, &range));
        let hit = self.cache.lock().expect("project cache").get(span);
        if let Some(bytes) = self.cached_span(span, hit)? {
            return Ok(bytes);
        }

        let start = range.start;
        let bytes = self.read_payload(span.revision, &origin, range)?;
        let file = &bytes[(span.offset - start) as usize..(end - start) as usize];
        verify_span(span, file)?;
        let partial = file.len() != bytes.len();
        let file = partial.then(|| Arc::from(file));
        let bytes: Arc<[u8]> = bytes.into();
        let file = file.unwrap_or_else(|| bytes.clone());
        let mut cache = self.cache.lock().expect("project cache");
        if partial || is_window {
            let batch = ReadBatch {
                revision: span.revision,
                offset: start,
                max_span_size,
                bytes,
            };
            if read_ahead {
                cache.set_chunk_batch(batch);
            } else {
                cache.set_small_window(batch, origin)?;
            }
        }
        cache.insert(span, file.clone());
        Ok(file)
    }

    fn read_payload(
        &self,
        revision: u64,
        origin: &Origin,
        range: Range<u64>,
    ) -> io::Result<Vec<u8>> {
        if range.is_empty() {
            return Ok(Vec::new());
        }
        self.transport.read_range(
            &self.bucket,
            &self.key(revision),
            &origin.etag,
            range,
            origin.size,
        )
    }

    pub(super) fn read_spans(&self, spans: &[Span], mode: ReadMode) -> io::Result<Vec<Arc<[u8]>>> {
        match spans {
            [] => Ok(Vec::new()),
            [span] => self.read_span(*span, mode).map(|bytes| vec![bytes]),
            _ => self.read_demanded(spans, mode, false),
        }
    }

    pub(super) fn read_search_spans(&self, spans: &[Span]) -> io::Result<Vec<Arc<[u8]>>> {
        if !(2..=SEARCH_DEMANDS).contains(&spans.len()) {
            return self.read_spans(spans, ReadMode::Exact);
        }
        self.read_demanded(spans, ReadMode::Exact, true)
    }

    fn read_demanded(
        &self,
        spans: &[Span],
        mode: ReadMode,
        search: bool,
    ) -> io::Result<Vec<Arc<[u8]>>> {
        let demands = span_demands(spans)?;
        let mut read_ahead = false;
        let hits = {
            let mut cache = self.cache.lock().expect("project cache");
            spans
                .iter()
                .map(|&span| {
                    let hit = cache.get(span);
                    read_ahead = mode == ReadMode::Adaptive && cache.observe_read(span);
                    hit
                })
                .collect::<Vec<_>>()
        };
        let mut files = vec![None; spans.len()];
        let mut missing = Vec::new();
        for (demand, hit) in demands.into_iter().zip(hits) {
            match self.cached_span(demand.span, hit)? {
                Some(bytes) => files[demand.index] = Some(bytes),
                None => missing.push(demand),
            }
        }

        let mut ranges = self.demanded_ranges(missing, &mut files)?;
        if search {
            self.merge_search_ranges(&mut ranges, &mut files)?;
        }
        let read_ahead = read_ahead
            && ranges.len() == 1
            && spans.windows(2).all(|pair| {
                pair[0].size == CHUNK_BYTES as u64
                    && pair[1].size == CHUNK_BYTES as u64
                    && pair[0].revision == pair[1].revision
                    && pair[0].offset + pair[0].size == pair[1].offset
            });
        let read_ahead = read_ahead
            && ranges
                .first()
                .and_then(|range| range.demands.last())
                .is_some_and(|demand| demand.index + 1 == spans.len());
        let mut remaining = VecDeque::from(ranges);
        while !remaining.is_empty() {
            let keys = remaining
                .iter()
                .map(|range| FetchKey::range(range.revision, &range.bytes));
            let permits = self.payload_gets.acquire(keys);
            let mut wave = permits
                .into_iter()
                .rev()
                .map(|(index, permit)| (remaining.remove(index).expect("reserved range"), permit))
                .collect::<Vec<_>>();
            wave.reverse();
            let bodies = if wave.len() == 1 {
                let (range, _permit) = wave.pop().expect("one reserved range");
                vec![self.fetch_range(range, read_ahead)?]
            } else {
                thread::scope(|scope| {
                    let tasks = wave
                        .into_iter()
                        .map(|(range, permit)| {
                            thread::Builder::new().spawn_scoped(scope, move || {
                                let _permit = permit;
                                self.fetch_range(range, false)
                            })
                        })
                        .collect::<Vec<_>>();
                    tasks
                        .into_iter()
                        .map(|task| {
                            task?
                                .join()
                                .map_err(|_| io::Error::other("S3 range worker stopped"))?
                        })
                        .collect::<Vec<_>>()
                        .into_iter()
                        .collect::<io::Result<Vec<_>>>()
                })?
            };
            for (range, bytes) in bodies {
                for (demand, bytes) in range.demands.iter().zip(bytes) {
                    files[demand.index] = Some(bytes);
                }
            }
        }
        Ok(files
            .into_iter()
            .map(|bytes| bytes.expect("demanded span"))
            .collect())
    }

    fn demanded_ranges(
        &self,
        mut missing: Vec<Demand>,
        files: &mut [Option<Arc<[u8]>>],
    ) -> io::Result<Vec<FetchRange>> {
        missing.sort_unstable_by_key(|demand| (demand.span.revision, demand.span.offset));
        let mut missing = missing.into_iter().peekable();
        let mut ranges: Vec<FetchRange> = Vec::new();
        while let Some(first) = missing.next() {
            let revision = first.span.revision;
            let mut source = vec![first];
            while missing
                .peek()
                .is_some_and(|demand| demand.span.revision == revision)
            {
                source.push(missing.next().expect("next demand at the same revision"));
            }
            let origin = self.resolve_origin(
                revision,
                source.iter().map(|demand| (demand.span, demand.end)),
            )?;
            for demand in source {
                if demand.end > origin.payload_size {
                    return Err(invalid_data("S3 project span extends into the index"));
                }
                let hit = self.cache.lock().expect("project cache").get(demand.span);
                if let Some(bytes) = self.cached_span(demand.span, hit)? {
                    files[demand.index] = Some(bytes);
                    continue;
                }
                append_exact_range(&mut ranges, &origin, demand);
            }
        }
        Ok(ranges)
    }

    fn merge_search_ranges(
        &self,
        ranges: &mut Vec<FetchRange>,
        files: &mut [Option<Arc<[u8]>>],
    ) -> io::Result<()> {
        let Some(cover) = search_cover(ranges.iter().flat_map(|range| &range.demands)) else {
            return Ok(());
        };
        let first = &ranges[0];
        let revision = first.revision;
        let origin = first.origin.clone();
        let permit = self.payload_gets.one(FetchKey::range(revision, &cover));
        let mut missing = Vec::new();
        for demand in ranges.drain(..).flat_map(|range| range.demands) {
            let hit = self.cache.lock().expect("project cache").get(demand.span);
            match self.cached_span(demand.span, hit)? {
                Some(bytes) => files[demand.index] = Some(bytes),
                None => missing.push(demand),
            }
        }

        if search_cover(missing.iter()).as_ref() != Some(&cover) {
            drop(permit);
            for demand in missing {
                append_exact_range(ranges, &origin, demand);
            }
            return Ok(());
        }
        let range = FetchRange {
            revision,
            origin,
            bytes: cover,
            demands: missing,
        };
        let (range, bytes) = self.fetch_uncached_range(range, false)?;
        for (demand, bytes) in range.demands.iter().zip(bytes) {
            files[demand.index] = Some(bytes);
        }
        Ok(())
    }

    fn fetch_range(
        &self,
        range: FetchRange,
        read_ahead: bool,
    ) -> io::Result<(FetchRange, Vec<Arc<[u8]>>)> {
        let cached: Option<Vec<_>> = range
            .demands
            .iter()
            .map(|demand| {
                let hit = self.cache.lock().expect("project cache").get(demand.span);
                self.cached_span(demand.span, hit)
            })
            .collect::<io::Result<_>>()?;
        if let Some(files) = cached {
            return Ok((range, files));
        }

        self.fetch_uncached_range(range, read_ahead)
    }

    fn fetch_uncached_range(
        &self,
        range: FetchRange,
        read_ahead: bool,
    ) -> io::Result<(FetchRange, Vec<Arc<[u8]>>)> {
        let fetched = range.payload_range(read_ahead);
        let bytes = self.read_payload(range.revision, &range.origin, fetched.clone())?;
        let prefetched = fetched.end > range.bytes.end;
        let (files, chunk_batch): (Vec<Arc<[u8]>>, _) = if let [demand] = range.demands.as_slice()
            && !prefetched
        {
            verify_span(demand.span, &bytes)?;
            (vec![bytes.into()], None)
        } else {
            let files = range
                .demands
                .iter()
                .map(|demand| {
                    let start = (demand.span.offset - fetched.start) as usize;
                    let end = (demand.end - fetched.start) as usize;
                    let file = &bytes[start..end];
                    verify_span(demand.span, file)?;
                    Ok(Arc::from(file))
                })
                .collect::<io::Result<Vec<_>>>()?;
            let chunk_batch = prefetched.then(|| ReadBatch {
                revision: range.revision,
                offset: fetched.start,
                max_span_size: CHUNK_BYTES as u64,
                bytes: bytes.into(),
            });
            (files, chunk_batch)
        };
        let mut cache = self.cache.lock().expect("project cache");
        if let Some(batch) = chunk_batch {
            cache.set_chunk_batch(batch);
        }
        for (demand, bytes) in range.demands.iter().zip(&files) {
            cache.insert(demand.span, bytes.clone());
        }
        Ok((range, files))
    }
}
