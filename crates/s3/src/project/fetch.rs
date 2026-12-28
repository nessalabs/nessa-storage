use std::{io, ops::Range, sync::Arc, thread};

use nessa_storage_project::{CHUNK_BYTES, MAX_PENDING_BYTES, MAX_WHOLE_BYTES, Span, verify_span};

use super::{CHUNK_BATCH_BYTES, Origin, ReadBatch, S3Project, invalid_data};

const PARALLEL_GETS: usize = 4;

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

struct FetchedRange {
    files: Vec<Arc<[u8]>>,
    chunk_batch: Option<ReadBatch>,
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
}

pub(super) fn span_end(span: Span) -> io::Result<u64> {
    span.offset
        .checked_add(span.size)
        .filter(|end| {
            span.revision != 0
                && span.size <= MAX_WHOLE_BYTES as u64
                && *end <= MAX_PENDING_BYTES as u64
        })
        .ok_or_else(|| invalid_data("invalid S3 project span"))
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

    pub(super) fn read_demanded(&self, spans: &[Span]) -> io::Result<Vec<Arc<[u8]>>> {
        let demands = spans
            .iter()
            .enumerate()
            .map(|(index, &span)| {
                Ok(Demand {
                    index,
                    span,
                    end: span_end(span)?,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut read_ahead = false;
        let hits = {
            let mut cache = self.cache.lock().expect("project cache");
            spans
                .iter()
                .map(|&span| {
                    let hit = cache.get(span);
                    read_ahead = cache.observe_read(span);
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

        let _fetch_guard =
            (!missing.is_empty()).then(|| self.demand_fetch.lock().expect("project demand fetch"));
        let ranges = self.demanded_ranges(missing, &mut files)?;
        let read_ahead = read_ahead
            && ranges.len() == 1
            && spans.windows(2).all(|pair| {
                pair[0].size == CHUNK_BYTES as u64
                    && pair[1].size == CHUNK_BYTES as u64
                    && pair[0].revision == pair[1].revision
                    && pair[0].offset + pair[0].size == pair[1].offset
            });
        let mut chunk_batch = None;
        for wave in ranges.chunks(PARALLEL_GETS) {
            let bodies = match wave {
                [range] => {
                    let read_ahead = read_ahead
                        && range
                            .demands
                            .last()
                            .is_some_and(|demand| demand.index + 1 == spans.len());
                    vec![self.fetch_range(range, read_ahead)?]
                }
                _ => thread::scope(|scope| {
                    let tasks = wave
                        .iter()
                        .map(|range| {
                            thread::Builder::new()
                                .spawn_scoped(scope, || self.fetch_range(range, false))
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
                })?,
            };
            for (range, body) in wave.iter().zip(bodies) {
                for (demand, bytes) in range.demands.iter().zip(body.files) {
                    files[demand.index] = Some(bytes);
                }
                if body.chunk_batch.is_some() {
                    chunk_batch = body.chunk_batch;
                }
            }
        }
        let files = files
            .into_iter()
            .map(|bytes| bytes.expect("demanded span"))
            .collect::<Vec<_>>();
        let mut cache = self.cache.lock().expect("project cache");
        if let Some(batch) = chunk_batch {
            cache.set_chunk_batch(batch);
        }
        for (&span, bytes) in spans.iter().zip(&files) {
            cache.insert(span, bytes.clone());
        }
        Ok(files)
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
            let origin = match self.cached_origin(revision) {
                Some(origin) => origin,
                None => self.payload_origin(
                    revision,
                    source.iter().map(|demand| (demand.span, demand.end)),
                )?,
            };
            for demand in source {
                if demand.end > origin.payload_size {
                    return Err(invalid_data("S3 project span extends into the index"));
                }
                let hit = self.cache.lock().expect("project cache").get(demand.span);
                if let Some(bytes) = self.cached_span(demand.span, hit)? {
                    files[demand.index] = Some(bytes);
                    continue;
                }
                if let Some(last) = ranges
                    .last_mut()
                    .filter(|last| last.covers_adjacent(&demand))
                {
                    last.append(demand);
                } else {
                    ranges.push(FetchRange {
                        revision,
                        origin: origin.clone(),
                        bytes: demand.span.offset..demand.end,
                        demands: vec![demand],
                    });
                }
            }
        }
        Ok(ranges)
    }

    fn fetch_range(&self, range: &FetchRange, read_ahead: bool) -> io::Result<FetchedRange> {
        let mut fetched = range.bytes.clone();
        if read_ahead {
            fetched.end = fetched
                .end
                .max((fetched.start + CHUNK_BATCH_BYTES).min(range.origin.payload_size));
        }
        let bytes = if fetched.is_empty() {
            Vec::new()
        } else {
            self.transport.read_range(
                &self.bucket,
                &self.key(range.revision),
                &range.origin.etag,
                fetched.clone(),
                range.origin.size,
            )?
        };
        if let [demand] = range.demands.as_slice()
            && fetched == range.bytes
        {
            verify_span(demand.span, &bytes)?;
            return Ok(FetchedRange {
                files: vec![bytes.into()],
                chunk_batch: None,
            });
        }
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
            .collect::<io::Result<_>>()?;
        let chunk_batch = (fetched.end > range.bytes.end).then(|| ReadBatch {
            revision: range.revision,
            offset: fetched.start,
            max_span_size: CHUNK_BYTES as u64,
            bytes: bytes.into(),
        });
        Ok(FetchedRange { files, chunk_batch })
    }
}
