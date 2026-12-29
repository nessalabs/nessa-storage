use std::{io, ops::Range, sync::Arc};

use nessa_storage_project::Span;

use super::{Origin, S3Project};

struct Resident {
    offset: u64,
    chunk_batch: bool,
    bytes: Arc<[u8]>,
}

impl Resident {
    fn end(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }
}

pub(super) struct PayloadBody {
    pub(super) range: Range<u64>,
    pub(super) bytes: Vec<u8>,
    sources: Vec<(Range<u64>, Arc<[u8]>)>,
}

impl PayloadBody {
    pub(super) fn verify(&self, project: &S3Project, span: Span) -> io::Result<&[u8]> {
        let end = span.offset + span.size;
        let file = &self.bytes
            [(span.offset - self.range.start) as usize..(end - self.range.start) as usize];
        project.verify_cached_span(
            span,
            file,
            self.sources
                .iter()
                .filter(|(range, _)| range.start < end && span.offset < range.end)
                .map(|(_, bytes)| bytes),
        )?;
        Ok(file)
    }
}

fn missing_range(wanted: &Range<u64>, residents: &[Resident]) -> Range<u64> {
    let mut cursor = wanted.start;
    let mut missing = wanted.end..wanted.end;
    for resident in residents {
        let start = resident.offset.min(wanted.end);
        if start > cursor {
            if !missing.is_empty() {
                return wanted.clone();
            }
            missing = cursor..start;
        }
        cursor = cursor.max(resident.end().min(wanted.end));
    }
    if cursor < wanted.end {
        if !missing.is_empty() {
            return wanted.clone();
        }
        missing = cursor..wanted.end;
    }
    missing
}

impl S3Project {
    pub(super) fn read_covered_payload(
        &self,
        revision: u64,
        origin: &Origin,
        mut wanted: Range<u64>,
        demand: Range<u64>,
        forward: bool,
    ) -> io::Result<PayloadBody> {
        let mut residents: Vec<_> = {
            let cache = self.cache.lock().expect("project cache");
            cache.check_origin(revision, origin)?;
            cache
                .chunk_batch
                .iter()
                .map(|batch| (true, batch))
                .chain(
                    cache
                        .small_windows
                        .iter()
                        .map(|(_, window)| (false, window)),
                )
                .filter(|(_, batch)| {
                    batch.batch.revision == revision
                        && batch.origin.as_ref() == origin
                        && batch.batch.offset < wanted.end
                        && batch.batch.offset + batch.batch.bytes.len() as u64 > wanted.start
                })
                .map(|(chunk_batch, batch)| Resident {
                    offset: batch.batch.offset,
                    chunk_batch,
                    bytes: batch.batch.bytes.clone(),
                })
                .collect()
        };
        residents.sort_unstable_by_key(|resident| resident.offset);
        if wanted != demand && missing_range(&demand, &residents).is_empty() {
            wanted = demand;
        } else if forward
            && let Some(resident) = residents
                .iter()
                .find(|resident| resident.end() > demand.end)
        {
            let cutoff = demand.end.max(resident.offset);
            if cutoff < wanted.end {
                wanted.end = cutoff;
                if resident.chunk_batch {
                    wanted.end = demand.end;
                }
            }
        }
        let missing = missing_range(&wanted, &residents);
        let body = self.read_payload(revision, origin, missing.clone())?;
        if missing == wanted {
            return Ok(PayloadBody {
                range: wanted,
                bytes: body,
                sources: Vec::new(),
            });
        }

        let mut bytes = vec![0; (wanted.end - wanted.start) as usize];
        let mut sources = Vec::new();
        let mut copied_end = wanted.start;
        for resident in residents {
            let start = copied_end.max(resident.offset);
            let end = wanted.end.min(resident.end());
            if start < end {
                bytes[(start - wanted.start) as usize..(end - wanted.start) as usize]
                    .copy_from_slice(
                        &resident.bytes
                            [(start - resident.offset) as usize..(end - resident.offset) as usize],
                    );
                sources.push((start..end, resident.bytes));
                copied_end = end;
            }
        }
        if !missing.is_empty() {
            bytes[(missing.start - wanted.start) as usize..(missing.end - wanted.start) as usize]
                .copy_from_slice(&body);
        }
        Ok(PayloadBody {
            bytes,
            range: wanted,
            sources,
        })
    }
}
