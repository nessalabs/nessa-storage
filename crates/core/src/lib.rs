//! Blocking, concurrent byte-range reads from an immutable object.
//!
//! Each reader caches aligned blocks in memory. Reads batch adjacent missing
//! blocks within the requested range into calls of up to 1 MiB and 256 blocks.
//! Larger configured blocks are fetched individually. Concurrent reads share
//! in-flight blocks. A reader limits simultaneous source requests to eight.
//! The cache lock is released before calling the source.
//!
//! The cache budget limits retained payload bytes. Read results and data
//! being fetched or consumed by active reads can use additional memory.

use lru::LruCache;
use std::collections::HashMap;
use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Condvar, Mutex, OnceLock};

const MAX_BATCH_BYTES: usize = 1024 * 1024;
const MAX_BATCH_BLOCKS: usize = 256;
const MAX_IN_FLIGHT: usize = 8;

type Block = Arc<[u8]>;
type BatchResult = Result<Vec<Block>, Arc<io::Error>>;

/// Supplies exact byte ranges from a single immutable object version.
///
/// Implementations must support simultaneous calls on disjoint ranges and
/// return exactly `end - start` bytes. The reader requests nonempty ranges
/// bounded by the size supplied to [Reader::new].
pub trait RangeSource: Send + Sync {
    /// Reads the half-open byte range `[start, end)`.
    fn read_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>>;
}

/// Cumulative cache counters and current cache occupancy for one reader.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Requested blocks served by the resident cache.
    pub hits: u64,
    /// Requested blocks absent from the cache, including shared in-flight blocks.
    pub misses: u64,
    /// Source requests started, including failed and in-flight requests.
    pub fetches: u64,
    /// Bytes returned by source requests, including malformed responses.
    pub fetched_bytes: u64,
    /// Payload bytes currently retained in the resident cache.
    pub resident_bytes: u64,
    /// Resident blocks removed to stay within the cache budget.
    pub evictions: u64,
}

/// Reads and caches ranges for one immutable object version.
///
/// Give each object version its own reader and share that reader across
/// threads to reuse blocks and coordinate concurrent reads.
pub struct Reader {
    source: Arc<dyn RangeSource>,
    size: u64,
    block_size: u64,
    cache_bytes: u64,
    max_batch_blocks: u64,
    state: Mutex<State>,
    fetch_slot_available: Condvar,
}

struct State {
    cached: LruCache<u64, Block>,
    pending: HashMap<u64, Arc<Flight>>,
    in_flight: usize,
    stats: Stats,
}

struct Flight {
    first_block: u64,
    end_block: u64,
    result: OnceLock<BatchResult>,
}

enum Lookup {
    Cached(Block),
    Pending(Arc<Flight>),
    Fetch(Arc<Flight>),
}

impl Reader {
    /// Creates a reader for an object of the given size.
    ///
    /// The block size must be positive, and the largest block in the object
    /// must fit in a byte vector. A zero cache budget disables retention
    /// while keeping in-flight sharing. Blocks larger than the cache budget
    /// can still be read and are released when active reads finish with them.
    pub fn new(
        source: Arc<dyn RangeSource>,
        size: u64,
        block_size: usize,
        cache_bytes: usize,
    ) -> io::Result<Self> {
        if block_size == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "block size must be positive",
            ));
        }

        if size.min(block_size as u64) > isize::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the largest block exceeds the maximum byte vector length",
            ));
        }

        Ok(Self {
            source,
            size,
            block_size: block_size as u64,
            cache_bytes: cache_bytes as u64,
            max_batch_blocks: (MAX_BATCH_BYTES / block_size).clamp(1, MAX_BATCH_BLOCKS) as u64,
            state: Mutex::new(State {
                cached: LruCache::unbounded(),
                pending: HashMap::new(),
                in_flight: 0,
                stats: Stats::default(),
            }),
            fetch_slot_available: Condvar::new(),
        })
    }

    /// Returns the pinned object's size in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Returns a snapshot of this reader's statistics.
    pub fn stats(&self) -> Stats {
        self.state.lock().unwrap().stats
    }

    /// Reads up to `length` bytes starting at `offset`.
    ///
    /// Reads that cross EOF are truncated. Empty reads and offsets at or
    /// beyond EOF return an empty vector without contacting the source.
    /// Results larger than a byte vector can hold return an invalid input
    /// error. Failed fetches are shared by current waiters and can be retried
    /// by later reads.
    pub fn read_at(&self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let end = self.size.min(offset.saturating_add(length as u64));
        let mut output = Vec::new();
        if offset >= end {
            return Ok(output);
        }

        if end - offset > isize::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read exceeds the maximum byte vector length",
            ));
        }

        let end_block = (end - 1) / self.block_size + 1;
        let mut cursor = offset;
        while cursor < end {
            let block = cursor / self.block_size;
            let flight = match self.lookup(block, end_block) {
                Lookup::Cached(bytes) => {
                    cursor = self.append_block(&mut output, &bytes, cursor, end)?;
                    continue;
                }
                Lookup::Pending(flight) => flight,
                Lookup::Fetch(flight) => {
                    self.fetch(&flight);
                    flight
                }
            };

            let blocks = flight.result.wait().as_ref().map_err(copy_io_error)?;
            let first = (block - flight.first_block) as usize;
            for bytes in &blocks[first..] {
                cursor = self.append_block(&mut output, bytes, cursor, end)?;
                if cursor == end {
                    break;
                }
            }
        }

        Ok(output)
    }

    fn append_block(
        &self,
        output: &mut Vec<u8>,
        block: &[u8],
        cursor: u64,
        end: u64,
    ) -> io::Result<u64> {
        let start = (cursor % self.block_size) as usize;
        let count = (block.len() - start).min((end - cursor) as usize);
        output
            .try_reserve(count)
            .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
        output.extend_from_slice(&block[start..start + count]);
        Ok(cursor + count as u64)
    }

    fn lookup(&self, block: u64, end_block: u64) -> Lookup {
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(bytes) = state.cached.get(&block).cloned() {
                state.stats.hits = state.stats.hits.saturating_add(1);
                return Lookup::Cached(bytes);
            }
            if let Some(flight) = state.pending.get(&block).cloned() {
                let misses = end_block.min(flight.end_block) - block;
                state.stats.misses = state.stats.misses.saturating_add(misses);
                return Lookup::Pending(flight);
            }
            if state.in_flight < MAX_IN_FLIGHT {
                break;
            }
            // Recheck after waking in case another reader fetched this block
            // while no capacity was available.
            state = self.fetch_slot_available.wait(state).unwrap();
        }

        let limit = end_block.min(block.saturating_add(self.max_batch_blocks));
        let mut batch_end = block + 1;
        while batch_end < limit
            && !state.cached.contains(&batch_end)
            && !state.pending.contains_key(&batch_end)
        {
            batch_end += 1;
        }

        let flight = Arc::new(Flight {
            first_block: block,
            end_block: batch_end,
            result: OnceLock::new(),
        });
        for slot in block..batch_end {
            state.pending.insert(slot, Arc::clone(&flight));
        }

        state.in_flight += 1;
        state.stats.misses = state.stats.misses.saturating_add(batch_end - block);
        state.stats.fetches = state.stats.fetches.saturating_add(1);
        Lookup::Fetch(flight)
    }

    fn fetch(&self, flight: &Flight) {
        let start = flight.first_block * self.block_size;
        let end = self
            .size
            .min(flight.end_block.saturating_mul(self.block_size));
        let response = catch_unwind(AssertUnwindSafe(|| self.source.read_range(start, end)));
        let response = match response {
            Ok(response) => response,
            Err(panic) => {
                self.finish(
                    flight,
                    Err(Arc::new(io::Error::other("range source panicked"))),
                    0,
                );
                resume_unwind(panic);
            }
        };

        let fetched_bytes = response.as_ref().map_or(0, |bytes| bytes.len() as u64);
        let result = response.and_then(|bytes| {
            let expected = end - start;
            if fetched_bytes != expected {
                let kind = if fetched_bytes < expected {
                    io::ErrorKind::UnexpectedEof
                } else {
                    io::ErrorKind::InvalidData
                };
                return Err(io::Error::new(
                    kind,
                    format!(
                        "range {start}..{end} returned {fetched_bytes} bytes, expected {expected}"
                    ),
                ));
            }

            Ok(bytes
                .chunks(self.block_size as usize)
                .map(Arc::from)
                .collect())
        });
        self.finish(flight, result.map_err(Arc::new), fetched_bytes);
    }

    fn finish(&self, flight: &Flight, result: BatchResult, fetched_bytes: u64) {
        let mut state = self.state.lock().unwrap();
        state.stats.fetched_bytes = state.stats.fetched_bytes.saturating_add(fetched_bytes);

        if let Ok(blocks) = &result {
            for (index, bytes) in (flight.first_block..flight.end_block).zip(blocks) {
                let size = bytes.len() as u64;
                if size > self.cache_bytes {
                    continue;
                }
                while state.stats.resident_bytes > self.cache_bytes - size {
                    let (_, evicted) = state.cached.pop_lru().expect("resident cache is nonempty");
                    state.stats.resident_bytes -= evicted.len() as u64;
                    state.stats.evictions = state.stats.evictions.saturating_add(1);
                }
                state.cached.put(index, Arc::clone(bytes));
                state.stats.resident_bytes += size;
            }
        }
        for index in flight.first_block..flight.end_block {
            state.pending.remove(&index);
        }
        flight
            .result
            .set(result)
            .expect("a range batch is completed once");
        state.in_flight -= 1;
        self.fetch_slot_available.notify_all();
    }
}

fn copy_io_error(error: &Arc<io::Error>) -> io::Error {
    match error.raw_os_error() {
        Some(code) => io::Error::from_raw_os_error(code),
        None => io::Error::new(error.kind(), Arc::clone(error)),
    }
}
