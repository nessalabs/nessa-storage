# Version-pinned movie ranges

The disposable FSKit lab uses an actor for cached and in-flight blocks, a pure model for range bounds and read-ahead sizing, and an HTTP adapter for meter requests and response validation.

| State and event | Transition | Mock check |
| --- | --- | --- |
| Connect with authenticated catalog | Select and pin the size and SHA of the [selected movie](representation.md) | catalogAndRangeValidation, representationSelection |
| Read at, beyond, or across EOF | Reject invalid arguments, clamp to the known size, and copy only requested bytes from blocks aligned to the configured block size | alignedAndEOF |
| General sequential reads with measurable consumption | Use measured consumption and block completion time to size the window from one to five blocks. A discontinuity clears the consumption estimate and predictive window | adaptiveLookahead |
| General reader scans multiple blocks in one read | Pipeline up to five nearby requested blocks, without extending past the read unless predictive read-ahead is active | alignedAndEOF, seekPriority |
| Seek during read-ahead | Serve queued demand before starting new speculation. Reserve at most six logical blocks, with at most five for speculative work | seekPriority, coalescingAndLimit |
| Two callers need the same block | Join the existing queued or in-flight request | coalescingAndLimit |
| A caller cancels | Resume its waiter promptly, remove demand with no remaining waiter, and account for started transfers until they finish | canceledWaiters, canceledSpeculation |
| The replay waits for idle | Wake only after reads and scheduled flights drain through success or failure | canceledWaiters, canceledSpeculation |
| A completed block would exceed 20 MiB | Evict least-recently-used completed blocks outside active flights before insertion | eviction |
| A movie first requests bytes at offset zero | Fetch up to two blocks together, clipped at EOF. Only an opening at zero arms the one-time follow-up at the prefix boundary | movieOpening, movieCrossingAndEOF, movieFollowUp, movieSparseRead |
| Two adjacent movie blocks are missing | Share a verified response, including callers waiting for the second half. Reserve logical capacity for an unrelated seek | movieOpeningJoinAndCancellation, seekPriority |
| Stable movie reads see variable completion times | Size the lead using observed progress, average delay and absolute deviation. On the opted-in streaming path allow up to 18 blocks, with the shorter general limit retained for sparse reads. See [startup and seek](seek.md) for the bounded waits. A short duplicate probe retains the pace. A seek clears it | movieTiming |
| An opening pair is still receiving its tail | Serve requests fully covered by its independently verified first block and permit the next demand to overlap the transfer | overlapWhileOpening |
| First block is verified, tail fails | Preserve the first block. Fail any request spanning the pair, even if the failure races waiter resumption. A new tail demand can retry | streamingCorruptTail, streamingCrossingFailure |
| Repeated callback or eviction pressure while the tail is pending | Accept a prefix once per flight. Pin its cache entry, retain both reservations, ignore late callbacks after termination | streamingRepeatedPrefix, heldPrefixEviction |
| A grouped transfer without an independent digest is short or corrupt | No member enters cache. Signal one failure, end speculation for that failed demand and allow new demand | movieGroupFailure, movieFailedScan |
| A foreground response fails | Return the error to its callers and leave a later read free to fetch again | failureAndRetry |
| A speculative response fails | Suppress another speculative attempt while the block remains in the current window. Notify any joined caller of the terminal error and let a later demand fetch again | prefetchFailure, joinedPrefetchFailure |

Bounds and output copying take O(blocks touched + bytes returned) per read. Each scheduling pass considers up to 18 movie candidates or five general candidates. Dispatch and cancellation use indexed queue entries. Dispatch skips canceled tickets at amortized constant cost. The completed LRU contains at most the cache limit divided by the block size in full blocks plus a final partial block. Caller output buffers, verification and splitting temporaries, and at most six in-flight logical blocks are outside the completed cache's 20 MiB bound.

## Running the mock checks

Run `just eval fskit reads` from the repository root or standalone lab. The mock HTTP protocol handles all requests in process.

The prefix channel belongs to one transfer group. It buffers at most one block and closes before the group releases either slot. A subscriber checks the prefix length and consumes it at most once across retries. The transport verifies the version and both digest headers before emitting an independently verified first block. A request spanning the two blocks waits for the entire verified pair. See [transport checks](Tests/retry.md).
