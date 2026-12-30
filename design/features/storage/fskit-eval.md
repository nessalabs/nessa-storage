# FSKit lab evaluation

A developer needs to reproduce missed frames, wasteful reads and bad exports without cloud credentials. Keep this in evals/fskit, outside the product launcher. This isolated lab reads a single pinned movie with one authorization scope per reader. The spec-test product receipts are separate.

## Entry and evidence

- Run `just eval fskit` for deterministic offline checks on macOS, including Swift scheduling, transport mocks and Python guard tests. Emit one JSON report and nonzero status for missing prerequisites or failures. Offer a portable subset on Linux. Separate loopback replay and live profiles from deterministic gates.
- Read-ahead follows measured service time and demand, stays bounded and resets on a discontinuity. Reserve a demand slot. Test EOF, overlaps, failed prefetch, contention, stale replies, retries and cancellation on the actual reader.
- Withhold interrupted output. On reconnect reopen a pinned read-only project in a fresh process. Reject wrong or stale output and never replace a previous result. This is a synthetic fixture check only.
- Record mount idle, exit and final allocation, remote requests and unique payload. Count read-ahead. Correlate service and meter with request IDs. Do not infer smooth playback from clock time.

## Cost and failure

For n bytes spanning b blocks, budget O(n + b * (C + W)) work under fixed concurrency with C LRU entries and W lookahead slots. Additional queue work depends on waiting callers. Check cache and buffer bounds independently of file size. An unsuccessful read produces an error. A renderer may conceal that failure with old pixels. Check decoded output separately. The lab scenarios own the detailed transitions.


## Regression checks

- Replay five recorded demand sequences with a frozen clock and drain transfers between reads. Compare bytes against their absolute offsets. Check simulated fetch totals against scheduler events, unique demand coverage and the reviewed ceilings in `budgets.json`. Exercise timing separately using seeded HTTP replay.
- Repeat 128 scattered reads twice per position at three virtual sizes. Reject growth past 128 calls, 64 MiB transferred or 20 MiB of retained payload for this workload. Include negative controls for missing work and undercounting.
- For R recorded intervals, union and latency calculations use O(R log R) time and O(R) space. The Swift reader holds up to 20 MiB of completed blocks and six 512 KiB logical blocks in flight, plus transport copies, pending callers and output buffers. A checksum per block across a whole object would need O(file size / block size) metadata. The test oracle is deliberately limited to one movie.
- Connection reuse alone left large playback gaps. Increasing concurrency with 2 MiB blocks increased wasted transfer in the recorded runs. The smaller block reduces the amount discarded on a seek, at a measured cost in requests and startup. Recheck both directions on other workloads.

## Coalesced streaming reads

The film opens with a series of tiny header reads and a jump into the next megabyte. Measure transfer at first frame, playback gaps and seek lag as well as total GETs and bytes. Reuse the range model and reader and keep the storage service unchanged.

- START-01. Media playback can fetch one bounded opening prefix on first demand at zero. Idle mounts, sparse reads in the general reader and seeks outside that prefix must not trigger it. Check with an explicit access policy, captured application reads, byte markers, tiny objects, EOF and cold seeks.
- START-02. One verified response can fill adjacent logical blocks. Merge only contiguous eligible blocks within a requested or predicted window. Never bridge a cached, failed or busy block or fetch after EOF. Count actual transfers independently. Respond to any overlapping reader once, preserve demand capacity and the existing bounds of 20 MiB completed and six 512 KiB blocks in flight. Check shared reads, retries, cancellation, priority, corruption and eviction.
- START-03. Without an independently verified first block, no part of a failed group may enter the cache. See the playback rules below for separate verification. The meter uses a precomputed hash of each permitted synthetic span independent of received bytes. Reject wrong versions, lengths, hash mismatch, errors and partial data before splitting. Test downstream corruption with a clean retry.
- START-04. Run the same just eval fskit before and after. Do not relax existing byte ceilings. Use a fresh mount per live trial on the same Mac, with the same Floci object and native content. Compare time to first frame, ten seconds of playback, seek to 80, GETs, egress including late ranges, peak extension and player RSS, and local allocated growth. Disclose regressions and emulator limitations.
- Work per group stays linear in the verified bytes plus bounded candidate and LRU scans. No new index proportional to object length in the reader. Lab hash metadata on the meter is fixture-only.

## Decision and cost

AVPlayer reads a small header and skips ahead. Larger opening reads sometimes improved the first frame while starving subsequent frames. Keep a two-block opening for playback and leave the sparse workload on the general reader. On the first continuation at the edge of the opening, give the demand its own transfer and permit two neighboring pairs. Limit coalescing to adjacent misses. Never wait for a possible future neighbor or join across a gap. Retain verified nearby completions across short backward probes. A seek can still use the last slot. Compare frame samples and gaps alongside latency, particularly when a slow link reduces the amount consumed.

Hash verification and splitting take O(returned bytes). A group spans at most two 512 KiB blocks, so the reader can reserve at most 3 MiB in pending logical ranges in addition to 20 MiB of completed payload. Separate allocations include network and checksum buffers, transient copies, callers' outputs and waiters. The verification manifest used by the private lab meter scales with the number of fixture blocks. It is never loaded into the extension. See [reader checks](../../../evals/fskit/Ranges/scenario.md) and [research](../../../evals/fskit/literature.md).

## Playback consistency

- MOTION-01. Preserve the six logical block bound, seek reservation, demand priority, 20 MiB cache and general sparse policy. Overlap a handoff at the first request beyond the movie header with the opening transfer only after evidence that the requested data is progressing. Use a bounded estimate of consumption during sustained playback and measured response delay to maintain a lead through short backward probes. Reset at real seeks. Test synthetic time, slow and fast paths, and verify the fixed trace byte ceilings.
- MOTION-02. A paired GET may deliver its first logical block early only with independent length, range, pinned ETag and SHA evidence from the local fixture oracle. A malformed digest, wrong version or corrupt block never qualifies. The full digest remains mandatory for the rest. Disable early delivery without independent evidence. Reject failures of the remaining transfer while keeping an individually verified prefix. Key callbacks to the current transfer. No second delivery after cancellation or retries. Test held and corrupt tails, stale identity, retry and repeat. The original whole-response contract remains for responses without independent evidence.
- MOTION-03. Keep each new window bounded and overlap only eligible work. Use feedback on transfer latency and elapsed consumption. Never replace a missing frame. No unbounded speculative queue or file-sized local cache. Verify all output against synthetic controls. Test existing budgets without changing the fixed workload.
- MOTION-04. Run just eval fskit before and after. Compare native APFS with paired fresh read-only FSKit mounts on one Floci version. Alternate which build goes first. Count missed frame slots by presentation timestamp, longest missing run, gaps, stalls and player-reported drops when available alongside startup, seek, total requests, egress, RSS and disk allocation. Retain slow runs. Report network variability, decoder limits and any regression.
- Cost remains linear in bytes verified plus bounded dispatch scans. A verified prefix may add one digest over a single block per pair. The fixed number of logical flights bounds transfer state. Incomplete pairs must keep the same slot reservation until the flight drains.

## Design and evidence

The old meter buffered an entire response. Forward bounded chunks immediately with a separate first-block digest derived from the immutable fixture. A smaller GET would incur an extra request and lose coalescing. Waiting for the full pair delays unrelated header reads. The early block can release a reader needing only those bytes. A read crossing into the tail waits for both blocks so that a corrupt tail always fails it. A regression reproduced a scheduling-dependent retry before that rule was added.

The existing read predictor used single read intervals, including bursts of cache hits. Aggregate movie progress over at least 100 ms. Cover the mean completion time plus twice the smoothed absolute deviation and one additional pair. Cap lead at eighteen logical blocks and maintain the independent limit of six logical reservations, with at most five used for speculation. A real seek resets progress. The multiplier is an experimental heuristic and carries no percentile guarantee. Check adaptive behavior with movieTiming, overlap with overlapWhileOpening, availability under pressure with heldPrefixEviction, and the failure path with streamingCrossingFailure.

## Playback under jitter

The [playback scenarios](../../../evals/fskit/jitter-plan.md) cover warm throughput, a stalled response, seeks and failure. The [scheduler specifications](../../../evals/fskit/Ranges/seek.md) cover timing, cancellation, suppression of failed speculation, fairness and the last close. Run `just eval fskit reads` for the actor and `just eval fskit jitter` for virtual time. Report media timestamps, freezes, first-frame latency, uninterrupted playback, seek recovery, service receipts, peak resident memory and storage separately on a live mount. Include interrupted and unsuccessful attempts in the accounting.

The byte predictor cannot establish smooth displayed frames. The live comparison needs fresh reader processes and the same pinned movie, with a local native control and alternating trial order. Track upstream payload separately from any link encoding. Keep private fixtures, sessions, signing data and raw logs out of this repository. This change does not alter the writable volume, persistence contract or production state machines.

## Regional reads and video proxies

- REG-01. A mount exposes the [selected movie](../../../evals/fskit/Ranges/representation.md) for its lifetime. Pin its SHA, identity and size. Reject ambiguous selections and mismatched parents with `representationSelection`.
- REG-02. Bound low-rate proxy speculation independently of requested bytes. Preserve unhinted behavior, verification and the existing cache ceiling. Exercise `proxySpeculationPolicy` and `proxySpeculationEgress` through `just eval fskit reads`.
- REG-03. Validate the regional authority and exact object, upload checksum and conditional partial response. Reject ambiguous, stale and retry-ineligible responses and unclosed request counts in `just eval fskit regional`. No live traffic is permitted in this check.

A fixed byte target overfetches low-bitrate files. Three seconds of average encoded data rounded to transfer pairs gives a bounded alternative for eligible proxies. Changing the file under an open handle would break offsets and identity. Keep quality selection explicit at mount or editor relink. Selection takes O(catalog items) time, lead computation takes O(1) work, and hash verification takes O(bytes returned).

## Ingestion and indexed seeks

- SEEK-01. Publish only one complete [generation](../../../evals/fskit/ingest.md) after validating every track named by the selected profile. The preview profile requires the original and 360p proxy. The explicit comparison profile adds 540p. Required scenarios include malformed extents, missing proxy, stale parent, a failed replace and a failed directory sync after replace. Run `just eval fskit ingest`.
- SEEK-02. An optional index can influence speculation only for its own movie. Check invalid hints, cache hits, aligned probes, bounded forward progress, reversal, speculative failure and supersession with [the indexed mock scenarios](../../../evals/fskit/Ranges/keyframes.md) in `just eval fskit reads`.
- SEEK-03. Compare the same fixed [paused seek workloads](../../../evals/fskit/seek-plan.md) on native APFS and fresh S3 mounts with and without the hint. Record matching presentation timestamps and missed scrub deadlines separately from any reported dropped frames.

The first absolute two-block cap saved bytes but serialized the remainder of a long decode. A moving cap within that group lets advanced demand overlap the following pair. The reader keeps O(K) offsets, uses O(log K) seek lookup and reuses its cache limit. Keep live trial receipts out of source control.

- SEEK-04. After two consistent jumps on an indexed proxy, [limit directional speculation](../../../evals/fskit/policies.md#bounding-directional-prefetch) to one adjacent block within two strides of demand. Cover the exact boundary in both directions, cold and cached reads, speed changes and withdrawn hints with `indexedProxyScrubBoundary`, `indexedProxyMotion`, `indexedProxyCacheAndDemand` and `indexedProxyAbandonment` in `just eval fskit reads`.
