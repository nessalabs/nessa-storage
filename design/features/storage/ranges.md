# Reuse intersecting payload ranges and grow read-ahead with demand

## Intent

Read a pinned project's files during a repository scan or a large sequential read with fewer repeat S3 GET bodies. Keep the existing immutable-origin checks, per-project cache and request limits, complete span verification, and publication behavior.

## Requirements

- **RANGE-001**: A demand covered by resident payload ranges and at most one contiguous missing interval reads only that interval. If reuse would split a GET, the adapter keeps a single range request.
  Required scenarios: edges, crossing, split
- **RANGE-002**: Newly assembled bytes enter the span cache only after the existing immutable-origin and complete span checks succeed.
  Required scenarios: changed, corrupt, isolation
- **RANGE-003**: Short runs and seeks do less speculative work than an established full-chunk scan. An established scan can reach the 1 MiB ceiling and retains ordered exact results. A plan stops at the next eligible cached bytes after its demand.
  Required scenarios: growth, seek, covered, preserved, shared

## Plan

Build on the existing eight small-file windows and single chunk read-ahead batch. Bind the chunk batch to its source size, payload boundary and strong ETag as for the small windows. Within one S3 store, intersect candidate buffers from that same origin with a planned range. A resident prefix or suffix shortens an exact GET. Reuse both when they leave a single hole and use one GET for that hole. Use the original one-GET path when the uncovered bytes are split. Verify every complete demand against its own descriptor, including buffers whose speculative bytes have not previously been hashed. A failed digest evicts the resident buffers that supplied the damaged demand so a later call can retry from the object. Use buffer identity when evicting to preserve concurrent replacements. Keep aligned small-file candidates and the existing search cost policy. Reuse that reduces their transfer leaves their admissible coverage unchanged.

Track consecutive adaptive full chunks at adjacent offsets in the same revision and grow the read-ahead horizon from 256 KiB through 512 KiB to 1 MiB. The first pair establishes adjacency. Duplicates do not increase confidence. Gaps, backwards reads and short adaptive chunks break the run. The S3 span API supplies physical offsets without file-end information. Use the validated payload boundary and any same-origin resident coverage beyond the required demand as forward limits. When the only chunk batch imposes the forward limit, fetch just the demand and preserve that batch for later reads. An exact call retains its existing behavior and adds no speculative data. Batched demands retain the current adjacent coalescing and candidate count limit.

Distinguish planned demand coverage from the actual transport interval. Keep the existing per-store permits through body verification and insertion, and recheck cached coverage after waiting. Use the same permit for the same chunk demand even when one reader predicts a longer range. The range cache stays under the existing 32 MiB payload limit, including verified copies. No shared cache, new owner, background work or persistence.

For W resident speculative buffers and N demanded spans, the added planner costs O(W log W) time and O(W) references per GET, with W fixed at nine. Range assembly can copy O(B) bytes for a B-byte planned body. Active bodies remain separate from the retained budget and stay bounded by the existing permit limit and per-request range limits. Existing demand sorting remains O(N log N).

## Ordering and adverse cases

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Partially resident | One interval missing | Fetch the hole and verify the assembled demand | RANGE-001 edges, crossing |
| Partially resident | Two intervals missing | Preserve a single GET | RANGE-001 split |
| Pending | Validator changes, body is corrupt or cached source differs | Reject a changed validator or corrupt digest and never splice across sources | RANGE-002 changed, corrupt, isolation |
| Adaptive run | Demand remains adjacent, seeks or enters resident coverage | Grow up to the ceiling, reset on discontinuity and stop before redundant speculation | RANGE-003 growth, seek, covered |

Exercise exact byte intervals with fake HTTP responses, including revision identity, validator mismatch, digest mismatch and retry. Compare request counts and body bytes with the prior policy on the same real repository scan, and compare request counts on a continuous read exceeding the cache. Include short files neighboring chunked data and seek-heavy demand. Keep storage and kernel measurements separate from fake HTTP evidence.
