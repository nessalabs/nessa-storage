# Direct project mount read cache budget

## Intent

Allow a writable S3 project mount to trade retained read data for repeat S3 reads. The setting applies to the mounted main project or fork.

## Requirements

- **BUDGET-001**: The direct mount accepts a cache budget from 0 through 1024 MiB and uses 48 MiB when omitted.
  Required scenarios: default, boundaries, refusal
- **BUDGET-002**: The direct mount forwards the selected budget to the S3 store for either project namespace.
  Required scenarios: main, fork
- **BUDGET-003** [property]: The S3 store allots one third of the configured bytes, rounded down, to retained index pages and the remaining bytes to retained payload.
- **BUDGET-004**: Retained pages and combined verified spans, small-file windows and the chunk batch stay within their assigned byte budgets.
  Required scenarios: pages, payload, oversized
- **BUDGET-005**: Reads with retention disabled still return verified bytes or the existing typed failure.
  Required scenarios: disabled, inherited, retry
- **BUDGET-006**: Cache pressure never shortens an adaptive read below the demanded span.
  Required scenarios: mixed-reads
- **BUDGET-007**: An adaptive small-file read fetches the demand alone if its planned window cannot fit alongside the resident chunk batch.
  Required scenarios: unadmittable-window

## Plan

Parse the option into a validated budget value owned by the S3 project store. Use the same default constructor value in the CLI and existing S3 project constructors. Supply the value when opening the store, before a fork opens its base revision. Keep the store's existing independent page and payload accounting, replacement order, and entry limits. Charge the existing decoded page estimate. Charge verified span copies, retained read-ahead buffers and each small-file window by byte length, even when two entries share an allocation. Check admission before replacing an existing batch or window. Plan small-file windows only if they fit alongside the current chunk batch. Evict least-recently-used windows during admission to let the working set turn over under pressure. Fetch the exact demand when the chunk read-ahead tier cannot fit alongside the retained windows. A chunk batch or span that cannot fit alongside the remaining buffers bypasses retention. Otherwise evict old verified spans to make room. An oversized page or span still serves its active read. At zero, skip optional payload read-ahead.

The budgets cover retained read data in the S3 project store. Accepted root and origin descriptors and pinned index state, including the source suffix used for origin validation and index access, serve navigation, validation and publishing for their existing lifetimes. Active read and response buffers live with each operation. The FUSE kernel owns its own cache, and the journal and pending writes own recovery state. If a published write warms the span cache, that retained copy counts against the payload budget.

Budget calculation and admission without eviction use O(1) time and working space. Admitting an entry can evict K existing entries in O(K) time using the existing LRU. Buffered range lookup keeps the existing fixed bounds. Retained data stays within the two limits by their existing measures, and the existing entry limits also bound retained cache bookkeeping. Enumerate every supported MiB value to verify the split.

## Ordering and adverse cases

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| CLI parsing | Budget omitted, at a boundary or invalid | Use the default, accept the boundary or refuse before opening the store | BUDGET-001 default, boundaries, refusal |
| Direct mount | Open main or fork | Use the selected budget at store construction | BUDGET-002 main, fork |
| Store reading | Page or any payload would exceed the available space | Evict eligible entries or skip retention while returning the verified result | BUDGET-004 pages, payload, oversized |
| Retention disabled | Same page or span requested again | Read from its immutable origin again, with the existing validation | BUDGET-005 disabled |
| Fork with retention disabled | Read part of an inherited file twice | Resolve both reads against the pinned parent revision | BUDGET-005 inherited |
| Retention disabled | Body validation fails and a later request retries | Return the failure, release the request and validate the next response | BUDGET-005 retry |
| Payload partition nearly full of small-file windows | Read adjacent chunks of a different revision | Fetch each required chunk in full | BUDGET-006 mixed-reads |
| Chunk batch occupies most of the payload partition | Read a small file whose window would not fit | Fetch and verify the demanded span | BUDGET-007 unadmittable-window |

## Adversarial review

Challenge the budget against independent window and span insertions, replacements at capacity, an entry larger than its entire partition, a budget of zero, and a fork opening its base revision. Check that bypassing retention never bypasses the existing origin checks and that a failed request can retry. Compare configured and default construction to check that unrelated project callers keep their current limits.
