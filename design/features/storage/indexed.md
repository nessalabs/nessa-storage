# Indexed searches, page admission, agent sessions and storage checks

## Intent

An agent running successive commands should avoid repeat setup and unnecessary downloads on a changing project. Keep file search exact across arbitrary bytes and paths. Measure the cost of the first read, later queries and small caches separately. Establish which object stores meet publication requirements before trusting a provider.

## Requirements

- **INDEX-001**: A content summary may exclude only files proven unable to match a literal.
  Required scenarios: binary, boundary, short, candidate
- **INDEX-002**: Only complete verified contents in the same authority can supply reusable summaries within bounded space.
  Required scenarios: novel, failed, changed, eviction
- **ADMIT-001**: A bounded Linux page cache retains reusable pages under sustained scan pressure in the tested range while preserving validation.
  Required scenarios: scan, turnover, bounds, replacement
- **AGENT-001**: A persistent direct connection processes sequential commands with independent admission and explicit completion.
  Required scenarios: reuse, changed, malformed, interrupted, idle
- **AGENT-002**: The agent CLI accepts bounded lines and streams machine-readable results with one terminal outcome for each completed command.
  Required scenarios: help, roundtrip, invalid, failure
- **STORE-001**: A provider passes only when a contested create has one winner and its immutable bytes, validator, listing and ranges agree through retry.
  Required scenarios: winner, collision, retry, mismatch
- **STORE-002**: Provider checks use isolated synthetic objects, explicit destinations and fail closed on incomplete evidence.
  Required scenarios: scope, refusal, failure

## Plan

Follow [indexed search](https://swtch.com/~rsc/regexp/regexp4.html) and [Bloom filters](https://doi.org/10.1145/362686.362692). An answer cache alone must reread the tree for each new needle. Build bounded in-memory per-content summaries of consecutive byte sequences during existing verification. Preserve overlap between blocks. Skip only on a definite negative. Verify all other candidates with the exact matcher, including short queries. Key by existing verified content identity, never by name. Keep checking local bytes. No partial entries on failure. Retain within one coordinator and bound both payload and entry count. Drop on restart. No background reads, durable index or new journal path. O(B) build for B bytes, O(P times bounded probes + candidate bytes + output) for P files apart from existing view access and query preparation. Bound the summary under construction per search.

A FIFO ring can miss every page on repeated sequential sweeps. Explore a scan-resistant bounded admission policy informed by [S3-FIFO](https://doi.org/10.1145/3600006.3613147). Preserve useful pages and allow working sets to change. Keep a single memfd budget and cap metadata independently. Use the existing generation check for every secondary hit. No live kernel TTLs. Aim for O(log E + L) amortized cost for E entries and L bytes copied.

Negotiate one persistent direct stream on the existing private socket. Use the same request types, validation, peer checks, output frames and publication barrier as individual commands. One command at a time. Bound idle workers and partial frames. Each invocation captures a new view. End on framing failure, timeout or loss. Never retry a write. Expose a line-based JSON session over stdin and stdout, flushing completed responses. Limit input before allocation and stream output. O(request + response bytes) transport cost with bounded active buffers independent of command count.

Exercise the [S3 conditional write contract](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) against an explicitly configured existing disposable bucket, with synthetic data under a new unique prefix only. Require a single creator, rejected competing create, recovery after a discarded success response, immediate listing, matching full and partial reads, rejected stale validators and safe cleanup. Keep credentials and object identifiers out of logs. Bound requests and operations. No bucket provisioning. Constant fixture size and bounded calls. Distinguish substitute, emulator and live evidence.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Stream incomplete | Read fails or caller disconnects | No summary from a prefix | INDEX-002 |
| Summary available | Edit, rename or eviction | Use current view and exact identity or verify again | INDEX-001, INDEX-002 |
| Pages resident | Sequential pressure or replacement | Keep limits, validate on use and drop failed writes | ADMIT-001, PAGES-001 |
| Session ready | Another client publishes | Next command sees current view | AGENT-001 |
| Request active | Transport lost or frame invalid | End stream, surface uncertain write and never replay | AGENT-001, AGENT-002 |
| Provider race | Lost response or competing writer | Reconcile against original bytes and refuse divergence | STORE-001 |
| Provider probe | Setup, read or cleanup fails | Fail without broad deletion or credential disclosure | STORE-002 |

## Adversarial review

Compare result sets against independent searches of a real filesystem. Count GET payload separately. Try same-length changes, stale negatives, renames, interrupted sessions, malformed input, oversized content, cancellation, eviction, socket loss, suspended peers and restart with an unpublished durable write. Keep all private workloads outside public checks.

Keep exact decisions ahead of the filter. Prepare a bounded set of probes once and finish summary construction even on an early match. A promotion-only cache can have no second hits at all on a cold cyclic scan. Protect some first touches under pressure, allow turnover and test that pattern. Keep generation checks in the existing project cache.

## Decisions after review

Use a blocked Bloom filter over five-byte windows, with three bit positions in one 64-bit word. Probe up to 16 equally spaced windows. A missing bit proves the literal absent. Short queries have no probes and require an exact answer. Keep one rolling window across read boundaries. Reserve one word per 24 windows rounded up, from eight bytes to 256 KiB per file. Highly varied or oversized files can saturate the filter. Reserve at most 60 MiB for filter payloads and track at most 16,384 summaries, plus the existing exact decisions and map overhead. None of these limits caps file count. If a single filter evicts E entries its insertion takes O(E) expected work, amortized constant per insertion with hashing.

Use a shared admission rule when page or summary byte or entry budgets are under pressure. Take a first miss and charge 63 times its size to its power-of-two size class. Pay that down on skipped misses. A large range cannot prevent small entries from turning over. Skip building a declined summary. At insertion recheck duplicate and capacity constraints, including when concurrent builds finish out of order. Preserve the existing ring and FIFO eviction. A stream many times larger than the cache can still miss every entry. Test cyclic 180 MiB scans at 8 and 32 MiB, a fitting scan and a changing working set. The rule limits churn without maintaining per-key frequency histories. Page insertion can still evict O(E) entries at O(E log E) worst-case cost.

Each one-shot call pays for another connection. Negotiate an agent session separately to keep the same command semantics and avoid another handshake. A stray terminal frame could otherwise complete the next command. Require an increasing acknowledgement number after the entire request and before any result, including on writes. Fail on an unexpected acknowledgement. Close on error, lost reply or 60 seconds of idle time between commands. Ownership of pending edits stays with the coordinator. The JSON Lines client reads one command and writes its result before taking another. No request replay, pipelining or persistent view.

A single PUT cannot establish exclusion. Race distinct payloads at the same key, require a 412 loser, and repeat the winning conditional request as though its response had been lost. Retain evidence for cleanup. Use disposable data, a random prefix and a preflight listing. Check exact content and validators before targeted cleanup. No live checks during ordinary test runs. The emulator and controlled SDK responses cannot certify another service.
