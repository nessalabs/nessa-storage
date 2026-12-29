# Direct file commands, writable forks and validated page caching

## Intent

An agent can search and edit a shared project without a mount. A build can use a writable copy without downloading the base. Readers must see completed peer writes. Keep private socket access, verified reads, journal persistence and publication barriers.

## Requirements

- **DIRECT-001**: A literal search returns matching file paths from a single selected view, including pending changes, and propagates incomplete reads.
  Required scenarios: binary, boundary, scope, failure, mutation
- **DIRECT-002**: Reuse a verified search decision only for identical content and query semantics within that authority.
  Required scenarios: reuse, change, eviction
- **DIRECT-003**: Direct listings and byte reads reflect the admitted view and fail on invalid requests.
  Required scenarios: list, range, refusal
- **DIRECT-004**: A direct whole-file put participates in live writer ordering, preserves executable status, and succeeds only after publication.
  Required scenarios: create, overwrite, barrier, refusal, uncertain
- **DIRECT-005**: A one-shot direct connection serves one bounded request with a definite terminal status or fails.
  Required scenarios: roundtrip, invalid, interrupted
- **DIRECT-006**: Agent commands separate result data from errors and take their input through replaceable ports.
  Required scenarios: help, output, input, errors
- **FORK-001**: A fork inherits only the specified immutable history and writes strictly above its base into a separate namespace.
  Required scenarios: parent, sibling, boundary, missing, invalid
- **FORK-002**: A writable fork validates its base and binds the journal and claim to the fork before serving.
  Required scenarios: mount, identity, refusal
- **PAGES-001**: Cached live bytes from an earlier handle require coordinator validation for the current handle and range before reuse.
  Required scenarios: reopen, mutation, disconnected, isolation
- **PAGES-002**: The Linux page backing has a finite budget and a failed read or insertion cannot expose uninitialized or evicted bytes.
  Required scenarios: bounds, failure, replacement

## Plan

Expose short top-level commands on a private coordinator socket, with an optional environment default. Use one framed stream per one-shot command with explicit completion, strict decoding and limited frame sizes. The [session plan](indexed.md) covers connections carrying a sequence of commands. Listing and search support machine output, cat streams bytes, put consumes a bounded stdin before mutation. Report incomplete streams as errors. Keep process, socket, file and clock access in adapters.

Select a coordinator view under admission, scan ordered pages and read checked ranges outside admission. A concurrent write may finish during a query but cannot mix views. Validate session health at completion. Search fixed nonempty bytes across chunk boundaries using a linear matcher. Avoid path invalidation by keeping bounded content decisions per coordinator, keyed by exact query and validated layout digest, size and kind. Read current names on every invocation. Cache only verified decisions. Cold cost is O(paths + bytes examined + query length) plus index access and output. Per operation keep a directory window, bounded byte buffer and matcher state. A put validates the parent, follows normal path mutation and generation rules, recalls conflicting grants, journals atomically and waits for publication. Never retry an ambiguous write automatically.

Use a fork-specific S3 adapter for the reserved namespace under the parent. Identify a fork by project, positive base revision and validated name. Use that identity for its journal and claim. Requests at or below the base use immutable parent objects. Newer requests, listings and writes use the fork namespace. An empty fork head means exactly the selected base. Validate the base even on recovery. Reuse existing paged publishing, digests, claims and journals. Changed bytes and rewritten pages have existing sparse publication costs. Routing overhead is O(key length) with constant additional state per project. A fork does not follow or merge later parent changes.

For live Linux mounts, [FUSE timeouts](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dir.c#L281-L302) start when replies are processed. A paused reader can install a positive timeout after the coordinator lets a writer proceed. [Directory caching](https://github.com/torvalds/linux/blob/master/fs/fuse/readdir.c) shares inode state between distinct open cursors. Keep zero live TTLs and direct I/O. For coordinated Linux mounts use the [owner and access checks](density.md) in KERNEL-001. Instead provide optional private anonymous [kernel-backed pages](https://man7.org/linux/man-pages/man2/memfd_create.2.html) scoped to one connection, indexed by non-recycled inode and byte range. Require a current generation on every secondary hit, including reopen. [SWEEP-001](sweep.md) allows a validated open under an active directory grant to confirm matching ranges locally. No persistent download directory. Bound metadata and bytes, avoid unsafe mappings, treat failed cache reads as misses and discard failed insertions. Require O(requested bytes) copying and bounded lookup, with retained pages capped by the configured budget. Other systems retain the normal validating path.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Scan running | Rename or overwrite | Finish the selected view, inspect current names on a new call | DIRECT-001, DIRECT-002 |
| Query pending | Disconnect or storage error | Stop on observed failure and fail incomplete results | DIRECT-001, DIRECT-005 |
| File delegated | Direct edit | Wait for return or expiry before changing the file | DIRECT-004 |
| Upload uncertain | Failure or lost reply | Preserve recovery state and report failure without replay | DIRECT-004, DIRECT-005 |
| Fork begins | Parent advances or sibling publishes | Preserve base history and isolate writes and journal | FORK-001, FORK-002 |
| Old bytes resident | Peer edits, disconnect or cache fault | Validate or fail, never use unconfirmed bytes | PAGES-001, PAGES-002 |

## Adversarial review

Exercise identical sizes with changed bytes, deletion and path reuse, binary matches spanning chunks, repeated searches and eviction. Check fork and parent publication at identical revision numbers. Compare full results with native tools on a real checkout and count object GET bodies separately. Suspend a reader and block storage during a journaled write on two hosts. Kill the coordinator and verify recovery. Keep private data and endpoints outside this repository.

Before admission, validate the immutable base. Block parent PUTs at the shared record writer and reject fork listings at or below the base. On a direct put, check the current target again after every wait, including orphan grants and older attempts. Update the parent and bound inode generations. A secondary page hit cannot inherit the single primary grant, even for the same inode. Validate the saved generation on the wire before reusing the bytes. Drop all entries on disconnect.

### Implementation decisions

The direct stream carries progress during long scans, including scans with no matches. Stop when the caller disconnects or a storage read fails. Check scope, ordering, metadata and file lengths at the receiving boundary. A single stalled operation can still exceed the idle timeout. A literal search validates the entire file on a miss, even if the first piece matches. It matches bytes with Knuth–Morris–Pratt across verified batches. Legacy whole leaves can require one full leaf in memory. A digest decision key separates whole files and chunked layouts. Recompute the chunk root and recheck pending local bytes. Use two recent exact query slots, each keeping up to 16,384 decisions. Reserve the last 256 for recent answers. A pure FIFO would evict every result during the next traversal of a slightly larger tree. Eviction increases reads and never limits result count.

A Linux client opts in with a MiB budget. A private file descriptor holds kernel pages. Read and write at explicit offsets, invalidating overlapping allocations before reuse. A fixed index of at most 65,536 ranges checks the exact key then [bounded covering and adjacent ranges](resident.md). Never combine results from different generations. Reuse requires a valid current handle and matching generation and length. Allocation or I/O failure loses a cache opportunity. Check the process file-size limit before growth and writes. A lookup or amortized insertion costs O(log E + L) for E entries and L bytes. One insertion can evict O(E) small entries at O(E log E) cost. Kernel memory may be swapped. The mount still makes FUSE calls. This design preserves the live close error path and existing open-handle semantics.
