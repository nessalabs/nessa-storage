# Lazy traversal and sparse recovery

## Intent

Open an immutable paged project and list or edit a small part without constructing the whole tree. Preserve historical reads, conflict behavior, grouped local durability and the remote file fsync boundary. Use no new dependencies.

## Requirements

- **LAZY-001**: Paged revisions can replace affected pages and retain disjoint descriptors from the pinned root with checked root totals.
  Required scenarios: splice, split, bounds, deletion
- **LAZY-002**: The S3 adapter reads only needed index ranges and conditionally publishes changed pages, rejecting mismatched origins and incomplete responses on fetched leaves.
  Required scenarios: cold, damaged, reuse, occupied
- **LAZY-003**: The pinned view merges a bounded ordered scan with sparse changes without skipping visible entries or returning tombstones.
  Required scenarios: window, overlay, failure
- **LAZY-004**: The workspace durably records only affected paths and necessary ancestry for paged bases, preserving unrelated remote entries across retries and concurrent saves.
  Required scenarios: sparse, collision, overlap, restart, wrong-base
- **LAZY-005**: Sparse journal records identify the exact base and survive interrupted writes without being misread as a full tree.
  Required scenarios: checkpoint, interrupted, legacy
- **LAZY-006**: Mounted directory streams are pinned, incremental and resumable with stable offsets and bounded retained state.
  Required scenarios: cursor, mutation, error
- **LAZY-007**: Project history and export route through root metadata and single-path lookup.
  Required scenarios: log, cat
- **LAZY-008**: A reopened workspace over S3 recovers and durably publishes a sparse edit while preserving untouched and historical paged data.
  Required scenarios: recovery

## Plan

Treat a checked root as a snapshot, with immutable ordered leaves. A binary search selects the first candidate descriptor. Check a leaf against its pinned origin, digest, bounds and path ordering on demand. Keep the current payload cache separate. Read ranges in limited batches, bound returned entries and sequential read-ahead separately, and return errors for failed reads. Use pinned directory handles and resume a listing after the last returned name. Do not allocate every child inode or copy every name on open. Resolve a point through an immutable view overlaid with local replacements and tombstones. Missing parents, duplicate keys and changed validators must fail closed.

On paged bases stage only changed paths, their old values and required ancestors. Project an immutable base through that working set for domain validation and conflict resolution. Reserve unobserved conflict names only after consulting the full view. Include descendants in structural changes or refuse oversized atomic operations before modifying anything. Retain the exact base revision and root fingerprint in the checksummed journal with any unresolved attempt. Checkpoint, append, sync, clear and retry keep the existing ordering. A full legacy pending tree must never be interpreted as a patch or vice versa. Keep support for older small projects. Publication copies affected leaves and writes one new root by conditional creation, with direct references to untouched pages. Preserve aggregate and per-operation safety limits independently. Older readers may reject large revisions. Keep one implementation for each decision and dependency injection at the store, clock and journal boundaries.

With P descriptors, W changed paths including necessary context, L entries per leaf and F output entries, allow O(P) resident root metadata and O(log P + L) point lookup after loading the necessary source roots, plus path component checks. First contact with each historical source may require a full root read and membership checks for all active descriptors from that source. With bounded source count, allow O(P log P) work to validate memberships and O(P) descriptors retained in all proofs combined, in addition to a transient source root. Cursor memory must be bounded by a window, cache and pinned view, independent of F. Scanning F entries may require O(F) visits plus page seeks and skipped subtrees. Limit outstanding requests and cached bytes. Stage and journal in terms of W, outside reads needed for missing context. Publication may traverse the root and reload affected pages or relocate an old source to maintain bounded history. Avoid increasing flat decode and journal allocation limits with remote cardinality. Measure the remaining root cost at a million paths. This step still has a finite root budget.

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Mounted | Query one name | Fetch only related pages | LAZY-002 cold |
| Listing | Peer or local change | Continue pinned listing at cursor | LAZY-006 mutation |
| Reading | Page unavailable | Report error, preserve position | LAZY-006 error |
| Editing | Local group accepted | Durably save the sparse projection | LAZY-004 sparse |
| Pending | Base identity mismatch | Refuse recovery and leave evidence | LAZY-004 wrong-base |
| Saving | Interrupted append | Preserve complete synced prefix | LAZY-005 interrupted |
| Publishing | Concurrent edits | Hold later edits until their own sync | LAZY-004 overlap |
| Publishing | Conditional PUT lost | Preserve unrelated changes, retry with conflict checks | LAZY-004 collision |
| Published | New mount | Load the new root and verify affected bytes | LAZY-008 recovery |

## Adversarial review and measurements

Check first and last pages, inserted keys in gaps, nested descendants, deleted paths, limits and malformed ranges. Check interrupted recovery and uncertain publication without bypassing local sync. Exercise Linux kernel mounts with loopback Floci, an actual private source checkout and a synthetic million-file directory. Measure open, listing, hot reads, locally durable close, file fsync, recovery bytes and resident memory. Verify returned data independently. Keep private paths, queries, logs and user data off the public repository.

### Review decisions

Keep separate budgets for the paged root, flat decode and pending changes. Test lexical neighbors that sort between a directory and its slash prefix. A cursor advances past shadowed rows and retries from the last offset actually delivered to the kernel. A failed directory response must not commit a position. Resolve conflicts against occupied names across all sides. Reject unsafe directory removal if another writer added a child. Match a recovered attempt against the complete intended revision, including unaffected references. Preserve later reversals and deletions during publication. Bind sparse evidence to the immutable base revision and verified root fingerprint, with an explicit representation tag that older readers reject. Test live S3 behavior separately from offline evidence.

A scan may prefetch consecutive leaves after observing sequential progress. If a speculative batch fails, retry the requested window alone once. A lone point lookup needs only its target leaf and ancestor checks after opening each source. Writable handles retain verified path metadata on the same root through close. Check eviction followed by local write and close while the store is unavailable. An unrelated blocked lookup must leave the mount available for cached work. Report the cost of head consolidation separately when repeated small edits span many historical sources. Test the aggregate entry ceiling independently of the pending projection limit.
