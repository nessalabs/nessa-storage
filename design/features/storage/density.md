# Metadata validation and search costs

## Intent

Keep a live mount correct across a paused reader and a conflicting write. Reduce avoidable kernel and object requests. Spend less CPU and disk space building disposable search evidence while preserving exact matches.

## Requirements

- **KERNEL-001**: A live Linux attachment avoids redundant traversal checks while retaining owner isolation, live execute checks, and zero validity for mutable facts.
  Required scenarios: owner, execute, fenced, metadata
- **DENTRY-001**: Only confirmed absent names in an immutable revision may be negatively cached by the kernel.
  Required scenarios: missing, errors, revision
- **ADAPT-001**: Optional indexing work depends on observed reuse or useful coverage, with full verification whenever evidence is insufficient.
  Required scenarios: cold, reuse, fallback, cancellation
- **PACKED-001**: A compact persisted summary never excludes content that could match and cannot turn incomplete or foreign evidence into a decision.
  Required scenarios: bounds, restore, malformed, collision
- **MERGE-001**: A bounded search read may trade a small same-revision gap for a saved GET only when the saving meets the transfer budget.
  Required scenarios: nearby, distant, isolation, invalid, order

## Decisions

[Linux FUSE](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dir.c) starts entry timeouts when processing the reply. A paused process can install an old name after recall. A best-effort invalidation cannot protect disconnected mounts. Limit persistent kernel caching to pinned metadata, including confirmed negative entries with no inode reference. A different revision uses a different mount. Preserve zero validity for mutable names and attributes. Keep the Linux mount restricted to its owner and rely on the kernel's invariant inode type and mount ownership for routine traversal. Handle explicit access and chdir using validated current owner mode, including execution, existence and disconnected cases. Cache only a resolved absence in a pinned directory. A missing parent or storage error gives no proof. Preserve writable open, setattr, no-suid, no-dev and macOS behavior. Reject any change that weakens checks. O(1) additional state per call.

[Database cracking](https://www.cidrdb.org/cidr2007/papers/cidr07p07.pdf) motivates paying optional construction cost incrementally. A primary summary and exact decision already serve repeats. Limit speculative secondary work on first reads or saturated evidence. A whole-tree cold scan defers trigram rows. Keep chunk filters on the first pass because missing one may force an entire large file to be fetched again. A single-file scope or up to eight named files can train immediately. A later required full read can build trigram rows after an inconclusive retained summary, including after restart. Remember up to 256 saturated identities to avoid repeating unproductive work. Forgetting one only permits retraining. Maintain existing per-coordinator budgets. O(bytes + chunks) time, bounded state and no I/O for training.

[Compressed Bloom filters](https://doi.org/10.1145/383962.384004) trade size for verification cost. On the real tree 60.25 MB of batches became 51.04 MB with fast deflate and 49.55 MB with fast Zstandard. Fold pairs of adjacent long-gram words by bitwise union only for files up to one 64 KiB chunk. In a simulation on 36 literals, larger files accounted for over 90% of extra candidate bytes when folding all sizes. Keep their full precision. Expand pairs back to the original width including an unpaired tail before probing, keep bigrams and exact byte sets, and always verify possible matches. Prefer the usual hot in-memory representation. Bound decoding by the original sizes, checksums, frame limits and total cache budget. No file changes or durability decisions depend on the optional index. Old or incompatible evidence must cause a safe miss. O(words) time and bounded batch space.

[Object requests](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) have both fixed and transfer costs. Use one storage-owned rule to merge nearby demands when saved requests justify the extra bytes. The scheduler considers at most three exact candidates at once. Leave adaptive sequential windows alone. The S3 adapter accepts 2 to 128 spans with at least two distinct intervals. Cap each gap at 4 KiB, the sum of gaps at a quarter of unique demanded bytes and the enclosing range at 1 MiB. Recompute after cache hits and after acquiring a permit. Discard gaps. These conservative limits bound waste independently of a provider’s pricing. Keep existing exact and ordinary reads unchanged. For selected neighboring search demands allow only a bounded interior gap. Never speculate beyond the outermost demand in this mode. Never span revisions, projects or metadata. Validate each demanded span and restore original output order. A denied opportunity falls back to normal scheduling. O(D log D + fetched bytes) per bounded batch of D demands. Retain existing permit limits and avoid locks across I/O.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Live traversal | Mode change, pause, recall or fencing | Revalidate current facts or fail | KERNEL-001 |
| Snapshot miss | Repeated lookup or different revision | Cache only absence proven in that pinned view | DENTRY-001 |
| Incomplete scan | Cancellation or unsupported evidence | Verify remaining work on next request | ADAPT-001 |
| Compact index | Collision, short data or restart | Verify possible matches or discard cache | PACKED-001 |
| Adjacent candidates | Gap, validator failure or reordered reads | Enforce budgets and ordered verified results | MERGE-001 |

## Adversarial review

Compare identical path sets with native files, first and repeated Git and literal queries, GET bodies and counts, memory and persisted bytes. Test conflicting edits, metadata, tenant separation and recovery after acknowledged edits before publication on two hosts. Include large binary and short-query cases. Distinguish OS, process and object-store caches.
