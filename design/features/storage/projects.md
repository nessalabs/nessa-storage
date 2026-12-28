# Concurrent project mounts

## User intent

Two independent machines mount the same project, edit ordinary files, observe each other’s saves quickly and recover older versions. If both edit from the same base, both sets of bytes must survive. A local save should avoid waiting on the network. Explicit fsync provides a remote durability boundary.

## Requirements

- **PROJECT-001**: Validate safe relative paths, well-formed directories and bounded file content before using an untrusted snapshot.
  Required scenarios: invalid-path, invalid-tree, bounds
- **PROJECT-002**: Rebase disjoint edits, converge identical operations and preserve both sides of a divergent file edit under distinct discoverable names.
  Required scenarios: disjoint, same-file, edit-delete, collision, structural
- **PROJECT-003**: Publish immutable revisions conditionally, retry collisions, reconcile ambiguous writes and retain ongoing local edits.
  Required scenarios: competing-writers, lost-reply, overlapping-save, failed-publish
- **PROJECT-004**: Store changed bytes once per revision and keep older file references readable.
  Required scenarios: round-trip, malformed-record, unchanged-file
- **PROJECT-005**: An open writer remains tied to its starting version when a peer publishes a change.
  Required scenarios: stale-handle, atomic-replace, nested-files
- **PROJECT-006**: A local recovery record survives a failed sync and cannot be applied to another project.
  Required scenarios: restart, wrong-project

## Plan

Add a writable FUSE project command alongside the immutable object reader. The domain owns paths, entries and three-way reconciliation. A shared application workspace owns the local tree, durable pending edits, peer polling and conditional publish. Each file handle keeps its starting entry. Mount nodes translate filesystem requests into use cases. Keep S3 and local storage implementations behind ports. The CLI composes the adapters and offers history and historical reads.

Use one numbered immutable object per save batch. Conditional creation of the next number is the publication point. The object packs changed file bytes and a complete directory index. Unchanged files still refer to earlier byte ranges. An empty prefix starts at revision zero. The newest object is discoverable by lexicographically ordered listing. Poll the next number without relisting on every read. Verify returned range and object bounds. Coalesce rapid saves and cache recent payloads under a memory budget. Bound the project size and reject unrepresentable operations explicitly.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Clean | Local update | Persist the local overlay before acknowledging a flush | PROJECT-006 restart |
| Dirty | Save again | Keep the latest bytes and the common base | PROJECT-003 overlapping-save |
| Publishing | Another device owns that revision | Load the winner and merge from the shared base before retrying | PROJECT-003 competing-writers |
| Publishing | Remote success followed by a lost response | Check the immutable revision identity before a retry | PROJECT-003 lost-reply |
| Publishing | Transport failure | Keep pending changes available, report sync failure | PROJECT-003 failed-publish |
| Open writer | Peer edit | Preserve the writer’s starting entry and detect conflict at flush | PROJECT-005 stale-handle |
| Diverged | Both changed a file | Preserve winner at original name and allocate a non-overwriting sibling for the competing bytes | PROJECT-002 same-file |
| Diverged | Directory shape incompatible | Fail closed with pending work recoverable | PROJECT-002 structural |

Use ordered paths for deterministic comparison. For n entries, b changed bytes and p path length, indexed lookup costs O(p log n), a full merge costs O(n log n + b) for bounded paths, and a new revision uses O(n + b) space. Cache budgets exclude active handle buffers. Do not hold the local filesystem lock across object-store calls.

## Verification

Run offline scenarios, an isolated Floci kernel test, and two independent live mounts sharing a single bucket. Check both writers, directory and replacement operations, history, deterministic conflicting saves from a common base, remount, and data equality. Time hot reads, batched writes and write-to-peer visibility separately. Initial targets for the test environment are under 5 ms p95 for a warm 4 KiB operation and under 1 s p95 from close to peer-visible bytes.

## Adversarial review

Challenge duplicate publication, stale observations, conflicts with pre-existing sibling names, parent deletion, power loss and false claims of durability. Retain the single-object reader’s independent behavior.

### Outcomes

- Keep the common base on a writable handle through truncation. A peer that commits first keeps the original filename. When a parent disappears, a single-file save can move to a root conflict file if it fits. Multi-path structural changes can still block publication. They remain in the journal after an accepted flush.
- Resolve a lost reply against the attempted revision, even if newer revisions exist. After four consecutive collisions a sync returns a contention error with pending edits retained. A later call can retry. Final unmount joins the worker and attempts to publish the remaining journal.
- A failed close may leave an unstageable draft only in the process. A journal replacement followed by uncertain local durability requires reopening the journal. Test both failure paths. A failed mount must leave recovered pending work unpublished.
- A rename replaces the destination visible at rename time. The application cannot infer a target revision from an unrelated temporary file. Revisions group local updates and may contain intermediate namespace operations.
- A clean mount checks one key for an isolated peer publication. Two consecutive successful probes allow a jump to the head. For sequential scans, a 256 KiB window amortizes small range requests. Cache hits must retain their original revision and byte identity. Test the request count and corrupt adjacent bytes.
- Reserve a new open file in memory. Flush, release, another durable edit or publication capture must make it recoverable, including a zero-byte close. Verify a single journal save for create plus content and recovery of prior acknowledged state if the new handle never closes.
