# Concurrent reads, publication and immutable searches

## Intent

Let one application scan ordinary files while another edits a live project. Also let a search or a build choose an immutable published revision explicitly. Keep a live pathname current after a writer returns. Account separately for cloud bytes, kernel requests and elapsed time.

## Requirements

- **PARALLEL-001**: A live read may fetch an immutable selection outside the operation lock without authorizing reuse across a change.
  Required scenarios: overlap, replacement, failure, fence
- **PARALLEL-002**: A background publication releases admission during the remote write while preserving journal acknowledgment and explicit publication barriers.
  Required scenarios: progress, followup, sync, collision, restart
- **LOCALITY-001**: Group changed whole files through one chunk in path order in the revision payload while retaining exact identity, deduplication and historical references.
  Required scenarios: mixed, splice, reuse, invalid
- **PINNED-001**: A separate read-only mount command selects one published root without claiming a project, polling, writable fallback or journal use.
  Required scenarios: revision, missing, refusal
- **PINNED-002**: Only an immutable project mount may retain project data and positive namespace results in the kernel across opens.
  Required scenarios: stable, access, handles, range, directory, errors

- **PARALLEL-008**: On Linux a coordinated attach defaults to one FUSE worker and accepts only explicit counts of one, two or four.
  Required scenarios: default, selected, invalid, configured

## Plan

A kernel trace of an ordinary recursive search shows many more component permission and name checks than payload reads. A live lookup timeout can survive a recall, a stopped client or a writer's rename. Keep zero kernel lifetimes, direct I/O and ordered single-stream validation for live clients. The [coordinated Linux owner checks](density.md) replace default permissions only on that attachment. Measure whether multiple FUSE workers help a serialized connection. Keep writer barriers intact. Use the Linux [FUSE I/O modes](https://docs.kernel.org/filesystems/fuse/fuse-io.html) and [directory delegation semantics](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.9) as guardrails.

Use one Linux FUSE worker by default for a coordinated mount. In the measured search workloads, moving callbacks between workers added time while one ordered connection still serialized requests. Accept `project attach --workers 1|2|4` so concurrent workloads can choose more callback workers. Every worker count uses the same FIFO queue. Only four workers can batch handles because batching needs one active callback and at least two eligible waiters. Only Linux accepts a worker selection. Worker selection adds O(1) setup work and uses W FUSE worker threads and their working buffers for W in {1, 2, 4}.

Add `project snapshot URI MOUNTPOINT --revision N` as an explicit read-only view of a positive published revision. Reuse the project index, view, inode and directory machinery and verified range reader. Bind once before serving. The kernel may cache attributes, positive names, confirmed Linux misses per [DENTRY-001](density.md), pages and directory results for this mount. Never use those flags to speed up a writable mount. Reject writes, truncate and modifications. Default permissions still apply. Use bounded directory windows and batched page reads. Compare cold and repeated searches separately.

For live reads, validate the handle, pin bytes and generation under admission, then fetch outside it. A concurrent edit may finish first. The overlapping read can return the selected bytes but cannot grant permission on that path. A later request validates against the new generation. Keep matched generation checks and grants inside admission. Recheck the fence before returning results. One ordered stream per client preserves recall and credit accounting.

Serialize publication attempts. Capture the durable attempt under admission and release admission through remote publication. Reacquire it to validate and adopt. Do not permit a sync to wait for the publisher while holding the operation lock. Keep intervening edits in the journal and publish them in order. A background tick does bounded work. A file or directory sync or synchronous write must reach its publication barrier before success. A foreign head fences the authority. The existing uncertain-attempt journal owns retry after a lost response or restart.

Path order alone interleaves large payloads with small neighbors. Pack local whole files through one chunk first in path order, then encode the rest normally. Reuse the codec's existing deduplication map. Keep chunk chains together, old offsets immutable and index order unchanged. No padding, new format, second index or file type heuristic. Measure the cost using [S3 byte ranges](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html).

For N changed entries and B changed bytes, a packing pass costs expected O(N + B) time with O(1) extra state beyond the existing payload and offset map. Each in-flight read retains the selected immutable blob plus O(requested bytes + covered chunks) working space and pins the selected backing data until completion. Bound active remote sessions and requests as before. A publisher retains one pending attempt and published view plus later edits, with ordinary projection and page costs. The immutable mount keeps O(live path bytes + handles + active directory windows) user state plus the existing bounded caches and separately reclaimable kernel page cache. Per-component index cost is unchanged.

## Ordering and evidence

| State | Event | Result | Evidence |
| --- | --- | --- | --- |
| Before attach | Linux worker count omitted or set to 1, 2 or 4 | Start the selected FUSE worker count with one ordered connection | PARALLEL-008 |
| Before attach | Worker count is unsupported | Refuse before opening the connection | PARALLEL-008 |
| Read waiting for storage | Another session reads or replaces the file | Other session progresses, original reader retains one immutable result | PARALLEL-001 |
| Read outstanding | Failure or uncertain journal | Propagate failure or fence, no reusable grant | PARALLEL-001 |
| Upload outstanding | Edit, sync or next tick | Journal the edit, serialize publication, confirm through the barrier | PARALLEL-002 |
| Upload uncertain | Collision or restart | Fence on divergence, replay pending work from durable state | PARALLEL-002 |
| Revision encoding | Mixed local and referenced bytes | Preserve digests, offsets and validation | LOCALITY-001 |
| Selecting a root | Missing revision or setup failure | Fail before serving with no write claim | PINNED-001 |
| Mounted revision | A newer revision appears, or a client tries to write | Keep the original view, deny mutation, propagate read failures | PINNED-002 |

## Adversarial review

Test a blocked read and a blocked publication independently. Include later edits to a sparse projection and replacement under a retained descriptor. Compare every file and result set against a native control. Pause the emulator and crash the coordinator after acknowledgment, then inspect the old published revision and recover from the journal. Keep fixtures and measurements containing private names out of this repository.

A request can occupy the sole FUSE worker until its normal reply or deadline. The mount queue and connection already serialize the client operation with several workers. The signal unmount and recall loops have independent threads. On Linux, a contended blocking flock returns an error instead of holding admission until another callback releases the lock. Exercise the one-worker default alongside a four-worker mount in the kernel workflow, including lock and recall scenarios.

### Pre-implementation findings

Resolve a pending old-layout upload by exact reconstructed root identity for both physical orders. Comparing only the files in a sparse projection could accept an unrelated change. Do not reorder journal bytes. Keep the small-file speculation threshold in the range adapter.

Do remote validation of the published projection outside both coordinator and workspace locks. Reconcile against the current durable attempt and current local overlay at adoption, including newly projected paths, reversals and deletions. Coordinated handles use the registry, independent workspace pins retain their own adoption path. Recheck journal health before installing. Separate one periodic attempt from complete shutdown and explicit barriers. Cover a lost response and later edits in recovery.

The original multi-span gate serialized unrelated requests, while cold readers could duplicate the same small window. Bound parallel payload GETs per store, coalesce same-window demand, release permits after body completion including failures and wake waiters to recheck the cache. A waiter may refetch when retention is disabled or the window exceeds the available budget. Avoid holding the cache lock during I/O. Use O(1) retained synchronization state per fixed slot plus the callers' existing buffers.

- **PARALLEL-003**: Independent cold payload requests can progress together within the transport bound and overlapping small reads share a successful window while it is retained.
  Required scenarios: distinct, shared, retry, bound
- **PARALLEL-004**: Successful publication awaiting sparse page verification admits later durable edits and retains them on adoption and replay.
  Required scenarios: projection, reversal
- **LOCALITY-002**: A prior uncertain paged publication is recognized only by matching a complete expected root.
  Required scenarios: previous, foreign

### Review refinements

Resolve a linked read using the captured immutable view and path outside admission, including a cold index page. Recheck session, generation and handle before a matching read can return a delegation. Use one publication loop for a periodic attempt, shutdown, explicit sync and synchronous writes. Exercise foreground work during the second blocked upload. Keep the published view constructor and remote-root checks in the project layer.

- **PARALLEL-005**: Another session can progress while a live read resolves a cold page without letting the delayed reply renew an obsolete grant.
  Required scenarios: index

A warm immutable scan still incurs two kernel requests for every open file, even when no payload is fetched. Evaluate Linux [no-open semantics](https://github.com/torvalds/linux/blob/master/fs/fuse/file.c) on this mount only. Preserve kernel permission checks, read-only enforcement, checked reads, bounded memory and normal directory cursors. Kernels without the capability retain explicit handles.

### Layout and cache experiments

Isolating the files that trigger speculative reads (up to 16 KiB) reduces bytes but leaves medium neighbors needing individual GETs. The first experiment almost doubled request count on a recursive search. Keep whole files through one 64 KiB chunk together in path order. Keep the 16 KiB trigger for speculation. A file crossing two already resident adjacent windows can be reassembled from those bytes. Verify the entire demand against its own descriptor, reject conflicting origins and do not expand a cold crossing into two speculative reads.

- **LOCALITY-003**: Adjacent windows of one immutable origin can satisfy a straddling span without a new GET or unverified bytes.
  Required scenarios: crossing, corrupt

### Failure and scheduling checks

A pending older attempt can otherwise let a synchronous overwrite get reversed while retrying the older upload. Resolve the older attempt before admitting that synchronous mutation, then capture its own bytes under admission. Check recovered attempts against storage before the write claim and refuse a conflicting head before serving clients. A foreign result fences even after restart. For a sparse retry where the new ordering exceeds a layout limit, check the prior fingerprint before refusing the attempt.

A shared limit alone can still admit identical cold reads. Hold demand for an identical range through verification and any cache insertion. Recheck the cache after admission. Hold no partially acquired set of permits while waiting for another.

- **PARALLEL-006**: A synchronous overwrite with an older outstanding attempt cannot report success until the overwrite has reached a revision.
  Required scenarios: reversal
- **PARALLEL-007**: A recovered coordinator verifies an outstanding attempt before serving clients.
  Required scenarios: collision, retry
- **LOCALITY-004**: Identical cold multi-span reads share a retained verified window without blocking unrelated ranges.
  Required scenarios: duplicate
- **LOCALITY-005**: An encoding limit in the new order cannot hide an exact prior-layout publication.
  Required scenarios: limit
- **PINNED-003**: A Linux snapshot can omit file handles only when the kernel supports it, retaining access checks and inode validity.
  Required scenarios: handleless
