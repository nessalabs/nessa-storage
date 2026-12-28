# Paged project indexes and durable groups

## Intent

A small save in a large tree should publish only changed directory index pages. Concurrent writers should share a journal sync without ever returning success for an uncommitted edit. Retain the current conflict, recovery and file fsync contracts. Measure an actual source checkout on the same Linux disk and FUSE mount.

## Requirements

- **PAGE-001**: Large project revisions contain a bounded ordered directory index whose unchanged pages reuse immutable ranges from earlier revisions.
  Required scenarios: reuse, insert-delete, legacy, bounds
- **PAGE-002**: A page is usable only after validating its root, exact origin, length, digest and contents.
  Required scenarios: corrupt, wrong-origin, malformed, duplicate
- **PAGE-003**: The project store reconstructs paged trees and historical payloads with pinned bounded requests and a bounded cache.
  Required scenarios: cold, changed-page, failed-fetch, occupied
- **GROUP-001**: A group of open-file edits produces the same tree and conflict names as applying them in order, with at most one durable journal transition.
  Required scenarios: independent, conflict, refusal, attempt
- **GROUP-002**: Concurrent flushes can share one durable transition and receive their own completion only after that transition succeeds.
  Required scenarios: overlap, late-arrival, failure, retry, fsync
- **GROUP-003**: A recovered journal retains all acknowledged changes from a group, including after a later interrupted append.
  Required scenarios: restart, interrupted

- **GROUP-004**: A grouped journal delta preserves exact path and descriptor changes when old and new ordered trees diverge.
  Required scenarios: interleaved, origins

## Plan

Keep one conditional creation per revision. The records codec packs payload, changed metadata pages, a compact root and its length. Use ordered path ranges, deterministic path anchors and hard page limits. Keep whole-index revisions readable and use the existing representation for small trees. Give the writer a bounded cache of accepted descriptors. Reuse only exact descriptors for identical encoded metadata including executable bits and chunk origins. Losing that cache may require repacking pages. The root references immutable ranges directly, without a recursive chain. Check origin, byte bounds, order, path uniqueness, entry and chunk limits, aggregate size and digest before accepting a tree. Fetch only missing ranges using strong ETags. Keep full in-memory trees for directory operations, conflict decisions and local recovery.

Allow 20,480 project entries with the existing limits on pending bytes, chunk count, file size and path length. Keep an explicit metadata budget. Preserve the existing 32 MiB payload cache separately. For n entries, s chunks, p pages and m encoded bytes, allow O(n log n + s + m) work, O(n + s + m) transient storage and O(p) root references. A cold mount reads the full index. Aim for O(p + changed metadata + new payload) bytes per warm publication. Bound resident metadata cache bytes and counts. Never accept a corrupt page just because its bytes appeared previously at another address.

Queue flush callbacks before acquiring the shared mount state. A leader takes a bounded group, locks handles consistently and stages sparse changes in order through the workspace. Handle a repeated handle once per group. Do not accept drafts, change conflict bindings or wake successful callers before the journal has succeeded. Leave failed drafts retryable. The existing journal owns file and directory sync and uncertainty after failures. File fsync additionally waits for the publication covering the edit. Keep namespace changes, release, shutdown and unrelated single-file operations ordered. Do not introduce a fixed wait on a solitary flush. Do not hold the queue lock across storage work. With g requests use O(g) queue entries and one durable operation for each successful group of changed files. Reuse a tree clone across independent staged paths when possible. Keep the existing budgets and allow ordered fallback for conflicts.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Published | One path changes | Reuse unchanged pages and data | PAGE-001 reuse |
| Reading | Changed origin or damaged range | Reject before returning the tree | PAGE-002 wrong-origin, PAGE-003 failed-fetch |
| Publishing | Another writer wins | Retain previously confirmed page sources only | PAGE-003 occupied |
| Pending | Group arrives during PUT | Preserve the attempt and all later edits | GROUP-001 attempt |
| Applying | Journal rejects a batch | Keep previous state and report failure | GROUP-001 refusal, GROUP-002 failure |
| Waiting | New flush arrives during a save | Later group runs after the active save | GROUP-002 late-arrival |
| Durable | File fsync requested | Wait for remote publication | GROUP-002 fsync |
| Recovering | Incomplete final frame | Retain acknowledged prefix | GROUP-003 interrupted |

## Adversarial review and measurements

Challenge size and count violations, invalid pages, stale hints, interrupted publication, concurrent edits of the same path, stale or released handles, save failure and group completion ordering. Exercise Linux FUSE and an isolated S3 emulator. Verify the entire input tree and history. Compare native buffered close and durable file sync separately, run concurrent and sequential edits, measure published object sizes and distinguish cold reads from warm reads. Keep all source fixtures, identifiers and logs from private repositories outside version control.

### Review decisions

Revalidate the complete inode and handle pair before grouping. Keep invalid requests separate. Detached handles and clean handles must retain their ordinary behavior, including checkpointing deferred empty reservations. Separate incompatible or over-budget requests from independent edits before any journal operation. A group journal failure affects every participating edit. Pre-write refusal allows retry. Uncertain storage requires recovery through reopen. Keep the handles locked from draft selection through acceptance and leave later writes dirty. Exercise both four-worker Linux operation and solitary operation without relying on parallel callbacks on every platform.

A referenced page must be an exact member of the validated root at its source revision. Payload, original page bytes and root occupy disjoint ranges. Validate historical roots directly without recursively following older pages. Verify the response validator, limits, descriptor and page bytes before trusting metadata. Use a bounded resident cache. Read older flat revisions in place. A missing page fails the load even when the application needs only one path.

### Cost checks for the repository workload

Limit a root to 16 distinct historical page sources plus its own revision. If a new revision would exceed the limit, copy the least costly remaining source's pages into the new revision. A cold reader may need the root of each of those sources and a range per missing page, including when many previous edits fragmented the index. Explicitly account for all fetched source roots in metadata costs. Pin a cached page to the observed origin, check it again on any fresh observation of that source and reject a changed validator. Keep at most 1,024 decoded pages within a 16 MiB accounting budget in addition to payload storage.

Use a linear ordered merge to compute journal changes, preserving exact storage descriptors, the order of new payload bytes and the prior durable format. For a and b paths in the previous and new trees, allow O(a + b) path comparisons and memory proportional to changes, outside validation. Exercise interleaved additions, removals, chunk origin changes and recovery. A flush of an unmodified, unreserved file may finish without queue allocation if the handle, inode and draft state have been checked atomically. Never skip a pending reservation or a write in progress based on open flags alone.

A valid incomplete append prefix can be trimmed after a restart. Do not infer that an arbitrary torn sector or checksum failure was only a partial append. Refuse malformed frames and preserve evidence for recovery.
