# Incremental file versions and local recovery

## User intent

A small edit in a large project file should read and publish only the bytes that need changing. A local save should stay recoverable without rewriting other pending files. Preserve both sides of divergent saves and keep earlier revisions readable. Compare local filesystem operations with the previous implementation and native disk.

## Requirements

- **CHUNK-001**: A project file has an ordered, bounded sequence of contiguous pieces. Only pending payload counts against the dirty byte budget.
  Required scenarios: layout, invalid-layout, budget
- **CHUNK-002**: Read and edit only intersecting chunks. Preserve unchanged chunks and implement overwrite, sparse growth and truncation without resurrecting bytes.
  Required scenarios: partial, boundary, overwrite, resize, unchanged
- **CHUNK-003**: An immutable revision packs only changed pieces and can reconstruct old and new content, including existing single-span records.
  Required scenarios: reuse, old-record, invalid-descriptor
- **CHUNK-004**: File handles keep the correct base through partial edits, remote changes and publication.
  Required scenarios: stale-writer, repeated-flush, truncate
- **CHUNK-005**: The journal stores changes to pending state without duplicating unchanged payload. Replay restores the exact base, local tree and attempted publication.
  Required scenarios: delta, attempt, deletion, corrupt
- **CHUNK-006**: Accepted local writes survive restart, compaction and an incomplete final append. Reject corrupt frames, mismatched identity and broken ordering.
  Required scenarios: restart, torn-tail, corrupt, compaction, refusal

- **CHUNK-007**: A verified range read reuses immutable layout and index bytes without trusting a changed source.
  Required scenarios: read-plan, changed-file, suffix-reuse, changed-validator
- **CHUNK-008**: A chunk index preserves each original revision, offset, size and full digest with bounded compact descriptors.
  Required scenarios: compact, malformed

## Plan

Keep the immutable revision sequence and conditional publication protocol. Use aligned 64 KiB chunks with a short final piece and content identity per piece. Small files retain their single-span encoding. Read older whole-file revisions in place and split on the first content edit. File conflicts remain whole-file decisions. The domain owns structural validation. Application functions coordinate range reads, immutable edits, digest calculation and reuse. The FUSE adapter owns open-handle ordering, the CLI streams historical content, and the S3 adapter retains verified bounded payloads.

The first pending save installs a private checkpoint atomically. Subsequent frames describe changes since the prior durable state. Bind each frame to its predecessor, verify lengths and checksums, and sync before acknowledging a save. Limit cumulative log bytes and frame count. Replace with a new durable checkpoint when a limit is reached. Read existing pending files. A failed or ambiguous write must not let a later save overwrite uncertain data. Retain the exclusive lock, private file checks and directory durability boundaries.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Stored | Partial overwrite | Read the changed boundary only, reference the rest | CHUNK-002 partial |
| Open | Edit crosses a boundary | Preserve unaffected bytes on either side | CHUNK-002 boundary |
| Dirty | Publish while a new edit arrives | Reuse the accepted chunks without dropping later changes | CHUNK-004 repeated-flush |
| Divergent | Two writers edit different chunks of one file | Preserve both complete versions as separate files | CHUNK-004 stale-writer |
| Journaled | Capture a publication attempt | Replay exact pending work and candidate after interruption | CHUNK-005 attempt |
| Appending | Process stops mid-frame | Recover the last complete durable prefix before appending again | CHUNK-006 torn-tail |
| Appending | Corrupt complete frame or wrong identity | Reject recovery and leave the evidence intact | CHUNK-006 corrupt and refusal |
| Compacting | Restart | Recover the old log or the new checkpoint | CHUNK-006 compaction |

For k chunks per file, b requested bytes and c chunk size, range reads should cost O(b + c) payload plus bounded S3 batching. Edits may copy O(k) descriptors while touching O(b + c) bytes. A tree diff may scan O(n log n + s) metadata for n paths and s pieces. A normal append should write O(changed metadata + changed payload). Checkpoint creation and replay may process the bounded full pending state and log. Keep the 32 MiB per-tree pending payload limit, including on sparse growth. Do not raise the process memory limit implicitly through unbounded descriptor counts.

## Verification and adversarial review

Exercise old revisions, invalid sizes, duplicate or reordered frames, damaged bytes, ambiguous local errors, partial writes during publication, empty-file behavior, truncate then extend, deletion and restart. Use a pinned Floci instance and real Linux FUSE. Compare the same release-mode workload with native disk. Separate client close, durable fsync, warm and cold reads, data sent to the store and local journal traffic. Report request amplification and retained limitations alongside timing.

### Review decisions

- Limit the tree to 65,536 parts across chunked files. Cap a file at 256 MiB and keep the 32 MiB pending payload limit. Large imports must checkpoint in smaller batches. A legacy whole-file span has a single digest. The first partial content change to a large legacy file can require one full read and conversion. Preserve its prior revision.
- Compare ordered chunk digests and sizes for file conflicts. Compare exact storage descriptors when replaying changes. Test reuse of published chunks when a later edit arrives during the PUT.
- Protect the frame header, sequence, length, predecessor and payload. Treat an incomplete final append separately from corruption of a complete frame. Refuse live mutations after an uncertain write.
- Writes on a handle become locally durable at successful flush. File fsync additionally waits for publication. Use separate closed-file and durable timings for the same byte offsets and data.

### Read and index costs

- Validate the layout once per immutable read view. An open handle can reuse that view until its file changes. Invalidate on descriptor changes even if content compares equal. Validate a replacement before use and keep the old view alive for any in-flight read. Verify the same payloads as before. For k chunks and b bytes read, allow O(k) validation once, O(1) extra retained references per handle and O(1 + b / chunk size) part lookups per warm range in a chunked file. A legacy whole span still needs full verification on a cache miss. A failed validation must not start any remote reads.
- Keep the existing suffix from a larger index and request only its missing prefix with the same object validator. A mismatch or malformed response must fail the load before cache admission. Retain O(index length) working space and transfer the index bytes once.
- Encode each chunk descriptor as a fixed four-element array in the new chunked entry type. Retain the complete digest and all three numeric fields. Keep existing whole-file records readable, bound decoding before allocation and reject invalid field counts or layouts. Keep O(k) encoding and decoding time and space.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Open | Repeated reads of one file | Reuse validated layout and verify intersecting pieces | CHUNK-007 read-plan |
| Reading | Draft or accepted spans change | Later reads use the replacement while existing reads keep their view | CHUNK-007 changed-file |
| Partial index | More bytes needed | Fetch the missing prefix exactly once | CHUNK-007 suffix-reuse |
| Partial index | Validator changes | Reject mixed metadata before caching | CHUNK-007 changed-validator |
| Chunked revision | Recover spans | Restore exact descriptors, reject malformed entries | CHUNK-008 compact and malformed |
