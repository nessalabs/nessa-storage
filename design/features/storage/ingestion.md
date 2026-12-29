# Search indexes during ingestion

## Intent

Reuse evidence from bytes already accepted by direct puts and mounted writes when someone searches the workspace.

## Requirements

- **INGEST-001**: A complete payload accepted by direct put or a mounted write can answer a first negative search after publication without reading stored payload.
  Required scenarios: put, write
- **INGEST-002**: A partial mounted write preserves matches in retained bytes and across a changed chunk boundary.
  Required scenarios: retained, boundary
- **INGEST-003**: Ingestion builds search evidence only from bytes already available to the write and only after acceptance.
  Required scenarios: unavailable, resident, refused
- **INGEST-004**: A background publication pass can persist whole-content ingestion evidence without an index append on the write path.
  Required scenarios: restart
- **INGEST-005**: A sidecar append failure stops background append attempts for that coordinator while a search can still attempt persistence.
  Required scenarios: append-failure

## Plan

Carry the immutable result out of a successful edit. Verify full request coverage against the resulting digest or ordered leaf descriptors before building a whole-content summary and trigram signature. A partial write can supply a complete local leaf, or bounded overlapping chunk windows where both the leaf and required successor bytes are available. Verify each supplied leaf against its identity. Missing stored bytes leave a filter unknown. Search continues using the same scoped content keys and conservative fallback.

Rebuilding a whole file for every append would reread already ingested chunks. Full construction is O(B) time for B accepted bytes and at most one request. Partial construction visits only touched chunk windows and their predecessor, with O(B + C) time for C chunk bytes. Existing cache bounds govern retained entries. One opportunistic builder per workspace bounds active construction and temporary memory. Concurrent writers can move the path while construction runs because reuse depends on immutable keys. Build outside coordinator state and publication locks. Background publication can service complete-content dirty entries through the existing sidecar after releasing its publication ticket. Leaf windows retain their current in-memory lifecycle.

A successful append retains the sidecar's verified metadata. An unchanged file needs only the new batch and metadata checks. A changed or torn file may require scanning its bounded prefix before refusing the append. Retrying that refusal from every idle publication tick could repeatedly scan up to 96 MiB. After a failed append, disable background persistence for the coordinator's lifetime. Explicit searches can still try to persist their evidence. The sidecar remains disposable.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| The write accepts a complete payload | A search starts after publication | A missing literal can be answered from immutable evidence | INGEST-001 |
| A mounted edit changes part of a file | A match is in preserved bytes or straddles a boundary | Verify whenever evidence cannot establish absence | INGEST-002 |
| A touched window needs bytes | Required bytes are unavailable or the edit is refused | Index work makes no store read and uses accepted bytes only | INGEST-003 |
| The publisher runs | Dirty whole-content evidence is available | The private sidecar may supply hints after restart | INGEST-004 |
| An index append fails | An idle publication tick or explicit search follows | Idle ticks skip appends and searches can attempt persistence | INGEST-005 |

## Adversarial review

Challenge completeness for short overwrites, append offset resolution, sparse writes, unchanged stored leaves and cross-chunk matches. Check that the publisher releases its ticket before cache persistence, cache errors remain disposable, and absent immutable evidence always falls back to verification.
