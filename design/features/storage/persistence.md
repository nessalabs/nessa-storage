# Persistent exact search decisions

## Intent

Repeat a literal search after a coordinator restart or project edit without reading unchanged candidate files again. Keep this reuse available beyond the existing per-query limit of 16,384 decisions.

## Requirements

- **PERSIST-001**: A reopened coordinator can reuse verified exact decisions for more than one in-memory query slot can hold while returning ordered matches from the current view.
  Required scenarios: sweep, changed
- **PERSIST-002**: A decision replayed through the optional search index applies only to the exact literal and complete content identity that established it.
  Required scenarios: identity, local
- **PERSIST-003**: Index failures and cache eviction fall back to normal verification.
  Required scenarios: corrupt, failure, bounded
- **PERSIST-004**: A repeated sweep just above decision capacity retains reusable decisions.
  Required scenarios: pressure

## Plan

The journal's private search index already checks ownership, project and coordinator identity, frame length and checksums before accepting replay. Reuse that port and bound exact decisions separately at 131,072 entries per coordinator. Use FIFO eviction across literals. At capacity, admitting every verified miss would evict the next entry before a sequential sweep could use it. Use the existing byte admission policy with one unit per decision to space out evictions. Replay restores already admitted entries without running admission again. Key each record by a domain-separated digest of the unchanged literal bytes and the existing content key (digest, size, chunked flag). Someone who can read the index can test guesses against the digest, so protect the index as sensitive content metadata. Replay assumes the coordinator's local owner is trusted. Checksums detect corruption and the private file checks keep other writers out. An untrusted writer can forge a matching checksum and cannot supply replay evidence. Omit literal bytes, paths and directory answer lists from each record. A whole-view answer would either drop all reuse after one edit or require maintaining path versions alongside the authoritative view.

Record only decisions returned by the verified candidate path. An exact decision is reusable independently of its originating request completing. The existing scan still traverses and checks the current scope and validates local content before using any cached decision. A changed blob misses by identity. A renamed or removed path is discovered through the current view. With an index, the larger set owns verified candidate decisions. The existing hot cache retains summary decisions and owns verified results when a journal has no index. Readers check both caches. A replay hit adds no new index record. Serialize exact decisions through the existing bounded frame reader and flusher. Capture an insertion sequence before flushing, release locks before I/O, and mark decisions through the successful frame. Keep existing disk rotation and total byte cap. Batch and frame damage discard replay, and inability to append only loses future reuse.

Query hashing is O(literal bytes) per request. Lookup and insertion take expected O(1) per file. Each decision adds 75 bytes to the index, about 1.03 MiB for 14,387 distinct contents searched with one literal. Flush takes O(new decision bytes) in batches of at most 1 MiB. Startup remains O(index bytes) plus record insertion. Retention is O(131,072) fixed-size decisions, including the FIFO keys and map overhead, bounded by count independently of the inherited 96 MiB file cap. Eviction and file rotation can drop reusable coverage.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| First sweep succeeds | Coordinator is reopened | Reuse positive and negative exact decisions past the hot slot limit | PERSIST-001 sweep |
| Some files have decisions | Same-size edit, rename or deletion | Read unknown content and emit only current paths | PERSIST-001 changed |
| Decision retained | Different literal or content key | Miss and verify | PERSIST-002 identity |
| Content is local or mixed | Bytes differ from declared identity | Fail the existing local verification | PERSIST-002 local |
| Replay starts | Corrupt frame or decision encoding | Discard replay and verify normally | PERSIST-003 corrupt |
| Cache append fails | Search or restart follows | Return verified results through the normal scan | PERSIST-003 failure |
| Cache fills | A decision is evicted | Verify evicted keys when needed | PERSIST-003 bounded |
| Cache is full | Next scan exceeds capacity | Keep prior decisions resident while limiting new admissions | PERSIST-004 pressure |

## Adversarial review

Use a corpus of distinct content beyond the hot slot limit. Repeat a literal after restart and after a small mutation. Exercise byte-exact query identity, digest and generation changes, overlapping coordinator operations, torn data after an initially valid frame, and the case where draft metadata lies about its local bytes. Confirm wrong-scope cache data and index filesystem errors still follow the existing journal refusal paths.
