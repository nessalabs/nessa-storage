# Live mount requests and reusable search indexes

## Intent

Reduce communication for unmodified filesystem tools. Keep search useful after coordinator restart and for short or frequently reused literals. Preserve exact results, read coherence, close errors, journal ordering and safe fallback on cache loss.

## Requirements

- **SWEEP-001**: A live read-only open validated under a current directory grant may answer matching handle metadata, EOF and generation-checked resident ranges until that authority ends.
  Required scenarios: warm, stale, expiry, recall, isolation
- **SWEEP-002**: The socket adapter transfers one complete frame without consuming the next and keeps idle and frame deadlines distinct.
  Required scenarios: partial, adjacent, deadline
- **FILTER-001**: Short-term filtering and frequent-query retention preserve exact byte matches.
  Required scenarios: short, split, hot, eviction, presence
- **RESTORE-001**: A restarted coordinator reuses only well-formed summaries of fully verified immutable content and checks current paths and local bytes.
  Required scenarios: restart, changed, corrupt, bounded
- **RESTORE-002**: Optional index files are private, bounded and isolated from project recovery, with invalid or incomplete evidence treated as misses.
  Required scenarios: private, torn, identity, limit, failure
- **VERIFY-001**: Concurrent verification emits the same ordered answers from one view and joins bounded work on cancellation or failure.
  Required scenarios: overlap, order, failure, cancel, change, locality

## Plan

A Linux trace of 14,387 files showed 214,381 attribute and 179,096 lookup requests out of 483,137. A positive timeout starts on receipt and can outlive a grant after a pause. Suppressing flush loses a close error on a fenced mount. Preserve both behaviors. Use [directory delegation](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.9) and the existing mutation barrier. Directory permission already protects byte and metadata changes. Retain only validated open facts in a bounded session map. Match the same epoch, inode, read-only handle, generation, size and range. Drop authority on recall, expiry, disconnect, clock failure and every intervening wire operation. A fresh directory permission may only reuse facts of the same epoch for still-open handles. Retire before close. No kernel TTL change. Fall back to the validating protocol. Reuse verified metadata for non-truncating opens. O(1) expected metadata lookup plus O(log E + L) for a page of L bytes in E entries.

Use [vectored writes](https://man7.org/linux/man-pages/man2/writev.2.html) to combine length and body. Read up to the complete header on the first receive without looking into the next frame. Keep the absolute deadlines through partial I/O. O(frame length) processing and bounded buffering.

Extend [conservative byte filters](indexed.md) to short queries, including binary data and boundaries, within an explicit budget. Use a small frequently used segment alongside recent exact queries so recurring broad queries survive scans of unrelated terms. Exact decisions remain scoped to content and query. Use the exact 256-bit byte set to answer one-byte queries in either direction. A missing required byte also rejects any longer query, even when a probabilistic filter collides. Use the short probes as well as the long ones when possible. Probabilistic matches alone never establish presence. Recheck local data and the selected view even for an exact positive. O(B) construction for B bytes, bounded probes per file in addition to exact matching.

Keep verified byte filters in a private bounded side file under the coordinator's existing journal lock. The same side file can retain signatures and [verified decisions](persistence.md). Do not store queries, file names or raw contents. Use a versioned format bound to the project and owner with corruption checks. Check sizes before allocating. Persist new entries in batches, with bounded rotation or compaction. Serialize file access separately from the journal. No cache mutex held over I/O. Recheck content identity in the selected view including local bytes before reuse. Cache errors never invalidate edits or block recovery. O(stored bytes) recovery, O(changed summaries) ordinary writes and at most bounded full index work on rotation.

Use bounded parallel verification on cold candidates within ordered scan windows. Reuse existing storage validation, S3 concurrency limits and output checkpoints. Keep the serial path for hits and large outliers. Avoid duplicate work for identical content within a batch. Range traces showed workers racing the fill of an adjacent file's read window. Ask the store whether two single-leaf reads are independent before overlapping them. Keep the storage adapter responsible for physical locality. Keep multi-leaf files on their existing internal batch path. A hint changes scheduling only. Join all in-flight work on error and cancellation. The owner thread alone touches the output port. O(bytes verified + paths + query + output) aside from view access and bounded filter probes, bounded workers and memory independent of file count.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Open under permission | Recall, close, mutation or peer loss | Revalidate or fail without reusing stale bytes | SWEEP-001 |
| Socket transfer | Partial write or split header | Complete in time or terminate the stream | SWEEP-002 |
| Query work | Filter collision, short needle or cache pressure | Verify candidates and reuse exact decisions only | FILTER-001 |
| Summary available | Restart or equal-size edit | Match immutable identity or read again | RESTORE-001 |
| Cache write | Crash, unavailable directory or bad bytes | Lose cache work only, use intact journal | RESTORE-002 |
| Files in flight | Edit, failed read or disconnect | Preserve the selected view, join workers and refuse partial success | VERIFY-001 |

## Adversarial review

Compare actual paths and downloads on first, repeated, new and post-restart searches with the same filesystem materialized on ext4. Measure kernel and coordinator activity separately. Check disconnected sockets, rename and replacement, unpublished edits, sparse recovery after a killed coordinator, and malformed indexes on two Linux hosts. Keep private fixture data out of the repository.

## Decisions after review

* Linux can keep two generations of up to 512 read-only opens apiece. Close retires the handle before the wire operation. Expired permission cannot serve a hit. Renewal must match the same epoch. The kernel issues lookup and attribute requests. See [KERNEL-001](density.md) for how coordinated Linux mounts enforce access. The optimization removes client-to-coordinator exchanges and socket calls. It leaves the live kernel timeout at zero.
* Each file has a 32-byte exact byte set, a bigram filter of 8 to 512 bytes and the existing five-byte filter. A short probe sets two bits in a selected word. Cap each combined summary at 256 KiB. Retain at most 16,384 summaries and 64 MiB of filter payload, plus map overhead. Two recent and two protected literal slots hold up to 16,384 decisions each. With a private index, these slots retain summary decisions and the larger [exact decision cache](persistence.md) owns verified candidate results. Reuse promotes a recent query. A single broad scan cannot displace both previously repeated queries. All bounds limit reuse only.
* Replay at most 96 MiB from a private regular file named `search-index` in the lock directory. Bind it to the validated journal and coordinator. Check the format, size, file identity, owner, links and per-batch checksums. Failed replay discards restored summaries, signatures and exact decisions. Preserve unfamiliar or damaged files. Check the OS file-size limit before creating, appending or rolling over the file. These filters reveal facts about content. Protect them like the data. A checksum detects damage and assumes a trusted local owner.
* One caller drains dirty entries through its captured insertion sequence, checking cancellation and readiness between batches and before success. Stop after an append failure. A failed batch can lose reuse until its entries are rebuilt. Ordinary append work is linear in encoded bytes with ordered dirty-key bookkeeping. A changed file can require a bounded full validation. Recycle a full, verified file by starting again. No index fsync, write acknowledgment, query text, raw contents or file names enter the cache contract. Journal sync and publication remain independent.
* One active search per coordinator can use up to three helpers. A competing caller stays serial. Only independent, single stored leaves are candidates for overlap. Read-ahead can cover a neighbor, so ordering within a storage window saves downloads. Exact, local and chunked paths retain their existing validation. Check progress during worker waits. A storage operation already in flight can finish after cancellation. Join before returning and never publish an incomplete answer as a successful search.
