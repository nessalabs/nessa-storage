# Coordinated metadata, streaming and recall

## Intent

Make directory discovery and sequential reads cheaper without hiding an acknowledged peer edit. Keep existing descriptor snapshots, journal acceptance and file sync semantics. Scope this change to live project mounts.

## Requirements

- **META-001**: Return an available first page during directory open only from the same pinned view. A cold open must not initiate a listing scan.
  Required scenarios: page, failure, snapshot
- **META-002**: A client reuses directory rows only at covered offsets on their own live handle. It must never turn an interior page suffix into end of directory.
  Required scenarios: offsets, handles, close
- **META-003**: Cached lookup facts require the same workspace snapshot and live registry binding. Every new lookup and stat after a peer change must see the current name and attributes or fail.
  Required scenarios: hit, replace, edits, negative
- **META-004**: The protocol checks directory attributes, handle, row bounds and identity before installing a listing, and rejects incompatible peers before operations.
  Required scenarios: roundtrip, invalid
- **STREAM-001**: Only observed sequential demand on one descriptor may expand fetches. Return exactly the caller's bytes and validate cached data with a current generation or valid delegation.
  Required scenarios: sequential, seek, changed, end, failure, boundary
- **RECALL-001**: A waiting writer may proceed early only when the relevant reader has surrendered permission through an ordered request. Otherwise expiry and restart protection still apply.
  Required scenarios: surrender, lost, multiple
- **RECALL-002**: A recall notice cannot race a reply into granting stale local access. Serialization must preserve framing, deadlines, heartbeat behavior and fencing.
  Required scenarios: idle, crossed, malformed

## Approach and costs

A positive kernel TTL would allow stale names. Retain zero kernel timeouts. Combine OpenDir with a bounded first page and keep one directory window per connection keyed by inode and handle. A short page beginning at a window boundary proves EOF. The first window includes two dot entries and up to WINDOW − 2 children. Each later one contains WINDOW children unless the view is exhausted. Never infer EOF from a nonempty interior suffix. Use a small coordinator cache of lightweight lookup facts tied to ProjectView identity. Live bindings, reference counts and generations stay in the registry. Only a [directory grant](browse.md) can authorize local reuse of positive live lookups and attributes. Work is O(W) for a page of W rows, bounded by WINDOW. Each client retains O(W) names. For paths of length L, hash lookup takes O(L) expected time, plus live registry work. The coordinator keeps up to WINDOW + 2 positive or negative paths and 32 first pages of at most WINDOW rows each. They share one weak view identity. Replacing one path uses FIFO eviction. Refreshing a whole page, clearing the first-page table or changing snapshots costs O(number of cached paths and rows). This bounds retained names independently of tree size without pinning file contents. The existing open view budget check scans handles, and a far directory seek may still scan successive pages.

A cold open previously risked waiting for many storage requests if it tried to fetch the first page. Populate the first page cache on a successful demand read at offset zero, only while the view is current. Rebuild parent, dot and hint identifiers on each warm open. [NFSv4.1 compound operations](https://www.rfc-editor.org/rfc/rfc8881.html#section-16.2.3) motivate batching. Compound calls alone do not make a snapshot. See [directory cache validation](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.8) and [AFS callbacks, §§3.1–3.2](https://www.cs.cmu.edu/~satya/docdir/howard-tocs-afs-1988.pdf) for the cost of keeping live metadata coherent across hosts.

After adjacent demand on the same handle, grow a single fetch window geometrically up to MAX_IO. The [Linux readahead design](https://github.com/torvalds/linux/blob/v6.14/mm/readahead.c#L10-L98) motivates growth after confirmed demand. Larger speculative fetches could wait for extra serialized object reads and exhaust the caller's deadline. Cap the extra bytes at the last 64 KiB chunk already touched and the previously observed EOF, reset on seeks and changes, and never return speculative bytes beyond demand. No background read queue. The expanded and original ranges touch exactly the same verified chunks. A retry would repeat the failed work. Return its original error. An uncertain response fences the session. O(1) prediction, O(B) transfer, copy and retained payload for B bytes, at most one read window per client.

Use a best-effort recall hint over the existing ordered connection. A conflicting writer marks relevant live grants under the operation lock, releases the lock and waits interruptibly. A reader discards local permission under the connection lock before sending an ordered surrender. A concurrent ordinary request already surrenders permission. Sending a hint, losing a session or receiving a heartbeat never releases a grant. Recheck the live target and all deadlines under lock after waking. O(S) per check for S bounded sessions. No second connection, new journal format or callback listener. As with [recall](https://www.rfc-editor.org/rfc/rfc8881.html#section-20.2.4) and [return](https://www.rfc-editor.org/rfc/rfc8881.html#section-18.6.3), delivery alone proves nothing. A single ordered stream avoids a callback racing ahead of its own grant. The server checks for a hint without waiting for the operation lock. Both polling windows are scheduling aids. Only the coordinator owns writer admission.

## Ordering and adversarial review

| State | Event | Decision and outcome | Evidence |
| --- | --- | --- | --- |
| Opening | Cold first page | Keep the opened descriptor, report a later read failure and allow retry | META-001 |
| Listed | Rename, create or remove | Old handle retains its view, fresh open observes the edit | META-001 |
| Reading | Small FUSE buffer, seek, other handle or close | Reuse covered rows only, forget on close or fence | META-002 |
| Warm lookup | Edit, detach, forget, publish or rebind | Recheck snapshot and resolve current identity | META-003 |
| Receiving | Invalid compound response | Close before reuse, never replay mutations | META-004 |
| Streaming | Reverse direction, replacement, partial tail, failed extra fetch | Bound work and preserve exact demand | STREAM-001 |
| Protected | Conflict and voluntary return | Wake writer, recheck journal, session, target and remaining grants | RECALL-001 |
| Protected | Lost recall or disconnect | Full expiry or orphan deadline and restart grace | RECALL-001 |
| In flight | Notice crosses a request, heartbeat or malformed frame | Serialize replies and fail closed on uncertainty | RECALL-002 |

Compare native disk and the prior build on the same checkout. Exercise multiple real mounts, two hosts, held descriptors, metadata edits, conflicting writes, lost replies and recovery with publication unavailable. Measure the cost of speculative bytes and latency of live and paused readers separately.

Keep the snapshot identity weak to avoid retaining a tree beyond the open-view budget. Local directory hits do not surrender remote permissions. A failed read resets prediction and does not advance through a second request. Never clip caller demand at an old EOF after a peer append. Detect late and lost replies and never retry them. Wake the client upon a grant, recheck socket readiness under its connection lock and handle recall crossing a heartbeat explicitly. Bound polling by fixed deadlines. Recheck every barrier and preserve nonadvancing clock failure tests.
