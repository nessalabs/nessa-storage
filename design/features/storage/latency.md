# Metadata latency and search planning

## Intent

A remote attachment should reuse recent validated names even when the round trip exceeds the ordinary metadata window. Repeated repository traversals and the first queries after restart should do less work. Measure both object requests and response bytes.

## Requirements

- **DISTANCE-001**: Directory reuse ends before the matching server protection, including slow replies, recall, orphaning and coordinator restart.
  Required scenarios: slow, late, recall, restart, short
- **POSTINGS-001**: Only complete verified trigram signatures from the same private scope may rebuild the inverted index, with uncertain cases falling back to verification.
  Required scenarios: restart, delayed, churn, malformed, collision
- **COMPONENT-001**: A hot component hit preserves parent and child identity, reference accounting, current epoch and grant validity.
  Required scenarios: parents, eviction, expiry, attribute-reuse
- **COST-001**: A demand estimate can select a cheaper verified read strategy without suppressing results or exceeding the existing transfer limits.
  Required scenarios: sparse, dense, bounds, fallback

## Plan

[Leases](https://doi.org/10.1145/74850.74870) and [NFSv4 delegation recall](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.9) limit delayed revocation. A prior relay took over 400 ms for an 80 ms client window. Never renew from receipt time or assume synchronized clocks. Use a closed choice of directory windows agreed on the ordered connection. The directory window exchange introduced in protocol 5 echoes the requested class. A measured metadata exchange of at least 80 ms selects an 800 ms class with 1,600 ms protection on the next request. Below 40 ms return to the short class. The band between thresholds avoids oscillation. Start client validity before sending, measure with the existing suspend-aware clock, check the returned class and epoch, surrender before another exchange, and listen for recalls even if the local grant is already too late to use. Fast directory and file grants keep 80/160 ms. Denial, clock failure and unknown messages must not permit reuse. Keep writer draining, orphan holds and restart grace through the longest possible protection. A longer grant trades a bounded wait for fewer exchanges. O(1) additional space and decision time per connection. Preserve zero mutable kernel TTL.

A trace counted 97,256 Git component lookups. A longer kernel timeout can outlive a recall. Optimize the userspace [directory cache](browse.md) instead. Use a borrowed parent and name key. Promote by moving retained keys. A single generation of 512 names can lose most of a 9,000-file traversal. Keep two generations of up to 16,384 names and anchors each, derived from the credit budget. Allow up to 7.97 MiB of raw name bytes and about 6 MiB of hash buckets on 64-bit hosts before control and allocator overhead. Keep attribute and validated open generations at 512. Expected O(component bytes) per lookup. Do not infer an inode reference from a listing. In the warm Git trace, wire lookups fell from 13,138 to 3,068 while attribute requests rose from 216 to 8,522. The small attribute generations were losing entries while names still answered lookups. After a local lookup passes both anchor checks and earns a credit, refresh its linked attribute with the same child stamp in the existing attribute cache. The coordinator advances the epoch on logical edits, so the linked attribute for a retained identity is stable within that epoch. The root uses its existing dedicated slot. Refresh uses one expected O(1) cache operation and no extra retained space.

[Bit-sliced signatures](https://arxiv.org/abs/1905.09624) allow a compact persistent representation. Save complete per-content trigram signatures in the existing bound, checksummed journal-side index. Transpose on restore through the normal insertion path. Never persist paths, transient slot numbers or trusted positive results. The bounded generation ring provides dirty order independent of whole-file summary admission. Account for signatures trained later with no new summary. Reject malformed evidence and discard partial restores. Keep the 96 MiB file cap, 1 MiB batch bound and existing in-memory limits. O(48 words + occupied rows) per replayed signature, O(retained slots) at most per flush plus encoded bytes. No cache lock over I/O. Cancellation and cache loss cannot acknowledge edits or change correctness.

[Object store access](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) has per-request and per-byte costs. For small scattered search candidates compare the expected cost of fetching a window with the cost of verified demands. Use bounded evidence of actual storage locality and prior exclusions. Account for a request's fixed charge and time at an assumed transfer rate in equivalent bytes. Sample up to 16 following files after evidence of exclusions. Count fully contained, non-overlapping candidates in ascending order from one known revision. Charge 4 KiB per GET plus 1 ms at 32 MiB/s, or 37,650 equivalent bytes. This illustrative estimate uses geometry and index evidence. It does not predict later payload cache hits. Only gaps above the existing merge limit count as unavoidable splits. Prefer a window over isolated reads when savings exceed waste. A lone surviving demand may instead use an exact read. Preserve the prior sparse rule for uncertain cases. Preserve dense sequential windows, cache rechecks, independent worker limits, exact merge gap limits, validators and path order. The plan can affect only read mode. No extra network reads for planning. O(K) bounded lookahead and O(K) temporary storage for K considered candidates.

## Ordering and checks

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Reader waiting | Late, malformed or refused grant | No cache hit | DISTANCE-001 |
| Grant active | Recall, pause or disconnect | Surrender or wait for protection | DISTANCE-001 |
| Restart | Old reader survives | Grace covers last possible grant | DISTANCE-001 |
| Signature recorded | Later training, reuse or malformed replay | Rebuild valid rows or verify | POSTINGS-001 |
| Warm names | Forget, reparent, expiry or eviction | Reprobe unless both stamps remain valid | COMPONENT-001 |
| Attribute evicted, name retained | Successful local lookup | Refresh the linked attribute until its anchor, epoch or grant is invalid | COMPONENT-001 |
| Candidate | Incomplete locality evidence, overflow or collision | Ordinary verified read | COST-001 |

## Adversarial review

Compare against the previous release and native files on the same host, checking complete path sets. Separate cold, repeated and restarted searches, GETs, bytes and process memory. Exercise a real relay, suspend a reader across a write, alternate replacements, use separate OS identities with overlapping names, block publication, kill the coordinator and verify exact recovery on two hosts.
