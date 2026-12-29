# Scan-resistant resident pages on Linux

## Intent

Keep the attach client's proven reusable ranges while a larger scan streams through the same mount. A working set that fits should still become fully resident, and a growing or changing set should continue to replace old pages. Resident bytes remain candidates for the coordinator's existing validation.

## Requirements

- **REUSE-001**: Repeated reads retain hot bytes through an intervening larger scan without treating monotonically advancing reads through one retained range as reuse.
  Required scenarios: hot-scan, forward
- **REUSE-002**: The cache admits a fitting working set and keeps turning over under byte or entry pressure.
  Required scenarios: fitting, turnover, demotion-limit, bounds
- **REUSE-003**: Failed writes and failed reads never expose an invalid or partially overwritten allocation.
  Required scenarios: write, read, superseded, clear

## Plan

Insertion-order eviction with byte-class throttling already cuts writes during a scan, but its next insertion can remove a frequently reused range. Keep that admission throttle for ordinary misses and separate retention by reuse. A range first enters the ordinary FIFO. Within a resident range, remember the furthest demand start used so far, initially its fetched start. A subsequent successful demand that revisits a previously reached start or moves backward within that range makes it eligible for protection if no more than one cache budget of payload reads or insertion attempts has passed. This keeps a repeated oversized sweep from promoting all of its surviving windows and displacing an interleaved hot set. In a composed read use the offset of the actual demand, with each later piece using its advancing slice start. Update reuse only after the complete read succeeds and the coordinator or current browse authority confirms the candidate. A validated refill with a changed generation or file size retires the up to four candidate pieces that it supersedes before admitting the replacement. Protected ranges can use a quarter of the byte and entry budgets. A repeated hit refreshes its position. Before promotion, demote the least recently reused ranges until there is space. Up to 64 demotions can run on one promotion attempt. An entry that goes more than 64 cache budgets without a repeat loses its eviction preference so an inactive hot set can turn over. Taken together, the queues retain at most the existing byte and entry bounds. Protection is ordinary retention metadata, and supplies no read permission.

A ring cannot bypass a protected allocation without potentially writing across it or stranding adjacent space. Keep the anonymous file and track reusable contiguous extents within its existing length. Index free extents by offset for adjacent coalescing and by length for bounded best-fit lookup. When an admitted write needs space, retire ordinary ranges in FIFO order first. If those ranges cannot supply an extent, retire protected ranges by oldest reuse. A write attempt retires at most 64 ranges, retaining the released space for its next attempt. A fixed split would leave some of the byte budget unavailable to a fitting first scan. A ring that skips protected ranges would need a physical interval index to avoid overwrites and bound work around arbitrarily spaced protected windows. A replacement first invalidates its old identity and can always attempt a new allocation, preserving the existing failure semantics. Publish metadata only after the backing write succeeds. Release space on a failed write or read without reviving an older identity. The fitting path allocates contiguous space and has no admission throttle while space and an index slot are available.

Keep the existing per-session limits, size and range checks, complete-coverage lookup and remote validation. Keep one entry per retained range and at most one more free extent than retained entries, with exact accounting of their total capacity. For E retained entries and L bytes the hit and unobstructed insertion cost O(log E + L), with the same bound on the number of candidate ranges per lookup. An insertion that retires K ranges or a lookup that demotes K ranges costs O((K + 1) log E + L), amortized across insertions. Retained metadata is O(E), and the write does not require copying or relocating existing bytes. Release still clears all cache state. Check transfer and time separately on fitting and over-budget scans.

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Ordinary page resident | Same range revisited | Protect it from ordinary scan evictions while it remains within the protected limits | REUSE-001 hot-scan |
| Wide window resident | Ascending demand reads cross it | Keep it ordinary | REUSE-001 forward |
| Cache warming | Working set fits | Retain all confirmed payloads | REUSE-002 fitting |
| Cache under byte or entry pressure | Working set changes | Demote or evict old ranges, reusing space without exceeding limits | REUSE-002 turnover, demotion-limit, bounds |
| Allocation selected or identity replaced | Backing partially writes then fails | Release the unpublished allocation, leave its old identity absent and retain unaffected ranges | REUSE-003 write |
| Candidate composed or read | Backing fails | Discard candidate and retire the failing allocation before retry | REUSE-003 read |
| Stale range selected | A validated narrower refill reports a different file state | Retire the selected stale ranges before admitting the refill | REUSE-003 superseded |
| Session clears | Same logical addresses reused | Reset both retention queues and allocation state before accepting new bytes | REUSE-003 clear |

## Adversarial review

Challenge the extra extent index against the simpler ring and check whether the retention benefit justifies it. Exercise tiny and large ranges together, conflicting replacements, windows served from adjacent pieces, a failing final piece, old grants and peer writes, fragmented space, mixed generations and same addresses on a new session. A sequential pass can revisit a range through overlapping reads. Such reads may train protection if their starts repeat or move backward, and remain subject to the protected limits. Check that payload and metadata accounting stay bounded independently and that a large range can displace stale protected entries if no ordinary eviction can release enough contiguous space.
