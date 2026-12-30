# Movie access policies

Only the immutable original and one 640 × 360 editing proxy are needed by default. Explicit comparison fixtures may also supply a 540p proxy. Preserve every required member of the selected input contract. Never substitute proxy bytes for a source read. The Mac should only need the proxy and trusted metadata for these playback trials. Keep the production filesystem and general reads unchanged.

| Event | Decision and check |
| --- | --- |
| Publish a preview fixture | Generate the original and the short-GOP proxy together. Explicitly select the two-track profile at ingestion and require the same two-track receipt and catalog on load. Reject missing, extra or mixed tracks and stale lineage. Keep the existing explicit three-track eval. Run the ingest suite and negative fixtures. |
| Isolated jump | A validated index may bound speculation at a GOP. An isolated seek must not train sequential read-ahead. Preserve demand priority and failed-transfer behavior. Exercise isolated seeks, cache hits and EOF. |
| Repeated nearby jumps | Use observed offsets and timing to detect local movement, including reverse. Predict at most one adjacent 512 KiB block in the direction of travel. Abandon obsolete predictions on reversal, remote jump, idle, cancellation or final close. Avoid prediction for an isolated disjoint probe or a duplicate. Test forward and reverse, seek to unrelated position, and a demand during prediction. |
| Contiguous consumption | After evidence of continuous progress, use the existing bounded adaptive playback window, free from the preceding seek cap. A single repeat does not grow it. Check transitions from scrubbing and from isolated seeks. |
| Reader identity and concurrency | Demand, cancellation, verification, LRU, seek reservation and six-flight ceiling remain authoritative. Do not read player flags or future targets. Use deterministic time and mock reads. Run the full eval before and after. |

Use constant history, at most one bounded directional hint and O(log K) existing keyframe lookup for K entries. Reuse the current 20 MiB completed cache and adjacent range verification. No persistent read cache. The simple single indexed window has no reverse lead and missed 20 of 72 deadlines on the preceding 360p scrub test. Compare the same 360p input and player on APFS and signed read-only FSKit against regional S3. Record presentation timestamps, deadlines, drops if available, GETs, bytes, peak RSS and observed disk allocation separately.

## Resuming near the initial buffer boundary

The isolated seek rule also capped the first read just beyond the opening pair. On a slow network, playback then waited for a block the previous reader would already have requested. Keep the opening edge rule in one place. After a byte-zero open, allow the existing bounded lead when the first uncached request reaches the next block. A jump past the opening interval consumes this opportunity. Check the transition with the indexed proxy opening tests and observe the first second of playback after off-keyframe seeks.
