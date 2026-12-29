# Coherent resident ranges on Linux

## Intent

A writable Linux checkout can reuse bytes for reads that cross retained windows or start under a narrow overlapping window. Reads still observe completed peer writes through the coordinator's existing validation.

## Requirements

- **RESIDENT-001**: The Linux backing can serve a read covered by one retained range or by up to four contiguous retained pieces from a single inode and file state.
  Required scenarios: overlap, crossing, eof
- **RESIDENT-002**: The Linux backing returns a miss when its bounded search cannot cover the complete clipped interval or a backing read fails.
  Required scenarios: identity, bounds, eviction, failure

## Plan

Keep exact hits as the fast path. Search at most eight predecessors for the same inode at each piece boundary, preferring a range that covers the full remainder when one is available. Otherwise, select a range that reaches the current offset and advances it. Select subsequent pieces only from the same generation and file size as the first piece. Cap the result at four pieces, check demand and source bounds, and clip once at the selected file size. Complete the coverage check before allocating or reading. Read into one result buffer and discard the whole result if any read fails. Remove the failed entry so a later attempt can recover through the existing miss path.

The exact-or-nearest search misses when a narrow later range shadows a covering predecessor, or when adjacent read-ahead windows jointly cover a demand. A bounded predecessor search handles the first case. Joining a few retained pieces handles the second without growing the index or searching the full inode history. The lookup remains O(log E + L) for E retained entries and L requested bytes, with up to four ordered searches and eight candidates per search. Working memory is one O(L) result buffer and at most four range descriptors. The configured byte budget, 65,536-entry cap and [scan-resistant retention](admission.md) still bound retained bytes and metadata.

The backing returns a candidate `Page`. The coordinated reader still checks a live open under a fresh browse grant after local I/O, or validates generation and file size with the coordinator before replying. Writable FUSE mounts continue to use direct I/O and zero live metadata TTLs. See [PAGES-001](direct.md), [PAGES-002](direct.md) and [SWEEP-001](sweep.md) for validation and lifecycle evidence.

## Kernel invalidation rationale

Linux FUSE ABI 7.44 can increment the connection epoch in constant time. In Linux 7.0 this makes subsequent FUSE dentry revalidation return zero for older stamps. The VFS then invalidates those dentries and can detach nested mounts beneath otherwise unchanged directories. An epoch update after fencing has the same effect. A mount table snapshot cannot exclude a concurrent nested mount or account for every mount namespace. Leave epoch notification disabled and keep zero mutable kernel name and attribute lifetimes with direct file I/O. The per-entry expire-only notification requires exact parent and name identities and kernel support. This mount already revalidates names and has no measured gain that justifies maintaining those dependencies across changes. [FUSE notification](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dev.c) · [FUSE dentry revalidation](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dir.c) · [VFS lookup](https://github.com/torvalds/linux/blob/v7.0/fs/namei.c) · [VFS invalidation](https://github.com/torvalds/linux/blob/v7.0/fs/dcache.c)

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Narrow window overlaps a wider one | Read reaches beyond the narrow window | Use a covering predecessor when it is within the search bound | RESIDENT-001 overlap |
| Several windows retained | Read crosses their boundaries or reaches EOF | Return the full clipped range from one inode and file state | RESIDENT-001 crossing, eof |
| Gap, changed file state or search cap | Coverage cannot be completed | Miss before backing I/O | RESIDENT-002 identity, bounds |
| Earlier allocation evicted | Later read crosses the missing range | Miss and keep surviving ranges usable | RESIDENT-002 eviction |
| A later piece fails | Earlier pieces have already been copied | Discard the assembled result and retire the failed entry | RESIDENT-002 failure |

## Adversarial review

Check the same-sized generations, different file sizes, and matching ranges under another inode. Check zero length, overflowing offsets, gaps, narrow shadow entries at the probe limit, and a fifth piece. Exercise offset overlap and clipping at EOF. Inject a partial backing read failure after one piece succeeds. Reuse the allocation and check that lookups never revive overwritten pages.
