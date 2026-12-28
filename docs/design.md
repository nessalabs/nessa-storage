# Streaming objects and sharing projects

The first question is whether an unmodified application can seek in a remote source without staging the whole file. The Linux test compares decoded frames as well as byte ranges. This isolates the read path before introducing directory trees, mutation or conflict resolution.

## One mount, one object

1. The [CLI](../crates/cli/src/main.rs) opens a literal S3 bucket and key. The [S3 adapter](../crates/s3/src/lib.rs) issues a HEAD for the length and strong ETag. Directory listing and file size queries can now be answered locally.
2. The [mount](../crates/mount/src/fuse.rs) exposes the last key segment as a read-only file. The [macOS app](../apps/macos) manages the same CLI as a child process.
3. The [reader](../crates/reader/src/lib.rs) aligns reads to 256 KiB blocks by default. It groups contiguous misses within a read into one [S3 range GET](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), up to 1 MiB or 256 blocks per batch. A larger configured block is fetched alone. Overlapping requests share work. Up to eight source requests per reader may run concurrently, with no cache lock held during I/O.
4. Each GET includes `If-Match`. The adapter checks status 206, ETag, range including total size, declared length and actual body length before admitting bytes. The 30-second deadline for each HEAD or GET includes retries and body reads. A single application read may require multiple GETs.
5. Only requested bytes are returned, clipped at end of file. The least recently used blocks are evicted to fit the payload budget. A zero budget disables retention. The OS can still cache pages and issue read-ahead.

A changed ETag makes a new fetch fail. Cached blocks may still be readable. Remount to observe a replacement. The ETag is an opaque validator. This relies on the store giving distinct validators to distinct content. It provides neither recovery of an overwritten object nor offline availability.

## What informed the design

[Skywake’s cache](https://github.com/skywakehq/skywake/blob/f0725d0d9483eb1a5579deb3702b48f395e46908/crates/core/src/cache/mod.rs#L285-L409) shows how to share work per content identity. Here the reader belongs to one object version, so an aligned block number is sufficient within that reader. [LayerFS’s range checks](https://github.com/Ephemeral-AI-Lab/layerfs/blob/55f2f59f06e53a1b86b1828aaf352ad904d6f15e/control/crates/layerfs-store/src/backup/s3_api/client.rs#L216-L271) are useful even though its S3 integration is for backups. Both are design references. Neither is a runtime dependency.

## Baseline on a local S3 emulator

A Linux run of the [media smoke test](../scripts/floci-media-smoke.sh) decoded matching frames at 2.25, 17.50 and 28.75 seconds. Floci sent 2,741,907 bytes during the mounted reads and seeks, including protocol overhead, for a 28,156,870-byte generated MOV. This measures one access pattern. A decoder may need different ranges for another codec or keyframe interval.

A separate `probe` experiment used a 16 MiB object, 32 successive 4 KiB reads spaced 512 KiB apart, then the same offsets again in one process. A local forwarding proxy added 40 ms to each GET. Both runs used the debug CLI and 256 KiB blocks. Timings cover individual reader calls, excluding open, the kernel mount and decoding.

| Retained payload budget | First pass p50 / p95 | Second pass p50 / p95 | Range GETs | Body bytes received |
| --- | --- | --- | ---: | ---: |
| 32 MiB | 45.766 / 47.411 ms | 0.001 / 0.002 ms | 32 | 8 MiB |
| 0 | 45.182 / 49.790 ms | 44.716 / 45.432 ms | 64 | 16 MiB |

The warm pass avoided all 32 GETs. The first pass fetched 64 times the bytes requested because each small read touched a new block. To explore that tradeoff on your own endpoint, use an object of at least 16 MiB. Vary the block size and repeat with `--cache-bytes 0`. The commands below use the endpoint's actual latency.

```sh
offsets=$(python3 -c 'print(",".join(str(i * 524288) for i in list(range(32)) * 2))')
./target/debug/nessa-storage probe s3://example-bucket/media/clip.mov \
  --offsets "$offsets" --length 4096 --block-size 262144
```

A second experiment kept the same 40 ms delay, started with an empty cache for each run and changed the block size. Each cell gives the sum of 32 read times, GET count and total body size. Both patterns delivered 128 KiB to the caller.

| Block size | 4 KiB reads spaced 512 KiB apart | Consecutive 4 KiB reads |
| --- | --- | --- |
| 4 KiB | 1,497 ms · 32 GETs · 128 KiB | 1,459 ms · 32 GETs · 128 KiB |
| 32 KiB | 1,482 ms · 32 GETs · 1 MiB | 181 ms · 4 GETs · 128 KiB |
| 256 KiB | 1,499 ms · 32 GETs · 8 MiB | 47 ms · 1 GET · 256 KiB |

For isolated seeks, smaller blocks saved bandwidth without reducing the number of round trips. For sequential playback, larger blocks eliminated most round trips. The next experiment should test whether switching from small to larger ranges after consecutive reads preserves both advantages.

## Experiments before adding more caching

- **Sequential playback followed by scrubbing.** Grow a small read-ahead window only after contiguous reads, cancel it on a distant seek and retain a short rewind window. See [Mountpoint](https://github.com/awslabs/mountpoint-s3/blob/main/mountpoint-s3-fs/src/prefetch.rs), [LayerFS](https://github.com/Ephemeral-AI-Lab/layerfs/blob/55f2f59f06e53a1b86b1828aaf352ad904d6f15e/engine/crates/layerfs-vfs/src/base/ahead.rs#L30-L82) and [AMP, FAST ’07](https://www.usenix.org/legacy/events/fast07/tech/gill.html). Compare time to first frame, p95 seek-to-frame time, dropped frames, wasted bytes and GET count for both long-GOP and intra-frame sources. [Sync samples](https://developer.apple.com/documentation/quicktime-file-format/sync_sample_atom) determine where decoding can start.
- **A one-off scan competing with repeated reads.** Compare LRU with probation for first-time blocks from [S3-FIFO, SOSP ’23](https://doi.org/10.1145/3600006.3613147). Hold the memory budget fixed and track repeat misses, peak memory and latency under contention.
- **A project with thousands of small files.** Put size and identity in directory entries, then compare project revision packs with a native tree. See [EdenFS](https://github.com/meta/sapling/blob/main/eden/fs/docs/Data_Model.md), [Slacker, FAST ’16](https://www.usenix.org/conference/fast16/technical-sessions/presentation/harter) and [eStargz](https://github.com/containerd/stargz-snapshotter/blob/main/docs/estargz.md). Compare cold and warm `git status`, search and incremental builds with local disk. Track metadata requests and unused bytes per pack.

Run with realistic round-trip delay and bandwidth limits. Report cold and warm runs separately. Loopback tests establish correctness and transfer volume only.

## Shared workspaces

The [writable CLI](../README.md#share-a-project) uses an S3 prefix as a numbered sequence of immutable revisions. Only clients that follow this protocol should write to the prefix. An agent name is an attribution label. The bucket controls access. Use a dedicated prefix, trusted writers and conditional-write enforcement. The file digest checks byte integrity. Someone able to replace records can also replace their digests.

### Publication and peer visibility

1. A new mount lists one key. Each revision name is the 20-digit, zero-padded difference between the maximum unsigned 64-bit value and the revision number, so the newest sorts first. An empty prefix starts at zero.
2. The mount keeps edits on the open handle until flush. A newly opened file reserves its name in memory. Flush, another durable mutation or publication capture checkpoints that reservation to the private journal. An immediate create, write and close can persist together. Even an empty close must succeed before relying on local recovery. Creation of names, moves and deletions are separate namespace operations. Polling can expose an empty new file before its first write closes. Use a temporary file and rename for atomic replacement.
3. A worker or file fsync persists the attempted snapshot, then issues a [conditional PUT](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) for the next number. This object contains new payload, any new metadata pages, a flat index or page root and a length trailer. Files larger than 64 KiB use ordered 64 KiB pieces with a possibly shorter tail. The chunk index stores an ordered array of `[revision, offset, length, SHA-256]` descriptors. Each digest retains all 32 bytes as hexadecimal digits. Unchanged pieces point to byte ranges in older versions. There is no separate head update. Keep the full revision history.
4. A clean reader probes the next revision once per tick. A second consecutive hit triggers a check for a newer head. The default 100 ms interval can approach ten requests per second per idle mount. Include polling cost in deployment estimates. Open handles keep their versions. Reopen files to see changes. File timestamps track changes observed by this mount while it holds the inode. They are not shared commit times.
5. Each index read starts with the last 64 KiB. For a longer flat index or page root, request only the missing prefix and require the same strong ETag. Payloads from the suffix can satisfy small reads immediately. On a miss, files of up to 16 KiB share a rolling window of up to 256 KiB within one revision. An isolated read of a chunked file requests the intersecting pieces. After three consecutive full pieces from one packed revision, the S3 adapter can fetch up to 1 MiB at a time. Each piece must pass a digest check before admission to the verified cache. Cached payloads including the window are capped at 32 MiB per store. Indexes, open files, pending edits and in-flight transfers have separate memory costs.

### Directory index and memory limits

Up to 512 entries, the writer stores the ordered index in full. Above that threshold, the high bit of the eight-byte little-endian length marks a paged root. Each descriptor names the first and last paths, entry and chunk counts, source revision, offset, size and SHA-256 of the encoded page. A page contains at most 256 entries and 1 MiB. After 16 entries, a path whose SHA-256 starts with byte 0 or 1 starts a new page. Those boundaries let an insertion or deletion stop moving subsequent entries when the next stable boundary is reached.

The writer compares the encoded pages with the last confirmed root. It writes changed pages and a new root. Losing the prior root can force a full repack. A root can name at most 16 historical page sources plus its own revision. Beyond that, the writer copies the remaining pages of the source with the fewest referenced bytes, breaking ties by oldest revision. Payloads retain their own origins. The full history must remain available.

A cold mount assembles every page. For historical pages, it first verifies membership in the source root without recursively following that root's references. It can read adjacent ranges together up to 1 MiB. A changed validator, invalid boundary, missing page or digest mismatch fails the load. A warm mount can reuse verified decoded pages. The per-store page cache accounts for up to 16 MiB and 1,024 pages in addition to the payload cache. Active trees, roots, decoding buffers and open drafts also occupy memory.

The [domain](../crates/core/src/project.rs) permits 20,480 paths per snapshot, counting regular files and directories below the root. The same bound constrains decoding and the maximum index and checkpoint sizes. It limits work on a whole tree even when files are empty. Paging currently saves upload bytes. The mount still builds the entire tree in memory.

### Updating one range

The first read on a handle validates the file layout. Later reads divide the requested offset by the fixed chunk size to find the first piece directly. A draft edit or a switch from local bytes to published spans invalidates the handle’s read view. An outstanding read can finish against its earlier immutable view without holding the handle lock during the fetch.

A 4 KiB write inside a chunk needs that chunk's old bytes unless they are already cached. A write spanning a boundary can require two reads. A full aligned overwrite needs no previous bytes. The workspace reuses accepted span references when later edits arrive during publication. Extending a truncated file fills the gap with zeros. The writer still processes the complete tree to decide which pages it can reuse.

A new empty file and a file of up to 64 KiB retain the whole-file encoding. An older file stored as a single span has one digest covering the entire file. Its first partial edit can require a whole-file read and publication to establish independent piece identities. The original revision stays readable. Update all clients together. Older clients may be unable to read paged indexes, chunked files or the incremental recovery log. For a historical export, check the exit status of `project cat`. A failure late in the stream can leave partial output.

### Conflicts and recovery

A writer can lose a conditional PUT or the reply to one. Compare the attempted revision with the stored object before retrying. If another writer won, merge based on the original tree. Changes to independent paths combine. Identical edits converge. Different changes to a single file receive file-level conflict handling, even when the edits touch disjoint chunks. For different edits to one file, preserve the published version at the original name and create a conflict sibling, adding a number if needed. If a peer deletes a parent while a file is open, a single-file save can recover to a conflict file at the root. After four collisions a sync reports contention and keeps pending work for a later retry.

A temporary file has no intrinsic connection to the document an editor read. Renaming it over an already visible peer change replaces that change. Inspect earlier versions with `project log` and `project cat`. The tree identifies a file by path, content and executable flag. Recreating identical content at the same path can be indistinguishable from leaving it there. The prototype does not provide shared locks, full POSIX metadata, symbolic links, remote filesystem notifications or automatic text merging.

Overlapping FUSE flushes can share a durable journal transition. The first caller starts immediately. Each leader drains up to 32 waiting requests, checks the inode and handle pairs, and stages distinct handles in order. Actual groups depend on kernel concurrency. A single worker can run every save separately. The queue lock is released during storage I/O. The mount keeps participating drafts locked until staging finishes. Invalid requests retain their own errors. A failed save reports failure for all edits that depended on it. Successful callers wait until the journal has synced. File fsync still waits for remote publication.

The first local save writes a checkpoint. Further saves append checksummed, ordered records with changed paths, chunk descriptors and new bytes. The log can reuse inline content from the preceding state. A local piece becoming a stored span counts as a descriptor change even when the bytes match. Recovery validates the checkpoint identity and frame sequence, trims an incomplete final append and refuses a corrupt complete record. An uncertain write requires reopening the journal. Legacy journals migrate on the next save.

Before a change would exceed 512 appended records or 8 MiB of appended data, the writer installs a replacement checkpoint. This bounds replay between checkpoints. The checkpoint and its temporary replacement can both occupy disk during compaction. Finding changes walks the old and new ordered trees together in linear time, comparing exact storage descriptors. A large tree can still increase CPU and memory costs even for a small write. See the [recovery transitions](state/projects.md). Use persistent private storage. An accepted local flush survives a mount process restart with that journal. A successful file fsync waits for remote publication. If flush fails, save the draft separately before closing the application. Multi-path directory conflicts can block automatic publication. Preserve the journal and recover edits from the local view. Uncached remote data still needs the network. Losing the journal before publication can lose unsynced edits.

[Skywake’s ref updates](https://github.com/skywakehq/skywake/blob/f0725d0d9483eb1a5579deb3702b48f395e46908/crates/core/src/store/refs/bucket.rs#L41-L139) and [LayerFS’s commit flow](https://github.com/Ephemeral-AI-Lab/layerfs/blob/55f2f59f06e53a1b86b1828aaf352ad904d6f15e/docs/architecture/flows/commit.md#L45-L65) informed the publication design. See the [project plan](../design/features/storage/projects.md) for checked failure orderings.

### Paged index benchmark on Linux

We compared release builds on one Linux VM using ext4, FUSE and Floci on loopback. The input was a private source checkout with 14,387 regular files, 2,167 directories and 182,631,278 file bytes. Both sides excluded Git metadata and three symbolic links. We imported the files in nine revisions and verified the path set, directories, executable bits and Git blob IDs. The [previous build](https://github.com/nessalabs/nessa-storage/commit/841b9893ba08bf3dde3f9cdc0a3e490b7c529ecb) needed one adjustment to accept the checkout. We raised its entry limit from 16,384 to the same 20,480 as the paged build. These timings include other changes to validation, handle checks and journal comparisons.

| Operation | Native ext4 | Flat index | Paged index and grouped flushes |
| --- | ---: | ---: | ---: |
| Full tree walk, read and Git blob verification | 1.47 s | 25.68 s | 18.03 s |
| Two-thread `git grep --no-index -l` in two source directories | 92.6 ms | 6,984 ms | 3,573 ms |
| Hot 4 KiB read on one handle | 0.7 µs | 16.9 µs | 9.6 µs |
| Open, hot 4 KiB read and close | 2.5 µs | 166 µs | 111 µs |
| 4 KiB edit with local sync, p50 / p95 | 0.677 / 4.58 ms | 83.38 / 102.57 ms | 47.80 / 67.19 ms |
| 4 KiB edit with file fsync, p50 / p95 | 1.63 / 3.36 ms | 267.85 / 286.90 ms | 170.95 / 196.18 ms |
| 40 durable closes in five waves of eight | 11.26 ms | 3,303 ms | 839 ms |
| Create and locally sync 256 files in sequence | 409 ms | 24,107 ms | 12,344 ms |
| Median object size across 15 single-file publications | — | 3,316,701 B | 88,294 B |

Read and search times are medians of three runs. Each project scan began on a fresh mount. Native reads used the same copy throughout. Neither the host page cache nor the emulator was reset. The scan order for the two builds was flat, paged, paged, flat, flat, paged. Search followed verification and returned the same 40 matches on all runs. Full scans ranged from 16.03 to 78.32 s on the previous build and 16.37 to 32.50 s on the new one. The ranges overlap and the slowest trial moved the average considerably. Hot reads used 1,000 reads on one handle and 200 reopen cycles in a separate pass.

We set the polling interval to one hour to measure local recovery separately from publication. Each serial edit opened a different file between 4 and 32 KiB, overwrote its first 4 KiB and closed it. The table uses the median of three per-run percentiles with 12 local edits and five explicit fsync edits per run. Small samples make p95 sensitive to single delays. The native local sync uses fdatasync. A plain buffered native close took 0.017 ms for the same edit loop. Project close waits for the local journal and file fsync waits for conditional publication. These publication sizes include the complete small file, index bytes and trailer, excluding protocol traffic.

The parallel row sums the wall time of five waves, taking the median of three sums. Each wave began after the eight writes and ended after the last close. Native workers called fdatasync before closing. The serial creation loop ran once per build with 4 KiB per file. The native loop synced each file without a parent directory sync. It took 8.77 ms with buffered closes alone. We verified saved bytes after remount and checked historical bytes from before the edits.

A separate system call trace of eight waves of eight closes counted 65 journal file and directory sync calls on the flat build and 32 on the paged build. Counts exclude the subsequent explicit file fsync. In a separate crash test, we checked that the remote head had not changed after 64 successful closes, killed the mount process and recovered all 64 edits from its journal. A second remount after publication recovered the same bytes with the journal cleared. This tested process loss on a surviving disk. Power failure, loss of the journal device and real S3 network latency remain untested here.

In another 24-file pass on the paged build, median open, write and close times were 0.55, 4.89 and 35.06 ms respectively. Both project builds wrote an initial 6,620,515-byte journal checkpoint and appended a median of 9,998 bytes per subsequent close. Serial saves still pay for whole-tree work. Metadata page reuse reduced median revision bytes by 97.3%.

### Scaling beyond whole snapshots

The next design goal is that a larger directory takes more batches to enumerate without making unrelated files unavailable. The current entry ceiling remains in force. Before removing it, verify the following behavior with a generated tree larger than memory and with a wide directory undergoing concurrent edits.

1. Pin a small root on open. Use bounded internal nodes and ordered leaf pages so a lookup reads only the route to a name. Traverse listings with a cursor tied to one snapshot. Each listing must make progress without gaps or duplicate names while another writer publishes.
2. Keep a sparse overlay of changed paths over the pinned base. Journal the base identity, ordered changes and any outstanding publication attempt. Recover acknowledged edits without loading or rewriting every sibling. Copy only changed paths through the index. Preserve conflict naming, conditional publication and file fsync semantics.
3. Bound in-flight bytes and requests per mount. Queue background enumeration and prefetch behind interactive opens and saves. Reserve progress for both classes, cancel obsolete work and back off on backend throttling. Limit speculative reads first. Never turn pressure into a successful partial listing, a missing file or an acknowledged unsynced save.
4. Measure memory, fetched bytes, request counts and p95 foreground latency while scanning increasingly wide trees. Exercise cold and warm lookups, retries after throttling, storage exhaustion, cursor cancellation, concurrent writers and restart between journal sync and publication. Compare the result with a small-tree control and native disk.

### Chunk benchmark on Linux

These older measurements predate paged indexes and group commits.

Run `just bench projects` to compare a release build with native disk. To repeat with an earlier binary, set `NESSA_BIN` to its absolute path. The [workload](../scripts/project-bench.py) uses one deterministic 8 MiB file, page-aligned 4 KiB edits and two groups of 256 small files. It remounts, checks every file byte for byte and checks the first two historical versions.

The table compares [the previous release build](https://github.com/nessalabs/nessa-storage/commit/e28dd6a7fb0d6f27d352d9c988951389f7b4ad7e) and the chunked build. Both ran three times on the same Linux VM with ext4, FUSE and pinned Floci on loopback. The order was old, new, new, old, old, new. The native column uses the native trials paired with the new build. Each percentile is the median of the three per-run percentiles in milliseconds. Burst and first-read times are medians of three single measurements.

| Operation | Native ext4 | Previous project | Chunked project |
| --- | ---: | ---: | ---: |
| Warm 4 KiB pread, 128 calls, p50 / p95 | 0.0005 / 0.0006 | 0.0163 / 0.1168 | 0.0107 / 0.0234 |
| 4 KiB patch + close, 24 edits, p50 / p95 | 0.0095 / 0.0779 | 49.45 / 63.48 | 3.33 / 12.08 |
| 4 KiB patch + fsync, 24 edits, p50 / p95 | 1.15 / 5.88 | 148.98 / 192.12 | 15.01 / 28.28 |
| Create and close 256 files, total | 9.92 | 2,722.84 | 1,236.80 |
| Create and fsync 256 files, total | 569.75 | 6,897.01 | 5,133.66 |
| First 4 KiB read after eviction hint or remount | 0.58 | 30.15 | 8.60 |

The benchmark uses a one-hour polling interval so the background worker does not publish during the close loop. Each patch includes open, write and close. A native close can leave dirty pages in memory. A project close waits for the private recovery journal. File fsync waits for disk on ext4 and publication on the project. The first read follows an eviction hint on ext4 and a remount on the project. Neither guarantees a cold underlying device. These figures include VM and emulator variability.

| Storage cost | Previous project | Chunked project |
| --- | ---: | ---: |
| Initial revision | 8,388,831 B | 8,399,577 B |
| Next revision for a single 4 KiB edit | 8,388,831 B | 76,499 B |
| Cumulative journal growth for 24 edits | 201,338,664 B | 1,605,727 B |

The new revision contains 65,536 payload bytes and 10,963 bytes of index and length. The index adds overhead to the first upload but lets a later revision reuse 127 unchanged pieces. Revision measurements use object lengths, excluding protocol traffic. Journal growth counts logical bytes added or replaced after each close. Device writes and transient buffers can differ.

#### Network and concurrent writers

A separate Linux experiment added a 40 ms delay per GET through a loopback proxy. It wrote a synthetic 64 MiB file in eight separately published 8 MiB batches, remounted and timed verified 4 KiB reads on one handle. The table gives the median of each percentile over three runs. GET counts and response body sizes were identical across runs. Mounting required one LIST and two ranges totaling 86,968 index bytes. Those requests are excluded from read measurements.

| Access pattern | p50 / p95 | GETs | Body bytes |
| --- | ---: | ---: | ---: |
| 16 cold seeks spaced 512 KiB apart in the latest batch | 48.15 / 53.06 ms | 16 | 1,048,576 |
| Same offsets repeated 128 times | 0.0078 / 0.2410 ms | 0 | 0 |
| One cold seek in each of seven older batches | 95.60 / 177.42 ms | 15 | 928,078 |

Each isolated miss in the current batch fetched 16 times the requested bytes. Older batches required extra metadata reads to establish object identity and payload boundaries. On an 8 MiB sequential scan with one piece already cached, bounded read-ahead used ten GETs and transferred 8 MiB, including some cached data. Actual S3 latency and throughput depend on the network and backend.

Two independent Linux machines mounted one project through separate journals. One changed 4 KiB across a chunk boundary and published a 142,031-byte revision. A writer holding the original version changed 4 KiB in a different chunk and published an 87,414-byte revision with both files indexed. Both machines read the expected 8 MiB original-path and conflict files in full. Historical reads matched the base and subsequent versions. The file is the unit of conflict resolution even when the edited chunks differ.

### Earlier two-machine experiment

These measurements predate chunked projects and the incremental journal.

Two independent Linux VMs ran the same release binary, separate FUSE mounts and separate journals. A private HTTPS forwarding service connected machine A to a disposable Floci container on B. The mounts polled every 50 ms plus request time. The measurements include Linux FUSE. They exclude the initial mount. These are synthetic emulator results. Real S3, other regions, other devices and large projects can behave differently.

For each of 64 turns, A wrote a new 4 KiB value and closed it. B reopened the path until every byte matched, then wrote the same bytes to a second path. A timed from close until it read the exact echo, using one monotonic clock. Each reader retried after 2 ms. The echo includes two publications, two observations and B's save. It gives an upper bound on one-way visibility for each turn. The read tests sampled 500 warm operations per machine. Percentiles use nearest rank.

| Operation | A p50 / p95 | B p50 / p95 |
| --- | ---: | ---: |
| 4 KiB hot pread | 0.0066 / 0.0073 ms | 0.0227 / 0.0328 ms |
| Open, read 4 KiB, close | 0.062 / 0.071 ms | 0.178 / 0.274 ms |
| Open, write 4 KiB, close | 1.35 / 2.53 ms | 3.56 / 4.48 ms |
| Close to verified echo on A | 231.8 / 252.4 ms | — |

Creating 256 files of 4 KiB each on an empty project on A took 377 ms plus 138 ms for a final fsync. The previous implementation wrote the journal twice per new file and took 1,075 ms plus 149 ms for fsync in a separate trial. Native files took 5 ms plus 0.5 ms to fsync the last file. The native loop does not journal every close. Directory changes and repeated journal replacement still cost more than native writes.

A separate scan opened and hashed 256 consecutive 4 KiB files (1 MiB total) on A after remount. With individual file requests the cold scan took 22,038 ms. With bounded adjacent reads the same snapshot took 957–1,061 ms cold and 15–27 ms warm over three trials. The digest matched the native directory. Each optimized run used twelve successful range responses including mount, transferring 1,423,001 body bytes. Grouping helps when nearby files are needed. An isolated read can fetch extra data.

The first two-machine run, before removing redundant polling requests and an extra journal write on truncate, measured 524 ms p95 for 32 echo turns. Performance varies with disk sync latency, network delay and concurrent work. Run [the local kernel test](../scripts/project-smoke.sh) with `just test projects` to verify the behavior and measure direct peer visibility on one Linux host. The local test does not simulate the network path above.

## Dependency review

Follow the [dependency review standard](../CODING_STANDARDS.md#dependency-review) for additions and upgrades.

The S3 client uses the official AWS SDK for Rust and Smithy libraries. The mount uses [fuser](https://github.com/cberner/fuser) 0.19 for compatibility with the macFUSE interface on macOS 14. The Swift launcher uses system frameworks. Floci, FFmpeg and boto3 are test tools.
