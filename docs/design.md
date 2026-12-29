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

### Independent projects in Finder

The [Mac launcher](../design/features/storage/launcher.md) mounts the same independent project workspace as the CLI. A stable local scope binds the private journal to the exact endpoint, bucket and prefix. Saving keys to Keychain is optional and removing a saved profile leaves the journal available for recovery. Rust publishes revisions, preserves conflicting edits and retries transient sync failures. The launcher reports the latest completed sync outcome and waits for final sync on disconnect. The [Linux outage scenario](../scripts/project-outage.py) checks journal replay across process exit and verifies the published revisions through a separate reader. Native Finder and FSKit verification is in progress.

The [FSKit adapter](../crates/mount/src/fuse/native/fskit.rs) uses the installed macFUSE 5.5 MFMount framework. A local socket pair preserves request boundaries for fuser. macFUSE delivers system requests such as volume statistics with a zero user ID. The private mount accepts the owner and system requests. Replies keep the FUSE header separate from the payload as in the macFUSE library. The launcher checks the attached filesystem ID before opening the path. An eject verifies the mount again, though an external remount between verification and a path-based system call remains a race.

### One order for live operations

An S3 conditional PUT can order revisions, but two disconnected clients can both report a successful exclusive create before either publishes. One coordinator makes that decision before replying and reuses the existing journal. A timeout alone cannot stop a paused former owner from writing later. Automatic failover would require the storage layer to reject old owners, as in [Chubby's sequencers, §2.4](https://storage.googleapis.com/gweb-research2023-media/pubtools/4444.pdf). This version keeps one persistent owner.

The first writer conditionally creates a 33-byte marker. It contains the independent mode or a coordinator mode with the digest of a private random identity. The S3 adapter verifies admission before writing revisions. Keep the journal, identity and lock directory together on durable storage. An old binary, direct S3 access or cloned server state can bypass this protocol. There is no takeover procedure.

[POSIX rename](https://pubs.opengroup.org/onlinepubs/9799919799/functions/rename.html) and [unlink](https://pubs.opengroup.org/onlinepubs/9799919799/functions/unlink.html) require open descriptors to outlive changes to their names. One in-memory table tracks these references and locks. Replaced files survive in memory while open. Writes to unlinked files have no durable name. The server chooses EOF under the operation lock, following the placement idea in [GFS §3.3](https://storage.googleapis.com/gweb-research2023-media/pubtools/4446.pdf). A lost reply leaves an unknown outcome. An automatic retry could duplicate an append without a replay mechanism such as [NFSv4.1 sessions](https://www.rfc-editor.org/rfc/rfc8881.html#section-2.10.6). The client fails and requires a remount.

The server acknowledges linked edits after journal persistence. Publication runs about every 500 ms plus work time. File or directory `fsync` waits for publication. Avoid relying on `syncfs` for this. A journal failure stops the authority until replay. A synchronous write that reaches the journal and then fails publication ends that session. Other clients can inspect the staged bytes. A dropped connection releases advisory locks when detected. An exclusive-create lock file stays linked until deletion.

Direct I/O and zero metadata timeouts keep the kernel out of read validation. The coordinator orders selection of a live read under its operation lock. It releases that lock for the selected file fetch and remote publication. Other operations, including some metadata lookups and journal writes, can still hold the lock during I/O. One connection handles one request at a time. Mount heartbeats run every three seconds and an idle mount connection expires after twelve. Direct sessions have their own [idle timeout](#indexed-search-and-sessions). The server admits up to 32 connections, 1,024 simultaneous handles and eight distinct pinned directory snapshots. Limits protect server memory and thread counts. A full directory can be streamed in windows of 256 rows. The [feature plan](../design/features/storage/coordination.md) lists costs and failure cases.

Linux coordinated mounts use one FUSE worker by default. Use `project attach --workers 2` or `--workers 4` to admit concurrent FUSE callbacks when evaluating parallel workloads. Every worker count keeps one ordered connection. Four workers can batch adjacent eligible read-only opens and releases. The [kernel workflow](../scripts/coordinated.sh) exercises the default on one mount and four workers on another.

### Direct commands, writable forks and validated Linux pages

The [agent CLI](../README.md#use-a-live-project-without-a-mount) can search beside the coordinator. A search uses a dedicated or shared session socket and returns only matching paths. Clients do not need to download every candidate file. A [writable fork](../README.md#work-on-a-writable-fork) keeps the selected history available to ordinary filesystem tools. The [plan and scenarios](../design/features/storage/direct.md) cover the limits and failure modes.

**Direct search.** Select one live view, then walk ordered pages outside writer admission. Bound the index scan by the requested directory. An unrelated failing page beyond that range shouldn't break a scoped search. Use a [linear byte matcher](https://doi.org/10.1137/0206024) across chunk boundaries and verify through EOF before caching a new decision. Include hidden and binary files. Keep two recent and two protected query slots in memory. With the optional index, retain [verified match decisions](../design/features/storage/persistence.md) in a separate bounded table keyed by literal digest, content size, digest and whole-file or chunked representation. Recheck the chunk layout and pending bytes. Resolve visible names again for every query. A directory rename does not require a cache update. The [incremental index](#live-reads-and-reusable-search-indexes) can skip files on a new literal.

**Writable copies.** A name and base revision identify one fork under a reserved S3 prefix. A read at or below the base uses the parent's immutable history. All newer reads and writes use the fork. An empty fork opens at its base. Check that base at startup and refuse records with invalid revision order. A fork shares existing chunks and index pages, owns its own write claim and journals under its own identity. Parent and child can write the same revision number without selecting each other's data. Protect every referenced parent revision from deletion.

**Live cache.** Linux starts [FUSE entry timeouts](https://github.com/torvalds/linux/blob/v7.0/fs/fuse/dir.c#L281-L302) when it processes a reply. A suspended reader could install a stale result after permission expired. The writable mount therefore retains direct I/O and zero metadata timeouts. An optional per-connection [memfd](https://man7.org/linux/man-pages/man2/memfd_create.2.html) keeps candidate ranges in anonymous kernel pages. This avoids a persistent disk cache. It still consumes memory, can use swap and requires FUSE calls. A reopened file must validate the current handle and generation before reusing bytes. The cache can safely satisfy a smaller read from one larger confirmed range. It never splices across generations. It can skip caching if file-size limits or backing I/O prevent allocation. We exercised five reopens with a 1 MiB process file-size limit and a 32 MiB requested cache. Avoid changing the process limit during allocation.

#### Same-host search comparison

These earlier runs measured exact-query caching before [content filters and persistent sessions](#indexed-search-and-sessions).

We used the [same checkout and tools](#search-timings-on-the-same-checkout) as the earlier snapshot study and verified all 14,387 files, directory names, executable bits and Git blob IDs against ext4. The direct CLI ran a case-sensitive literal query over the same two directories and another over the full tree. Every run had to return the same 40 and 6,301 paths respectively. The direct CLI implements neither Git tracking rules nor arbitrary regular expressions.

The first two searches ran in sequence on fresh clients. The second could reuse state. The mounted clients then read and verified the whole checkout. We alternated the order of clients for four more pairs of queries. The tracked Git column uses three further repetitions with the external index. Each native measurement and direct command includes process launch. Times are milliseconds. Results vary on shared machines.

| Path | First two-directory search | First full search | Repeat two-directory median | Repeat full median | Tracked Git median |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native ext4 | 65 | 106 | 55.9 | 92.9 | 42.7 |
| Previous live mount | 2,892 | 4,891 | 1,833 | 4,357 | 1,677 |
| Live mount with 256 MiB client cache | 2,194 | 3,605 | 1,342 | 2,585 | 1,085 |
| Independent writable fork | 1,351 | 2,506 | 1,166 | 2,687 | 1,227 |
| Direct CLI with literal queries | 537 | 910 | 10.9 | 14.4 | N/A |

The live clients used read delegations. The fork used an independent workspace and a 60-second poll interval to isolate the cost of ordinary reads. A fork in coordinated mode uses the live client path. The same-host direct measurements use a private Unix socket. A separate two-host check through an authenticated relay measured 177 ms median for four repeated two-directory searches, including opening a new relayed connection each time.

#### Object traffic on first and repeated searches

A loopback relay separately counted range and suffix GET bodies. These counts exclude mount startup, polling, headers and transport overhead. The order was two-directory search, full search, then both again without an intervening verification read. Each cell shows GET count and decimal MB. These are emulator measurements, independent of provider billing.

| Path | First scoped | First full | Repeat scoped | Repeat full |
| --- | ---: | ---: | ---: | ---: |
| Previous live | 712 / 95.74 | 1,553 / 245.04 | 517 / 73.85 | 1,528 / 241.81 |
| Live, 32 MiB client cache | 715 / 95.75 | 1,560 / 244.51 | 510 / 73.67 | 1,544 / 242.72 |
| Live, 256 MiB client cache | 717 / 95.78 | 787 / 146.85 | 1 / 1.05 | 0 / 0 |
| Independent fork | 739 / 96.44 | 1,951 / 211.85 | 551 / 76.86 | 1,919 / 208.20 |
| Direct CLI | 689 / 95.54 | 1,175 / 192.70 | 0 / 0 | 0 / 0 |

A small client cache did little for these rolling scans of 182.6 MB. Retaining only exact request sizes also missed earlier read-ahead windows. Checking whether one saved range covers the request improved reuse. Neither change removes the metadata checks on a live filesystem.

In a separate run a new full-tree literal fetched 191.4 MB after a different full-tree query. Repeating the new query needed zero GETs. After creating and then overwriting an eight-byte file, each next full search fetched only eight bytes and returned the correct changed result. Publication made separate metadata reads of about 20 KB per put. The cache saves repeated work on verified content. It does not accelerate every new query.

#### Publication and recovery

Nine whole-file replacements each changed a 4 KiB region in a 214,833-byte source file. Each mounted operation wrote the full buffer, called fsync and closed the file. A direct put sent the buffer on stdin and waited for publication. After each write we reopened the file and verified its exact contents. The independent fork left the parent bytes unchanged.

| Path | Median replacement and sync, ms | Median reopen and read, ms |
| --- | ---: | ---: |
| Native ext4 | 0.60 | 0.05 |
| Direct CLI | 12.50 | 5.89 |
| Live, 256 MiB client cache | 23.20 | 1.98 |
| Independent fork | 18.04 | 1.46 |

Each remote path added nine revision objects with a median size of about 151 KB including metadata. The CLI includes spawning a process for each put and cat. The native and mounted measurements used file calls in the benchmark process. Native fsync waited for local storage. Remote sync included publication to a local emulator. These timings do not predict real cross-region latency.

Two Linux hosts used a coordinated fork with 8 MiB of pages per client. We checked same-size overwrites in both directions between direct commands and mounted files, including a descriptor held open, cached search decisions, a refused exclusive create, and a ranged read. A paused reader resumed after a peer changed the size and mode. Rename, replacement, unlink, name reuse and twelve replacement rounds preserved descriptor and listing behavior.

We held a revision upload and paused the emulator, then acknowledged a rename, mode change, truncate and 4,476 new bytes. Both the direct client and peer mount saw the pending bytes. After killing the coordinator the disconnected client received I/O errors and its direct command failed. We confirmed the old stored bytes before replay. Both hosts recovered the exact file and mode. Directory sync and a direct object-store read confirmed publication. The parent remained at revision 9. This checks process failure with the journal disk intact. It does not simulate loss of that disk or simultaneous storage failures.

### Searches above the cache budget

This comparison uses [the previous build](https://github.com/nessalabs/nessa-storage/commit/369afc2ccf2f84c4169bdd9114f053972037f5c7) and [the four changes](https://github.com/nessalabs/nessa-storage/commit/ea875c13b8d9f62025f136e160e1969597393958). The workload contains 14,387 regular files in 2,167 directories. We excluded three symbolic links. The first tree is the actual checkout. Two larger trees repeat the contents of each file twice and four times under the same relative paths. They test cache pressure at a fixed file count. More directories, larger numbers of distinct files and unrelated media can behave differently.

#### Ordinary applications

Linux ext4, the writable Nessa mounts and [JuiceFS Community Edition 1.4.2](https://github.com/juicedata/juicefs/releases/tag/v1.4.2) used the same machine. Each mount, search tool and local coordinator shared one logical CPU. We used the same loopback Floci service with separate object namespaces. Nessa used read delegations and a 256 MiB client page budget. JuiceFS used SQLite metadata, default timeouts, a 256 MiB memory cache and no writeback. These are configured cache sizes. Kernel caches, metadata, in-flight buffers and the Nessa coordinator's separate 32 MiB payload cache also consume memory. We kept the OS cache enabled. We verified the files imported into JuiceFS byte for byte.

Each pair ran fixed-string Git grep on two tracked subtrees followed by ripgrep over the entire tree. Git used the same native Git database. Both tools listed matching paths with two threads. Ripgrep included hidden files, disabled ignore rules and mmap, and treated all bytes as text. We checked every output against independent scans of the corresponding native bytes. Each pair returned 40 and 6,301 paths. Both commands may stop reading a file after its first match.

The first pair used a fresh mount at each size. We then repeated the pair three times. Native pairs ran between mounted pairs. The table reports medians of the whole repeated pairs in seconds. Native includes all twelve interleaved runs per size. The runs were grouped by filesystem. Native variability was largest for the 730.5 MB tree, spanning 0.31 to 3.40 s. Avoid inferring small speed differences or production cloud latency from these samples.

| Tree, decimal MB | ext4 | Previous | New | JuiceFS |
| ---: | ---: | ---: | ---: | ---: |
| 182.6 | 0.22 | 3.10 | 3.14 | 10.73 |
| 365.3 | 0.27 | 8.21 | 8.54 | 19.32 |
| 730.5 | 0.84 | 22.93 | 31.29 | 40.17 |

A proxy counted data GETs and response bodies during each pair, including range and suffix reads. Startup, listings, headers, writes and peer traffic are outside these measurements. The object store was emulated. The byte totals are a proxy for egress and do not represent a provider invoice. Repeated GETs and repeated MB are separate medians of three pairs.

| Tree MB | Mount | First seconds | First GETs | First MB | Repeat GETs | Repeat MB |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 182.6 | Previous | 12.39 | 1,562 | 239.57 | 0 | 0 |
| 182.6 | New | 11.09 | 1,623 | 210.23 | 0 | 0 |
| 182.6 | JuiceFS | 42.25 | 14,263 | 183.83 | 0 | 0 |
| 365.3 | Previous | 18.11 | 2,907 | 456.03 | 780 | 141.54 |
| 365.3 | New | 18.92 | 3,000 | 418.23 | 770 | 122.99 |
| 365.3 | JuiceFS | 43.89 | 17,116 | 426.85 | 8,036 | 206.00 |
| 730.5 | Previous | 31.81 | 6,172 | 956.45 | 4,143 | 669.10 |
| 730.5 | New | 38.28 | 6,489 | 896.00 | 4,141 | 613.24 |
| 730.5 | JuiceFS | 48.13 | 22,842 | 1,074.65 | 18,387 | 858.32 |

The [range planner](../design/features/storage/ranges.md) can fill one hole from the object store and assemble resident edges from the same immutable origin. It checks every demanded span. Sequential full chunks grow speculative reads from 256 KiB to 1 MiB. Requests shrink on a seek. The first pairs used 6–12% fewer bytes, at the cost of 3–5% more GETs. In the 8 MiB sequential adapter fixture the smaller initial window costs one extra GET. A provider with high per-request latency may favor a different tradeoff.

The largest repeated scan was slower on the new build even though it transferred 56 MB less per pair. To check for run order effects we remounted both builds, measured the new build first and alternated the order of the next two pairs. The first pair took 28.32 s on the new build and 26.39 s on the previous one. The repeated pairs took 18.39 and 18.15 s on the new build, versus 18.57 and 14.19 s previously. The size of the slowdown varies. The results support a transfer saving and show a latency risk for scans beyond the cache.

To isolate [page retention](../design/features/storage/admission.md), we gave each mount 8 MiB. We opened and verified 24 files totaling 1.32 MB twice, read 137.83 MB across 27 other files and checked the original 24 files again. The first repeat before pressure took zero GETs on each version. After pressure the old mount used 24 GETs for 1.32 MB and took 79 ms. The new one used zero GETs and took 4.44 ms. This was one targeted trial. Protection helps when some files are demonstrably hot. It cannot hold an entire oversized scan.

#### Search from the agent CLI

We also compared a direct literal search over all files with the same 6,301 expected matches. Each measurement includes starting a CLI process. The coordinator was ready before timing. We checked two immediate repeats, restarted the coordinator with the same private state directory, then checked the first and second queries again. Restart timings exclude coordinator startup and reading the index from disk. Every immediate repeat used zero measured GETs.

| Tree MB | Build | First ms | First GETs | First MB | Next ms | First after restart ms | GETs after restart | MB after restart | Index MB after first query |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 182.6 | Previous | 8,073 | 1,186 | 194.98 | 31 | 5,140 | 958 | 136.59 | 44.49 |
| 182.6 | New | 7,950 | 1,186 | 191.56 | 28 | 109 | 17 | 3.44 | 45.54 |
| 730.5 | Previous | 21,752 | 4,537 | 781.50 | 27 | 14,449 | 4,356 | 721.30 | 60.42 |
| 730.5 | New | 25,809 | 4,537 | 769.90 | 32 | 218 | 43 | 4.41 | 61.48 |

[Verified exact decisions](../design/features/storage/persistence.md) let an unchanged file skip a content read. The coordinator still walks the selected view, checks identity and verifies local drafts. A positive probabilistic filter result still requires verification. Each retained exact decision costs 75 encoded bytes. The optional index shares its 96 MiB cap with summaries and signatures. A missing index, an interrupted append or an eviction can cost reads. The journal remains responsible for acknowledged mutations.

#### Peer edits and recovery

Two Linux machines attached to one writable fork through a private test relay. We primed reads of 4 KiB and 64 KiB and positive and negative searches. After a same-size peer edit, after recovery and after another edit, each read and search returned the expected version. We also tested an open handle, a suspended reader, append, rename, unlink, recreation and twelve replacements with size and mode changes. Open directory handles kept their original listing. New listings reflected the edits.

We blocked a revision upload and paused the object store. After the live project acknowledged a rename, permission change, truncation and 4,476 replacement bytes, we killed the coordinator. Disconnected clients refused metadata and search requests. The previously published data was still visible in the object store. We restarted with the same journal, synced and checked the new path, permissions, bytes and search results on both machines. An independent read from storage returned the new bytes. This exercise covered process loss with an intact journal disk.

Two tenant workers ran under different OS users with the same project, fork and file names. Each returned only its own content and matches across restarts. Neither user could open the other's socket, lock directory or search index. The parent revision counts stayed unchanged. Across four coordinator logs we saw 199 distinct request starts, the expected tenant in each scoped event and no reported event drops. Isolation still depends on trusted operators, private directories, restricted bucket credentials and control over who can connect to a given socket.

### Linux lookup and scheduling costs

We compared [the previous build](https://github.com/nessalabs/nessa-storage/commit/ecd308161f1e067c5ce330afdbba82e2a97efb06) and [the new build](https://github.com/nessalabs/nessa-storage/commit/948a7424084c16b45a2a8a785bb2d7b568bf41d9) on Linux with ext4 and a local Floci object store. The source checkout had 14,387 regular files in 2,167 directories, totaling 182,631,278 bytes. We omitted three symbolic links. Git used the same local Git database and searched two tracked subtrees. Ripgrep included hidden files, ignored no paths, treated bytes as text and disabled mmap. Both ran fixed-string path searches with two threads. We checked all 40 Git results against the native tree and all 6,301 ripgrep results against an independent byte scan.

The search tool, mount and coordinator shared one logical CPU. Each writable mount used read delegations and a 256 MiB file cache. The kernel page cache stayed enabled. We timed the commands separately from tracing. Warm figures are medians of eight alternating runs per build and six native runs. Fresh figures use four new mount and coordinator pairs per build in alternating order, with Git first and ripgrep second. The latter can reuse Git's reads.

| Search time, ms | Native warm | Previous warm | New warm | Previous fresh pair | New fresh pair |
| --- | ---: | ---: | ---: | ---: | ---: |
| Git grep | 54.44 | 994.26 | 711.06 | 2,595.76 | 2,221.68 |
| Ripgrep | 94.02 | 1,946.65 | 1,541.72 | 3,452.95 | 3,210.58 |

Warm elapsed time fell by 28.5% for Git and 20.8% for ripgrep. The new mount still took 13.1 and 16.4 times as long as ext4. Across the four fresh pairs, ranged object GETs rose from 6,203 to 6,264 and response bodies from 955,762,355 to 964,949,817 bytes. The increase was about 1% in both measures. All timed, unchanged warm searches recorded zero ranged GETs. A separate Git trace after writes fetched another 65,536 bytes. The counter includes suffix reads during each command and excludes mount startup, listings, headers, upload and peer traffic. Local emulation measures application bytes and misses real network delay and billing rules.

#### Where the time went

[Kernel send and end events](fuse-profile.md) counted **exactly the same requests** on both builds. Git triggered 140,758 requests, of which 97,256 were LOOKUP. Ripgrep triggered 270,929 requests with 179,096 LOOKUP. A locally answered lookup still moves a request from the kernel to the mount process. In these captures the 95th percentile LOOKUP interval fell from 42 to 30 µs for Git and from 32 to 22 µs for ripgrep. A separate scheduler sample summed Linux schedstat deltas across the mount's threads. Runnable time can overlap between threads and cannot be added to elapsed time.

| Mount work | Git previous | Git new | Ripgrep previous | Ripgrep new |
| --- | ---: | ---: | ---: | ---: |
| CPU time, ms | 580 | 379 | 1,041 | 750 |
| Runnable wait, ms | 1,242 | 213 | 2,186 | 475 |
| Scheduled slices | 248,852 | 120,081 | 454,131 | 243,795 |

In a separate instrumented build, 362,595 of 389,024 Git lookups across one fresh and three warm searches stayed local, averaging 339 ns inside the mount. The other 26,429 averaged 26 µs on the connection. Of those 389,024 lookups, 117,203 waited in a queue for an average of 27 µs. These spans can overlap. Four workers contended for one ordered connection. Pinning the same workload to one CPU and varying the worker count gave warm Git medians of 1,014 ms with four, 859 ms with two and 773 ms with one. One also won a separate four-CPU trial. A cloned FUSE descriptor and a prototype that drained a queue of waiting operations failed to beat the single worker. The default is now one. Measure `--workers 2` or `--workers 4` for workloads that can overlap more independent work.

Eight readers each read and checked 64 small files. In four trials, median time for all readers to finish fell from 71.89 to 50.52 ms (ext4 5.61 ms). With a competing writer doing twelve 100-byte writes, each followed by fsync, the same readers went from 221.50 to 167.67 ms (ext4 7.68 ms). The 95th percentile write plus fsync across 48 writes fell from 23.70 to 13.22 ms (ext4 3.27 ms). Local sync and publication to an emulator have different failure domains.

#### What can safely be cached

Only the coordinator can confirm that a name is absent under a live parent grant. Protocol 7 distinguishes this outcome from an arbitrary lookup error. Reuse ends when the grant, parent identity or cache generation changes. No inode reference is acquired for a missing child. In separate frame counts for 512 warmed misses, root-level coordinator lookups fell from 512 to zero and a nested case fell from 1,024 to zero. Across seven batches the median time per nested miss went from 56.05 to 23.19 µs (ext4 1.34 µs). These savings are between mount and coordinator. The kernel still needs a reply.

An experimental 30-second directory lifetime reduced Git LOOKUP calls to 19,016. While the mount process was paused a peer completed a rename and the kernel returned the old inode. With zero lifetimes the call waited and correctly reported the missing name on resume. Live kernel entry and attribute lifetimes stay at zero. We also kept close-time error reporting intact.

[Linux FUSE over io_uring](https://docs.kernel.org/filesystems/fuse/fuse-io-uring.html) can reduce wakeups. The Rust FUSE library used here does not support this transport. We tested it separately with libfuse 3.18.3 on an immutable in-memory tree of 14,390 checkout paths, including the symlink names. Parent directories were cached and file lifetimes were zero. Five alternating trials of 100,730 operations each gave median path open with `O_PATH` and close of 6.314 µs classic and 5.997 µs with the ring. Stat took 9.699 and 9.822 µs respectively. Server context switches fell by 23% and 29%, but latency ranges overlapped and the direction varied. This probe bypassed storage and the coordinator. We kept the existing transport.

A promising follow-up is to reuse path components where the kernel can prove the view is still valid. [CoFS](https://www.usenix.org/conference/fast26/presentation/wang-li) targets immutable container layers. [DFUSE](https://www.asafcidon.com/uploads/5/9/7/0/59701649/dfuse.pdf) moves lease checks into a modified kernel. Immutable snapshots and live writable names have different invalidation requirements. Any live optimization must pass the paused-reader rename test first.

#### Peer visibility, isolation and journal replay

Two Linux hosts exercised a shared writable project with 8 MiB per client. Cached misses turned into hits after peer creation and rename. We checked held descriptors, same-size replacements, size and mode changes, unlink, name reuse, searches, and twelve successive replacements. Separate tenants reused the same project and path names under different operating system accounts. Tests checked private sockets, state, indexes and search results before and after restart. The audit check found 203 distinct terminal request IDs with no dropped records.

With publication blocked, both hosts saw an acknowledged rename, mode change, truncate and 4,476 new bytes. Killing the coordinator forced disconnected lookups and searches to fail. The object store still held the old content. Replaying the 7,773-byte journal recovered the exact name, mode, length and bytes. After sync we checked the object independently and opened it again remotely. The parent remained at revision 9. This covers a process crash with the journal disk intact. Disk loss and simultaneous failures remain untested.

#### Same-host comparison with JuiceFS

We also ran [JuiceFS Community Edition 1.4.2](https://github.com/juicedata/juicefs/releases/tag/v1.4.2) as a separate benchmark tool. We verified the file contents after copying the tree. JuiceFS used local SQLite metadata, the same Floci instance, a 256 MiB memory cache, default metadata timeouts and no writeback option. The search processes and filesystem daemons shared one logical CPU. Metadata placement, kernel page caching, publication and visibility guarantees differ. These results characterize this configuration. They cannot rank managed services, other metadata engines or multi-node throughput.

A new series interleaved six repetitions per system on the same unmodified tree. The table shows median elapsed times. Both mounts produced the exact expected paths. No repeated search fetched any object data.

| Warm search | ext4 | Previous mount | New mount | JuiceFS |
| --- | ---: | ---: | ---: | ---: |
| Git grep | 51.80 ms | 915.84 ms | 624.85 ms | 1,676.01 ms |
| Ripgrep | 88.15 ms | 1,773.05 ms | 1,354.54 ms | 3,123.93 ms |

For one first pass after mounting, Git and ripgrep took 1.72 s and 2.47 s on the new mount and 6.40 s and 5.80 s on JuiceFS. The new mount fetched 237,996,426 bytes in 1,567 GETs and JuiceFS fetched 183,652,030 bytes in 14,263 GETs. This sample used 89% fewer requests and 30% more bytes. The proxy counted whole and ranged GET response bodies during the commands. Coordinator startup separately included a 65,536-byte tail request and a listing. A separate JuiceFS run with attribute, entry and directory entry timeouts set to zero took 13.73 s for warm Git and 34.84 s for warm ripgrep (six-run medians), despite zero data GETs. Turning off those timeouts increases local metadata work and does not make the two consistency models equivalent.

We then walked sorted paths, checked sizes, opened each regular file read-only and closed it without reading, and finally verified SHA-256 for every file. Each row is a separate pass over the tree, reported as the median of three interleaved trials in milliseconds. The first full-content pass still needed 104 GETs and 45,145,133 bytes on the new mount. Both subsequent passes and all three JuiceFS passes needed zero. A path-only search can finish before reading the end of a matching file.

| Operation across the checkout | ext4 | New mount | JuiceFS |
| --- | ---: | ---: | ---: |
| List and sort paths | 15.48 | 198.33 | 1,034.06 |
| Check sizes | 25.19 | 291.81 | 1,315.43 |
| Open and close | 46.02 | 644.38 | 2,438.95 |
| Read and hash all files | 183.41 | 1,121.63 | 4,102.25 |

We ran the public [JuiceFS bench](https://juicefs.com/docs/community/performance_evaluation_guide#juicefs-bench) command in disposable directories on each filesystem. These are three-trial medians in files per second. The benchmark writes, reads and stats the same files. We preserved system caches. [Its write loop](https://github.com/juicedata/juicefs/blob/v1.4.2/cmd/bench.go) skips fsync and ignores close errors, so use the separate recovery and sync results for durability.

```sh
SKIP_DROP_CACHES=true juicefs --no-agent bench --big-file-size 0 --small-file-size 4K --small-file-count 100 --threads 1 "$scratch"
```

| Operation | ext4 | New mount | JuiceFS |
| --- | ---: | ---: | ---: |
| Write 4 KiB | 31,770 | 1,312 | 540 |
| Read 4 KiB | 171,084 | 13,898 | 6,516 |
| Stat | 395,565 | 74,037 | 25,310 |

The published [JuiceFS and EFS mdtest comparison](https://juicefs.com/docs/community/mdtest) measures metadata calls against remote services with different hardware. [SPEC SFS software builds](https://www.spec.org/sfs2014/results/res2019q1/sfs2014-20181218-00055.txt) and [IO500](https://io500.org/submissions/view/838) stress broader workloads at scale. Their scores do not predict the time for one client to search this checkout.

### Coherent reads and search groups

We compared the [prior build](https://github.com/nessalabs/nessa-storage/commit/1128bc621e175370de661c0312781e51e41f839f) and the four changes on Linux. The verified checkout had 14,387 regular files in 2,167 directories and 182,631,278 file bytes. Three symlinks were excluded. Native measurements used the same bytes on ext4. We checked complete matching path sets against native tools and an independent byte scan. The OS page cache remained enabled.

#### Kernel and handle behavior

Linux starts relative FUSE validity timers when processing replies. A stalled reader could install an old reply after a grant expires. [Global dentry invalidation](../design/features/storage/resident.md) can also disturb nested mounts. Live entries and attributes therefore retain zero kernel lifetimes. Live file reads use direct I/O. An opted-in Linux attachment can assemble up to four adjacent ranges in its private anonymous file. The inode, generation, size and coverage must agree. A matching live grant or a coordinator check must still authorize the read. A bounded greedy search can miss a usable combination. The caller then validates or fetches normally.

A test on 48 real files populated adjacent 4 KiB ranges, reopened each file and read 4 KiB straddling the boundary. We compared the bytes to native files. The number of coordinator READ calls fell from 48 to zero. Median read time with a frame counter fell from 0.109 to 0.015 ms. Open and close each still used 48 requests.

[Ordered handle batching](../design/features/storage/reopen.md), introduced in protocol 6, combines up to four pending eligible operations without a batching timer. Each operation gets its own handle outcome and audit identity. The server remains responsible for open descriptors, detached bytes and locks. A purely local open cannot survive replacement while its reader is unreachable. Retaining closed handles would pin storage and consume descriptor slots. Upgrade both peers together.

Eight concurrent readers opened and released 280 descriptors. The previous build sent 560 handle requests. The current build sent 400, including 106 batches. Elapsed time in this small instrumented run was 0.32 s previous and 0.34 s current including a fixed 0.25 s drain. Ordinary Git combined just five pairs per warm scan. A separate cold Git kernel trace counted 140,758 FUSE calls including 97,256 lookups on each build.

#### Writes and indexing

We ingested 128 files (1,374,124 bytes) sampled from the checkout with one half sent as direct puts and the other half written through the mount. We synced, waited for idle publication and restarted before the first search. A previously unseen absent term took 333.28 ms and 65 GETs (2,087,739 bytes) on the previous build. With [write indexing](../design/features/storage/ingestion.md) it took 5.93 ms and zero GETs. The next term matched 82 files. It cost 63 GETs and 1,992,406 bytes on the new build. The prior build reused data fetched by the first search. The two queries together saved two GETs and 95,333 bytes. We checked an additional match across a 64 KiB boundary before and after a one-byte edit.

In this sample median direct put time was 21.04 ms previous and 20.03 ms current. Mounted write and close took 16.11 and 12.73 ms. Both ingestion runs made zero GETs. These timings include the command or session transport. Concurrent ingestion may skip index construction. An index failure can cost later reads. The journal remains authoritative.

#### Direct search

Each timed invocation started a CLI process. The server stayed up between searches within a trial. Native search used two ripgrep threads, fixed strings and whole-tree file names including hidden files, with ignore rules and memory mapping disabled. We compared a first broad literal matching 6,301 paths, its immediate repeats and 20 previously unseen absent literals in a trained view. The table gives median wall time in milliseconds. The three first-search trials and nine immediate repeats used alternating build order with variable CPU availability. The native comparison used ten scans. For the 20 absent literals we alternated native and both servers on one CPU. They all returned empty sets.

| Query | Native | Previous direct | Current direct |
| --- | ---: | ---: | ---: |
| Broad, first use | 144.83 | 7,500.88 | 9,096.92 |
| Broad, repeated | 144.83 | 28.44 | 46.63 |
| New absent literal | 122.26 | 33.78 | 17.87 |

[Window filters](../design/features/storage/groups.md) can skip work on new terms. For example, the 272-file test needed three metadata passes and 272 payload reads to train, then zero of either for a new negative. Uncertain windows still go through verification. The 20 new negatives cost zero GETs with either build. The savings here occurred without reducing object reads. The first broad search and its repeats were slower in this sample.

We also ran both binaries through a counting proxy against Floci. Counts include S3 range and tail GET response bodies. They exclude request and header bytes, listing traffic, uploads and client transport. Each service startup read another 65,536 bytes in one GET. These are emulator measurements. Provider bills and real WAN latencies can differ.

| Direct workload | Previous GETs | Current GETs | Previous bytes | Current bytes |
| --- | ---: | ---: | ---: | ---: |
| First broad literal | 1,186 | 1,186 | 194,981,562 | 194,981,562 |
| Immediate repeat | 0 | 0 | 0 | 0 |
| Next 35 distinct literals | 18,418 | 18,414 | 2,701,742,955 | 2,701,738,002 |
| Seven queries after restart | 3,182 | 3,182 | 500,342,258 | 500,342,258 |

The 35 searches saved just 4,953 bytes and four requests. The measured totals went from 59.0 to 123.0 seconds and the restart sample from 14.9 to 24.1 seconds. Machine contention varied during these sequential measurements. Peak server RSS during the 36-term run went from 185,028 to 197,368 KiB. After restart the private index covered 14,117 distinct content identities across all 14,387 paths. Its on-disk size went from 50,260,994 to 50,265,249 bytes, about 27.5% of the source bytes. The additional volatile group budget is a ceiling. It does not imply every window trains or that a positive query can skip verification.

#### Writable Linux mount

Git used two threads, fixed strings, a native Git database and two tracked subtrees with 40 matching paths. Ripgrep used the same broad query as direct search. Both builds enabled read delegations and a 256 MiB anonymous file cache. We pinned each tool, mount and coordinator to one virtual CPU and alternated the builds. The table shows medians of six warm trials. First use means the first invocation on a new mount. Ripgrep followed Git.

| Operation | Native ms | Previous ms | Current ms | Current GETs | Current body bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Git, first use | — | 6,892.93 | 7,935.23 | 746 | 95,140,216 |
| Git, warm | 104.97 | 1,585.40 | 1,677.47 | 0 | 0 |
| Ripgrep after Git | — | 9,924.08 | 10,120.23 | 816 | 142,843,224 |
| Ripgrep, warm | 148.16 | 3,251.10 | 3,465.24 | 0 | 0 |

The previous first Git scan cost 735 GETs and 94,973,298 bytes. Ripgrep after Git cost 805 GETs and 145,165,907 bytes. The six previous warm Git trials together added two GETs and 1,925,057 bytes. All warm ripgrep trials were free of object reads. Starting ripgrep alone on a fresh mount cost 1,611 GETs and 246,893,701 bytes previously and 1,616 GETs and 239,754,281 bytes now. Those single scans took 8.49 and 16.55 seconds. Range overlap and read-ahead can transfer more than the file set.

Warm scans in the alternating run regressed by 5.8% for Git and 6.6% for ripgrep. We also observed severe scheduling sensitivity when the mount, server and tool ran on separate virtual CPUs under load. Across three warm trials, Git ranged from 1.43 to 2.72 seconds previously and 15.69 to 43.99 seconds now. Ripgrep ranged from 3.69 to 21.37 and 54.69 to 70.98 seconds respectively. The median traced cold Git lookup rose from 20 to 99 microseconds. A single run under varying host contention cannot isolate queue overhead. Zero GETs still leave Linux lookup, per-open validation and thread handoffs on the critical path.

A second run used all six warm orderings of the previous version, current version and a separate experiment. The experiment held a single mutex for an ordinary request arriving at an idle queue. Median Git times were 1,395, 1,495 and 1,481 ms respectively. Ripgrep took 2,893, 2,896 and 2,814 ms. Native took 97 and 155 ms. Both current and experimental mounts used zero GETs on warm scans. The experimental ranges overlapped the current ranges for both tools. We left the extra dispatch path out. Git remains slower in both comparisons.

#### Two-host checks

Two Linux hosts used the same writable fork with 8 MiB read caches and a test relay. A separate tenant reused project, fork and path names under a different OS user. Tests covered the following cases.

* A read that crossed two retained ranges saw the new bytes after a same-size peer edit. An additional open and close left the first descriptor's lock intact. A paused reader observed the peer mutation on resuming. We checked names, sizes, modes, held descriptors and results through 12 replacement rounds.
* A search already in progress kept its original 12,503 matches through an overlapping edit. The next search saw 12,502. Positive and negative searches also changed correctly around edits, renames and removal.
* The foreign user could not access the socket, state, private index or mounted data. Independent results survived restart. Across the scoped logs, 243 distinct terminal request IDs had the expected tenant, project and fork. No drop was reported. OS user separation is a deployment requirement for this test.
* An idle relay connection returned an I/O error before fault injection. We reattached the remote mount and verified the starting view. We then blocked publication, paused object storage and checked an acknowledged rename, mode change, truncation and write on both clients. We killed the coordinator with 7,773 journal bytes pending. Disconnected metadata reads returned I/O errors. Fresh commands and an established session refused data. Object storage still held the old file. Replay restored the new name, executable bit and 4,476 exact bytes. Directory sync made the bytes independently readable through S3. A reattached peer verified the new view and search results. The parent stayed at revision nine. This covers process death with the journal volume intact. Losing that volume before publication remains outside the guarantee.

### Metadata latency and persistent postings

We compared the [prior build](https://github.com/nessalabs/nessa-storage/commit/1159422d33d53bf88449affde9a51692073b9118) with the [four changes](../design/features/storage/latency.md) on the same application tree. We verified 14,387 regular files, 2,167 directories and 182,631,278 file bytes against the source revision. Three symlinks were omitted. A native ext4 copy had the same files. The OS page cache stayed enabled. We compared complete results with a separate byte scan and native tools.

#### Directory timing

Directory grants start with an 80 ms client window and 160 ms of server protection. A metadata round trip of at least 80 ms requests 800/1,600 ms next time. Below 40 ms the client returns to the short class. The deadline starts before sending. A grant has to match the requested class and epoch. Late replies cannot authorize a hit. File grants keep the short timing. Mutable kernel TTLs remain zero. A writer recalls outstanding grants and waits for surrender or expiry. Slow or unreachable peers can delay a writer by up to the long protection interval for that grant. A coordinator waits 1,600 ms under the journal lock on startup, adding 1,440 ms to the old grace period. See the [clock requirements](#delegated-reads-on-a-live-checkout).

The following probes used a writable Linux attachment on a second host. The relay measured about 19 ms round trip. A separate run added 100 ms each way. Times are milliseconds. The repeat column uses the median of 32 consecutive stats of one file. The last column totals the second pass over 12 children of a listed directory.

| Path | First stat | Repeat stat | Repeat 12 children |
| --- | ---: | ---: | ---: |
| Native | 0.041 | 0.0033 | 0.044 |
| Previous relay | 32.06 | 0.119 | 14.07 |
| Current relay | 29.30 | 0.050 | 1.54 |
| Previous with delay | 443.67 | 446.10 | 8,108.09 |
| Current with delay | 225.39 | 0.011 | 1.08 |

These are bursts within a grant. Scheduling noise matters at this scale. The first delayed pass over 12 children still took 2,922 ms. Stopping the reader process while a peer changed size and mode took about 1,499 ms through the control channel. The resumed reader observed the new state.

#### Search timing and traffic

We alternated three pairs of local direct services, each with a fresh index and payload cache. These process timings exclude service startup. The last adjustment affects only mounted lookups. Native ripgrep used two workers with fixed literals, hidden files, text mode, no ignore rules and no mmap. Medians in milliseconds cover ten native trials, three fresh direct trials, nine immediate repeats and three of each later query. We measured GETs separately using a loopback proxy in front of Floci. Counts cover payload and metadata range and tail GETs, with response body bytes only. Headers, lists, uploads, relay traffic and real provider billing are outside these figures. Add one 65,536-byte GET for a fresh coordinator.

| Direct search | Native ripgrep | Prior | Current | Current GETs | Current bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| First broad literal | 199.89 | 5,022.73 | 5,131.62 | 1,186 | 194,981,562 |
| Immediate repeat | 199.89 | 26.46 | 30.03 | 0 | 0 |
| New term, 157 matches | 150.93 | 283.86 | 293.01 | 124 | 11,281,696 |
| New term, 46 matches | 165.67 | 119.63 | 109.54 | 41 | 2,371,554 |
| New term, absent | 160.47 | 33.50 | 39.69 | 0 | 0 |

The five distinct follow-up terms together took 4.62 s versus 4.87 s at the median. Across 35 unseen literals after the broad search, both builds used 18,418 GETs. Transfer fell from 2,712,865,764 to 2,701,742,955 bytes. The first sequential metered pass took 68.97 s versus 56.41 s previously. Repeating on the final binary during separate peer tests took 50.32 s with identical transfer and GET counts. Query mix and host load matter. These samples establish no general speedup.

The private index grew from 44,472,022 to 50,260,994 bytes (24.35% to 27.52% of file bytes). It covered all 14,117 content identities. The additional 13,554 signatures covered 94,379,852 source bytes. Seven queries after restart used 3,182 GETs and 500,342,258 bytes, down from 3,221 GETs and 504,589,067 bytes. They took 11.74 s versus 12.66 s after readiness. The final rerun took 8.54 s with identical traffic. The extra startup grace exceeds the first observed time saving. Rebuilding the inverted index from signatures keeps volatile slots out of persistent data. A candidate still requires verification.

#### Writable mounts

Both builds used Linux read delegations with a 256 MiB anonymous page budget. The benchmarks below used one local attachment and coordinator per build. Each tool got two fresh mounts per build. The repeat column uses six warm searches. Native medians cover ten runs. Git used a native Git database with the tested worktree and two subtrees. All 40 matches agreed. Ripgrep searched the whole tree for the same broad literal as the direct client. All 6,301 paths agreed. The last two columns give the minimum and maximum per fresh run, excluding startup.

| Tool | Native ms | Fresh ms | Repeat ms | Fresh GETs | Fresh body MB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Git previous | 104 | 5,082–5,468 | 1,671 | 742–748 | 95.04–95.06 |
| Git current | 104 | 3,495–4,241 | 1,467 | 753–754 | 95.31–95.34 |
| Ripgrep previous | 176 | 8,743–10,002 | 3,254 | 1,616–1,621 | 244.11–246.24 |
| Ripgrep current | 176 | 11,462–12,896 | 4,134 | 1,626–1,628 | 245.63–246.68 |

Each repeated Git run made zero or one GET, up to 1 MiB. Repeated ripgrep used zero GETs. The larger name cache costs memory. In these runs peak attachment RSS reached about 21 MiB for Git and 29 MiB for ripgrep, excluding the backing file. In a follow-up with both builds mounted at once we alternated six warm ripgrep runs per build. The medians were 4,125 ms previous and 4,014 ms current, with zero GETs. The ranges overlapped substantially (3,636–4,726 and 2,779–4,761 ms). The direction reversed across runs. There is no consistent ripgrep improvement.

A separate kernel trace with a 32 MiB page budget counted 140,758 FUSE requests in each Git pass. Of those, 97,256 were lookups. A separate frame counter at 256 MiB found 13,077–13,138 lookup requests reached the coordinator on warm Git searches before this change and 3,053–3,079 after. An intermediate build shifted the work to about 8,500 attribute requests. Refreshing the child attribute from the checked name hit brought that down to 214–234. There were still 8,698 opens and 8,698 closes per pass. The mount still pays for kernel transitions and validation even with resident bytes.

#### Failure and isolation checks

Two hosts exercised the same fork. A search already delivering results kept its original 12,503 paths through a peer edit. The next returned the updated 12,502. Audit order confirmed the write finished during delivery. Two earlier attempts missed the intended overlap and hit the delivery timeout. The client rejected the incomplete response. A separate readiness signal coordinated the final run without changing deadlines.

Checks also covered same-size writes, negative names, held file and directory handles, replacement, permission bits and 12 rename cycles. Distinct Unix users could neither open one another's sockets nor read their private indexes. Overlapping names returned only the expected tenant's matches before and after a tenant restart. We checked scoped events for request ID reuse and test marker disclosure. These checks exercise local identity and private state. Hosted authentication and bucket IAM remain separate work.

With publication blocked, a writer acknowledged a rename, mode change, truncation and 4,476 bytes in the journal. We killed the coordinator. Both mount and direct reads failed closed. The old published bytes were still visible in object storage before recovery. Replay from the same disk restored the exact name, mode and contents on both hosts. We verified the stored bytes after fsync and checked that the parent stayed at revision 9. This tests process death with the journal intact. Permanent disk loss and live object stores require separate testing.

### Metadata validation and search costs

We compared [the preceding build](https://github.com/nessalabs/nessa-storage/commit/b60706c6ed42bbe879d647c0ab4c4e367cd1e699) with the [four changes](../design/features/storage/density.md) on a Linux VM. The tree held 14,387 regular files, 2,167 directories and 182,631,278 file bytes from one application checkout. Three symbolic links were excluded. We verified the regular files against Git and compared complete matching path sets against an independent byte scan and native ripgrep. No project contents or query strings are required to interpret these measurements.

#### Where time went

These are elapsed milliseconds. Native ext4 benefited from the OS page cache. The direct client ran in a new process per invocation with a local coordinator and Floci. A fresh coordinator started with no search index or payload cache. We alternated the two builds over three pairs, taking the median of three initial searches, nine immediate repeats and three runs of each subsequent literal. Native literal medians use ten runs. Timing runs used the emulator directly. We counted S3 bodies separately through a proxy.

| Workload | Native | Previous | Current |
| --- | ---: | ---: | ---: |
| First direct literal, 6,301 paths | 107.05 | 3,233.87 | 2,671.21 |
| Immediate repeat | 107.05 | 19.62 | 20.08 |
| Different literal, 157 paths | 83.93 | 138.59 | 155.46 |
| Different literal, 46 paths | 80.85 | 68.08 | 76.62 |
| Different literal, absent | 85.06 | 22.99 | 28.29 |
| Different two-byte literal, 5,595 paths | 99.35 | 1,366.11 | 1,339.22 |
| Warm Git grep on a writable attachment | 72.45 | 1,403.97 | 1,003.14 |
| Warm ripgrep on a writable attachment | 108.48 | 2,779.23 | 2,557.28 |

The first direct query used 1.87 coordinator CPU seconds at the median, down from 2.23. The five follow-up terms together took 2.63 s versus 2.59 s previously. In an earlier trial deferring chunk filters as well as trigram rows raised the cost of large candidates. Retaining chunk filters immediately reduced the five-term total from 3.13 s to 2.83 s in that comparison. The new policy reduces initial work. A change of query can still cost more. Host load varied, and the small repeat differences are within the observed spread.

Writable runs used a 256 MiB client budget with delegations, a metered coordinator and two fresh mounts per build in alternating order. The mount code was unchanged across the two rounds of direct indexing adjustments. Git used a separate native Git directory and two worktree subtrees, returning 40 paths. Ripgrep scanned all files as bytes with hidden paths included and ignore rules disabled. Both used two workers. Warm medians use six Git and five ripgrep samples per build. Six warm Git runs together needed three GETs and 2,973,633 bytes on each build. The five warm ripgrep runs fetched zero bytes. First mounted Git medians were 4.82 s and 4.72 s, with 779 and 782 GETs in the new runs. First mounted ripgrep medians were 8.27 s and 6.97 s, with 1,597 and 1,589 GETs in the new runs. Native medians used ten and six samples respectively. The warm attachment remains substantially slower than native disk.

Linux FUSE traces of the same Git workload showed 246,712 requests before and 140,758 after. Attribute requests fell from 114,661 to 8,705. Component lookups held at 97,256. Zero live validity protects readers after a peer mutation or a pause. A positive kernel lifetime would start when a delayed reply arrives. An immutable revision has no such race. On that mount, 5,000 lookups of the same missing name went from 5,000 FUSE requests to one, taking 138 ms and 10 ms in traced runs.

#### Transfer and storage

The meter counts range and tail GETs and their response bodies. It excludes list responses, protocol overhead, uploads and replies to clients. Each fresh service also read a 65,536-byte tail at startup. Floci measures transfer volume in this setup. A provider’s latency, minimum billing units and invoice can differ.

| Direct workload | Previous GETs | Current GETs | Previous bytes | Current bytes |
| --- | ---: | ---: | ---: | ---: |
| First broad query | 1,240 | 1,240 | 206,427,400 | 206,427,400 |
| Immediate repeat | 0 | 0 | 0 | 0 |
| First use of each of 35 further literals | 19,104 | 19,146 | 2,834,583,849 | 2,840,401,872 |
| First absent literal after restart | 17 | 17 | 3,447,508 | 3,447,508 |
| Following selective literal after restart | 128 | 143 | 12,668,625 | 13,605,771 |
| Three eligible sparse groups in the checkout | 6 | 3 | 77,987 | 89,488 |
| Controlled sparse read on a separate fixture | 2 | 1 | 65,536 | 66,560 |

The mixed workload included short, common, selective, absent and multibyte literals. GETs increased 0.22% and body bytes increased 0.21% across those 35 new terms. We also looked for ten consecutive paths with both end files larger than 300 bytes and at most 64 KiB, and eight inner paths within the gap limits. All three qualifying groups saved a GET each after warming the inner decisions. The extra 11,501 bytes bought three fewer requests. This deliberately selected test measures savings when a merge is possible. The mixed workload is the better indication of frequency. Combining two exact reads in the separate fixture cost 1,024 extra bytes and saved a GET. A second search needed no GETs. A cheaper individual batch does not establish lower total egress. Keep dense reads on their adaptive path. Measure provider costs before adjusting gap budgets.

The disposable file shrank from 60,249,806 to 44,472,022 bytes, from 32.99% to 24.35% of source size. Both covered all 14,117 unique content identities. This measures filters and framing separately from payload caching. Hot summaries still use their original widths. Folding every size gave a smaller 32,331,893-byte file but raised that post-restart selective read to 25,602,347 bytes. Keeping full precision above 64 KiB recovered most of that difference. See [search and tenancy](search-and-tenancy.md) for runtime budgets and fallback costs.

#### Cross-host checks and limits

Two Linux VMs used the same live fork. One client connected through a private relay. An in-progress search returned the original 12,503 paths after a same-size edit. The following query returned exactly the current 12,502. An earlier run deliberately withheld output long enough to hit the delivery timeout. The caller received an error without terminal success. Repeating the race with the edit synchronized to the first output verified both complete lists.

The relay exceeded the 80 ms client window. Repeated remote metadata checks had a 1.36 s median and failed our expectation of a warm cache. We retained the original timeout, reopened the verified state and continued the pause and replacement checks. We also reversed the test. A reader beside the coordinator had a 0.014 ms median for repeated metadata. We paused it, wrote from the remote host and changed the mode. After resume it saw current bytes, size, execute status and removal. The slower direction also passed a suspended reader, a detached file handle, pinned listings, rename, unlink and twelve replacements. These timings describe the relay used in this test. A faster path between compute and storage matters.

We blocked a revision PUT and paused Floci. A peer confirmed the acknowledged rename, executable mode and 4,476 bytes. We killed the coordinator. The disconnected mount, direct command and established session refused to serve stale state. The published file still held its prior bytes before recovery. Replaying the 7,773-byte pending journal restored the edits, directory sync published them and both hosts verified the recovered view. The parent stayed at its original revision. This exercise assumes the coordinator's state disk survives.

Two tenant roots used matching project, fork and file names, separate state directories and distinct Linux users. The marker bytes and search results stayed separate on restart. Each user was denied access to the other's socket, lock and search index. A separate check denied a foreign user listing, metadata and content through a traversable mount parent. We checked 266 distinct request IDs, expected scope and absence of test markers in audit logs. This covers local process separation with a trusted operator. The emulator does not test provider IAM, service authentication or a production network boundary.

### Selective search and scoped coordinators

The [plan](../design/features/storage/scope.md) covers the [implementation](https://github.com/nessalabs/nessa-storage/commit/48a104441a754738ba2ba372d9f20a8c6bc7f50a). See [algorithms and memory budgets](search-and-tenancy.md#cost-of-exact-search) for the trade-offs. These Linux measurements use Floci. They do not predict provider latency or bills.

Native files and nine S3 revisions held the same checkout. We verified Git blob identities and modes for 14,387 regular files in 2,167 directories totaling 182,631,278 bytes. We excluded three symbolic links. An independent byte scan and native ripgrep agreed on all 36 literal queries. We checked complete matching path lists, including hidden and binary files.

#### Search latency and transfer

Three pairs of fresh coordinators alternated the [previous build](https://github.com/nessalabs/nessa-storage/commit/87f6e8c1af491ddd543be6d512380cd0ebee648f) and the updated search engine. Each coordinator had one CPU. Clients ran on a separate CPU. Native ripgrep used two threads, fixed strings, no ignores and no mmap. Native timings are medians of five runs on an existing tree. The first search used empty application caches. OS and emulator caches remained warm. We took the median of nine hot repeats per direct build and three runs for each other direct row. A separate run measured object traffic.

| Workload in order | Native ms | Previous direct ms | New direct ms | Previous → new S3 MB |
| --- | ---: | ---: | ---: | ---: |
| First search, 6,301 matches | 120 | 2,524 | 2,886 | 194.98 → 194.98 |
| Repeat same term | 120 | 19.7 | 18.8 | 0 → 0 |
| New term, 157 matches | 102 | 142 | 160 | 18.75 → 11.54 |
| New term, 46 matches | 77 | 79 | 59 | 7.22 → 2.37 |
| Absent literal | 77 | 21 | 18 | 0 → 0 |
| Common term, 3,417 matches | 85 | 961 | 1,000 | 127.10 → 113.26 |
| Two bytes, 5,595 matches | 117 | 1,186 | 1,307 | 176.58 → 175.12 |

Counts cover range and suffix GET bodies after startup, including index traffic. They exclude headers, writes and client output. Across 35 distinct subsequent terms the payload fell from 3,151,899,464 to 2,708,214,968 bytes (14.1% less) while requests rose from 17,385 to 18,385 (5.8% more). Eviction can turn a repeated term into a miss. The first scan cost about 14% more time with the extra indexes. The five fresh terms in the paired runs together took a median 2.53 s versus 2.43 s before. A remote backend with high per-request costs can favor larger transfers. Measure range coalescing under multiple request latencies before choosing a provider-specific policy.

The optional on-disk index used 60,249,806 bytes, 33.0% of source size. Its 14,117 distinct summaries covered all 14,387 files, including 352 chunked files. A summary records facts about content without storing the original bytes. After restart the first absent query still loaded 3.44 MB of metadata. In the metered run peak coordinator RSS rose from 150.1 to 180.4 MiB. File sizes, redundancy and eviction will change those ratios on other trees.

In a separate 8 MiB file, we displaced the payload with 40 MiB of other reads between searches. A literal spanning a 64 KiB boundary needed one 131,072-byte GET, down from eight GETs totaling 8,388,608 bytes. Other positive terms took 65,536–196,608 bytes. Both versions read all 8 MiB on first use. This synthetic example isolates the chunk index. Compressed media can behave differently.

#### Writable mounts and Git

We enabled read delegations on fresh Linux attachments and ran the same full-tree ripgrep twice per budget. The ratio compares allocated memfd blocks after the second pass with source bytes. It cannot tell how many distinct files are resident. Avoided transfer compares the second pass with the first at that budget. A partial file can suffice for a path match.

| Client budget MiB | Allocated / source | Repeat seconds | Repeat GETs | Repeat S3 MB | Transfer avoided |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0% | 20.94 | 1,543 | 238.27 | 1.4% |
| 8 | 4.6% | 13.44 | 1,508 | 236.28 | 4.4% |
| 32 | 18.4% | 13.04 | 1,314 | 203.38 | 17.6% |
| 64 | 36.7% | 11.16 | 1,104 | 144.29 | 41.6% |
| 128 | 73.5% | 9.31 | 449 | 58.70 | 75.9% |
| 256 | 96.7% | 6.76 | 0 | 0 | 100% |

Two-thread Git grep used an external Git index and the working tree. We verified all 40 matching paths against native files. The direct command used the same literal and two directory scopes. It has no Git index or ignore semantics. These development runs include a local traffic meter on object-backed paths. We measured parent reuse before the final tracing and planner refinements.

| Access path | First run ms | Repeat ms | Last run S3 MB |
| --- | ---: | ---: | ---: |
| Native Git | 93 | 59–69 | 0 |
| Previous writable mount, 32 MiB | 7,129 | 5,934–6,101 | 59.91 |
| Writable mount with parent reuse, 32 MiB | 5,090 | 4,910–5,326 | 60.94 |
| Writable mount, 256 MiB | 6,287 | 3,944–4,205 | 0 |
| Pinned snapshot | 1,316 | 150–168 | 0 |
| Direct search | 2,321 | 12–14 | 0 |

Separate kernel traces before and after parent reuse both recorded 246,712 requests, including 114,661 attribute checks and 97,256 lookups for 8,698 opens. Reusing a parent saves work within a request. It leaves the kernel request count unchanged. These single sweeps are noisy. The timing difference cannot be attributed entirely to that optimization. The snapshot permits kernel caching because its revision stays fixed. Use live access for pending edits and writes.

#### Isolation, tracing and crash recovery

Two coordinators with different OS owners used the same project, fork and file names under two tenant prefixes. Each returned its own bytes and matches through restart. Each account received permission errors on the other's socket, lock directory and index. Clients ran without storage credentials. A separate same-account scenario checks foreign state refusal. Test real provider IAM and isolate workers before offering access to untrusted clients.

On fresh scopes we compared five direct searches followed by three Git searches with a 256 MiB attachment. Default tracing wrote 1.91 MB versus 75.86 MB with full mount events. We observed no queue drops. Negative lookups still produced failure records. Repeating the 40-match search on the final scoped build with default logging took 16–18 ms directly and 4.62–5.49 s through writable Git. The logs are best-effort diagnostics and cannot ensure durable audit retention.

Two Linux hosts used one coordinator over a private test bridge. One streamed search retained its initial 12,503 paths through a same-size peer edit. The next returned all 12,502 current paths in order. Leaving the stream blocked past its write deadline failed the command. Clients must discard partial results. We checked positive and negative searches, held handles, suspended readers, rename, replacement, unlink and 12 rounds of changes in size and mode.

We blocked publication of a rename, paused the emulator, acknowledged a mode change and 4,476 new bytes, then killed the coordinator. Disconnected clients received errors. Object storage still had the old file before recovery. With the original journal disk intact, both hosts recovered the new name, mode and exact bytes. Directory sync and a fresh S3 read confirmed publication. The parent stayed at revision 9. Loss of the journal volume before publication remains outside this guarantee.

### Live reads and reusable search indexes

The [earlier plan](../design/features/storage/sweep.md) covers read authority, storage bounds and failure handling. The [research note](search-and-tenancy.md) compares database designs, search indexes and the proposed customer boundary.

We compared [the prior release build](https://github.com/nessalabs/nessa-storage/commit/b3ccf6793dcc591763c0ecf600375e13a21276c8) and [the new source](https://github.com/nessalabs/nessa-storage/commit/9ab66646a9ef16eee74f66a8b6b9226befb9674c) on the same Linux host. A real checkout provided 14,387 regular files, 2,167 directories and 182,631,278 file bytes. We checked the paths, modes and Git blob identities and excluded three symbolic links. All data searches included hidden and binary files. A byte scan and native ripgrep agreed on the matching path sets for all 36 literals. The writable project used the same files in nine revisions on local Floci. Counts below are successful S3 range and suffix response body bytes after startup. They include index traffic and exclude headers, writes and client output. They measure neither a cloud bill nor WAN performance.

#### Where mounted searches spend time

Two-thread ripgrep listed 6,301 paths. We used fixed strings with no ignores or mmap. The metadata and payload caches started empty on each mount. First mounted scans are single samples. Subsequent rows report medians from alternating previous and new builds. Each mount client, coordinator and application had one logical CPU. The native reference had the same application affinity. This check did not flush the host page cache.

| Client | First scan, seconds | Repeated scan, seconds | Repeated GET payload, MB |
| --- | ---: | ---: | ---: |
| Native ext4, five-run median | — | 0.120 | — |
| Previous, 32 MiB | 14.54 | 12.66 | 204.16 |
| Current, 32 MiB | 12.29 | 11.65 | 202.31 |
| Previous, 256 MiB | 17.66 | 11.98 | 0 |
| Current, 256 MiB | 15.59 | 8.27 | 0 |

Each 32 MiB median covers three repeats and each 256 MiB median covers four. Traffic came from separate metered scans. A separate unpaired 32 MiB run reversed the timing result (13.37 s previous, 18.07 s current). On a two-directory Git grep using the same external index, 40 matches took 69 ms on native disk, 5.22 s previously and 5.55 s now with 32 MiB, averaging two runs each. Host variance is substantial. These samples establish no general Git speedup.

The first kernel traces recorded 483,137 and 483,138 requests. Both included 214,381 GETATTR, 179,096 LOOKUP, 37,827 READ and 14,387 each of OPEN, FLUSH and RELEASE. Kernel permission and freshness checks dominate the request count. In separate 256 MiB socket traces, coordinator requests fell from 117,350 to 104,546 on first use and 118,080 to 51,881 on repeat. READ calls reaching the coordinator on repeat fell from 37,827 to zero. The client checked generation and length against a current read-only open. Every open and close still reached the coordinator. Linux still had to cross the FUSE boundary, even with zero object downloads.

#### Direct literal search

Each unmetered build ran three fresh coordinators in alternating order with one CPU each. These are median one-shot command times including setup and path collection. The initial term ran once per coordinator followed by three repeats each. Each other term ran once per coordinator after that warm-up. Native times are medians of five ripgrep invocations. The native program and direct client both return paths. The direct client can use the project index. Metered runs used a separate loopback proxy.

| Search | Matches | Native ms | Previous ms | Current ms | Previous MB | Current MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Initial | 6,301 | 120 | 1,872 | 2,178 | 194.98 | 194.98 |
| Exact repeat | 6,301 | 120 | 18.2 | 16.5 | 0 | 0 |
| New term | 157 | 98 | 142 | 137 | 17.73 | 18.75 |
| New rare term | 46 | 89 | 57 | 61 | 6.16 | 7.22 |
| New absent term | 0 | 91 | 18 | 30 | 0 | 0 |
| New common term | 3,417 | 101 | 953 | 861 | 126.96 | 127.10 |
| New two-byte term | 5,595 | 102 | 1,392 | 1,214 | 191.41 | 176.58 |

Creating the index cost time on the first scan and 60,249,806 bytes in the coordinator's private directory. Each of two new eight-byte versions appended 126 bytes of index data. After a restart the first absent-term search needed 17 GETs and 3,444,387 bytes for metadata, down from 1,186 GETs and 194,981,562 bytes. It took 70 ms versus 2,814 ms through the proxy. These times start after the coordinator opens its socket. They exclude replay and startup grace. Removing seven bytes from a test index caused a complete scan with correct results. A foreign project’s index also resulted in a miss. Both files stayed untouched.

Across 21 new literals after warm-up, the previous coordinator requested 1,399,887,998 bytes in 8,402 GETs. The new one requested 1,344,480,769 bytes in 8,090 GETs. Nine individual searches downloaded more, with the largest increase at 6.96 MB. A separate 14-term workload focused on short queries went from 2,606,126,867 bytes in 15,900 GETs to 1,807,418,695 bytes in 9,295 GETs. One term increased by 2,675 bytes. This workload also includes a six-byte control. The exact byte map answered a new one-byte query with 12,502 matches in 30 ms and no GETs. A popular pair of queries still needed zero GETs after the 14 intervening queries. The previous cache had to fetch 320.22 MB again.

The first parallel prototype increased transfer. Its workers raced a packed window fill, requesting 59 additional ranges totaling 1,719,302 bytes on the initial scan. The storage adapter now identifies reads that can overlap without disturbing the same window or chunk prediction. In a control build with parallel candidate dispatch disabled, every GET count and payload total matched the final build across the initial scan, repeats and 21 new terms. Under local emulator latency the change in total times across two runs per setting with three coordinator CPUs was small (4.81 s serial and 4.75 s concurrent on average). With a 10 ms artificial delay before each range or suffix response body, the 157-match term averaged 1,351 ms serial and 1,055 ms concurrent over two runs each. The 3,417-match term averaged 10.58 s and 9.45 s. All six operations in that sequence had identical request and payload totals across settings. A delayed proxy omits real network bandwidth limits, retries and provider behavior.

#### Peer and recovery checks

Two Linux machines attached to one writable fork with 8 MiB caches and read delegations. We paused consumption of a 12,503-path search after its first output. A peer overwrote and synced one file. The original stream finished with the old ordered set. The next invocation matched all 12,502 remaining paths. We checked same-size replacement, open handles, reopen, suspended readers, rename over an existing file, unlink, modes, 12 replacement cycles and repeated queries on one connection.

With publication blocked and the emulator paused, the peer observed an acknowledged rename, mode change, truncate and 4,476 bytes. We killed the coordinator. Both stat calls failed with EIO. Direct and persistent session requests failed. Floci still contained the earlier published bytes before replay. The same journal recovered the exact path, mode and bytes. Directory fsync published them. The recovered one-byte search matched all 12,502 paths and the parent remained at revision nine. This checks process loss with the journal intact. It does not simulate losing that disk or establish customer isolation.

### Indexed search and sessions

The initial [search plan](../design/features/storage/indexed.md) introduced per-content byte summaries, scan-resistant admission and [agent sessions](../README.md#keep-an-agent-connection-open). This earlier experiment measured a 60 MiB in-memory five-byte filter that disappeared on restart. See [the current experiment](#live-reads-and-reusable-search-indexes) for the updated short-term filters, memory budget and recovery rules.

#### Time and transfer for literal searches

We compared release builds against [the previous implementation](https://github.com/nessalabs/nessa-storage/commit/2985f1c2701e9cd8ad547eeca90cb900ac584feb) on one four-vCPU Linux host using the same tree of 14,387 files, 2,167 directories and 182,631,278 bytes. We excluded three symbolic links. A separate manifest check verified paths, Git blob IDs and executable bits. We compared every result set against a byte-by-byte file search and ripgrep on ext4. The native command used `rg --no-config -j 2 --no-ignore --hidden --no-mmap --text -l -0 -F -- "$term" .`. The direct command used `nessa-storage search --null -- "$term"`. Caller, coordinator and mount each had a separate CPU affinity. Both commands include process startup and collecting and sorting paths.

We alternated which build ran first across four pairs of fresh coordinators. Each ran the same full-tree query, three repeats, then five previously unseen literals. The table gives median elapsed milliseconds, with five runs per term on the native filesystem. Fresh means empty application search state. The ext4 and Floci storage layers could both have warm OS pages. A separate loopback counter measured range and suffix GET bodies from Floci, excluding startup, headers and other traffic. Transfer is in decimal MB. The first command included building filters. An exact repeat skipped all object reads in both builds.

| Query | Matching files | Native ms | Previous ms | Indexed ms | Previous MB | Indexed MB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| First full search | 6,301 | 124 | 1,681 | 1,869 | 194.98 | 194.98 |
| Same query again | 6,301 | 124 | 17.6 | 17.7 | 0 | 0 |
| New term | 157 | 111 | 1,728 | 149 | 191.41 | 17.73 |
| New rare term | 46 | 104 | 1,976 | 72 | 191.41 | 6.16 |
| New absent term | 0 | 106 | 1,735 | 21 | 191.41 | 0 |
| New common term | 3,417 | 114 | 1,427 | 952 | 191.41 | 126.96 |
| New two-byte term | 5,595 | 117 | 1,439 | 1,471 | 191.41 | 191.41 |

The first search took about 11% longer. Median coordinator CPU time rose from 0.72 to 1.05 seconds. Peak coordinator RSS in the unmetered sequence rose from about 75 to 130 MiB. For the 46-match search, coordinator CPU fell from about 865 to 35 ms and the new build needed 36 GETs. Broad queries still spend much of their time reading and checking candidates.

Across 21 distinct new full-tree terms after the first search, the previous build fetched 4,019,528,163 bytes in 24,507 GETs. The indexed build fetched 1,399,887,998 bytes in 8,402 GETs, a 65% reduction in payload on this mix. Median transfer fell from 191.41 to 58.96 MB. These totals exclude the initial scan and exact repeats. They measure object reads inside a local emulator. They cannot predict a provider bill. In a separate run the next full-tree query fetched only eight bytes after creating an eight-byte file and again after replacing it with different bytes of the same length. Each put incurred around 20 KB of additional metadata reads.

#### Writable mounts and memory pressure

Full-tree ripgrep on a live mount still opens and reads the files. It cannot pass its query to the coordinator. We kept the same zero live metadata timeouts, read delegation option and validation requirements in both builds. Each mount started fresh. The following counts are from a separate metered run, with one immediate repeat of the 6,301-match query.

| Anonymous pages | Previous repeat GETs | New repeat GETs | Previous MB | New MB |
| --- | ---: | ---: | ---: | ---: |
| 8 MiB | 1,536 | 1,497 | 243.15 | 237.12 |
| 32 MiB | 1,530 | 1,327 | 243.88 | 201.79 |
| 256 MiB | 0 | 0 | 0 | 0 |

In two unmetered rounds in opposite build order, first scans at 32 MiB took 11.90 and 15.02 seconds with admission, versus 19.13 and 13.07 seconds previously. Median repeat times across five runs were 10.88 and 16.71 seconds respectively. The client still made about 488,000 read system calls per repeated scan. Even when a 256 MiB cache eliminated GETs, the metered repeat took 10.74 seconds. Reducing remote bytes alone cannot close the gap with ext4.

Treat timing differences as estimates. Host speed varied sharply. We hardened JSON input handling after the paired comparison and reran the result checks. Transfer counts matched for the same direct query sequence. In that separate run, the first mounted scan took 43 seconds and repeats about 16 seconds. The direct first search took 3.35 seconds and the repeat median was 26 ms.

#### Session latency and recovery

Using identical JSON path output for a 157-match query, we alternated one-shot and persistent clients for 11 warm calls each. Median times were 22.7 and 21.4 ms on one machine. Across two Linux hosts with a private authenticated relay they were 287 and 73 ms. Both clients parsed and compared all paths. The persistent client reused its connection and process. A new handshake over a different network will have different costs.

A session stayed open while a peer edited, renamed, unlinked and replaced files. We checked positive and negative results, equal-size writes, an open descriptor, an interrupted reader and twelve replacement rounds. We blocked a revision upload, paused Floci and journaled a rename, mode change and 4,476 bytes. Both clients saw the pending state. After killing the coordinator, the open session, a new direct command and the disconnected mount refused reads. Floci still held the older bytes before recovery. After replay both hosts agreed on the file, permissions and content. A fresh session returned the recovered result. Directory sync and a store read confirmed the exact bytes, with the parent still at revision 9. This covers process loss with an intact journal disk.

The [provider checks](../README.md#check-an-object-storage-provider) passed on the pinned Floci emulator. The retry scenario reissues a conditional creation after success and keeps the receipt for validation and safe cleanup. It simulates the retry decision without dropping a network packet. The separate crash test interrupted a real upload to the emulator. Live provider behavior, billing, host disk loss and native macOS performance remain unverified.

### Live searches and read-only snapshots

Use `project attach` for editing the current state. Use [a snapshot](../README.md#mount-a-published-revision-for-reading) when the entire job should see one published revision. The same distinction applies to source files, media and ordinary directory trees.

#### Why the two mounts differ

A live reader can stop running while a peer replaces a file. A positive kernel timeout on that name could outlive the coordinator's permission to reuse it. Keep direct I/O and zero kernel metadata lifetimes for live mounts. The [coordinated Linux attachment](../design/features/storage/density.md) enforces owner access and checks current mode. Other mounts retain kernel permission checks. A snapshot cannot change roots. It can keep pages across opens, retain names and attributes for 60 seconds, cache confirmed Linux misses for the same interval and use Linux directory caching. On supporting Linux kernels the first file open negotiates handleless reads. Other kernels use explicit handles. The kernel can reclaim cached pages. A snapshot does not guarantee offline access.

The [FUSE study at FAST ’17](https://www.usenix.org/conference/fast17/technical-sessions/presentation/vangoor) and the [Linux I/O modes](https://docs.kernel.org/filesystems/fuse/fuse-io.html) motivated measuring kernel requests separately from the store. In one trace of the preceding live build, Git made 253,201 FUSE requests. Lookups and attribute checks accounted for 211,923, compared with 8,699 reads. In a separate instrumented run Git took 5.99 seconds. We measured 49,065 client exchanges totaling 3.80 seconds, including 1.67 seconds in object GETs. Waiting for the coordinator state lock totaled 5.87 ms. These intervals can overlap. The coordinator lock matters for competing clients but explains little of this single-client search.

A full ripgrep scan still made 483,137 requests on the new live mount. Lookups and attribute checks accounted for 393,477. The four mount threads spent about 41% of combined mount and coordinator CPU samples in the kernel's task switch routine. A warm snapshot needed just 4,336 requests, all directory opens and releases. The warm Git trace needed 3,249. One live worker in place of four did not speed up a separate small scan. Keep the existing worker count.

#### Work while a read or upload waits

The coordinator pins an immutable view and generation, resolves the file and reads outside the operation lock, then rechecks the session and fence. A concurrent edit can complete first. Only a matching handle and generation can earn reuse. One connection still carries one ordered stream.

One publisher owns a durable attempt at a time. It releases the operation lock during upload and remote validation. New journaled edits survive adoption. A background tick handles one attempt. Sync and shutdown wait through the selected generation. A synchronous overwrite first resolves an older attempt so a competing edit cannot cancel the overwrite before publication. On an ambiguous reply, retry requires checking the attempted revision and latest head. A failed check preserves the attempt. A conflicting head stops service. See the [publication states](state/projects.md#live-reads-and-publication) and [ordering cases](../design/features/storage/parallel.md).

A two-host test paused a reader across a peer append and mode change. It checked rename, replacement, old descriptors, unlink, name reuse and twelve more replacements. We then held a revision PUT, paused the emulator and changed the renamed file from the remote host. The peer saw its executable bit and all 4,476 acknowledged bytes before the coordinator was killed. Disconnected probes returned I/O errors. Storage still had the old bytes. After journal replay both hosts saw the correct name, mode and content. A directory sync followed by a direct read verified publication. This test kept the coordinator disk intact.

#### Search timings on the same checkout

We used 14,387 regular files, 2,167 directories and 182,631,278 bytes from a real source tree. The working trees omitted Git metadata and three symbolic links. We checked all paths, executable bits and Git blob IDs against native ext4. Git searched two directories, with and without a shared external Git index, and returned the same 40 paths. Ripgrep searched all regular files with a fixed literal, including hidden, ignored and binary files, with memory mapping disabled. It returned 6,301 paths, checked independently against the bytes.

Each tool used two threads on one CPU. The mount and coordinator used separate CPUs on the same four-CPU Linux host as Floci. The snapshot could use those two CPUs. Each series alternated mount order and ran the same sequence of searches. Results below are medians in milliseconds across eight repetitions after a full read. The live payload cache is smaller than the checkout. Repetition does not put the entire project in that cache.

| Search | Native ext4 | Previous live | New live | Snapshot |
| --- | ---: | ---: | ---: | ---: |
| Git without index | 61.5 | 2,492.8 | 2,318.9 | 84.6 |
| Git with external index | 49.4 | 2,084.2 | 1,954.7 | 68.4 |
| Full ripgrep | 107.0 | 4,817.9 | 4,895.6 | 128.5 |

A separate first search on a fresh snapshot took 647 ms for Git without an index. Ripgrep immediately afterward took 778 ms and could reuse that first search. The new live mount took 3,408 and 5,955 ms in that sequence. These are single observations on a local emulator. Both live Git medians improved by about 6–7%. Live ripgrep was 1.6% slower by median. Its runs ranged from 4.17 to 5.33 seconds, versus 4.55 to 5.61 seconds previously. There is no clear ripgrep speedup here.

#### Object bytes and request counts

Pack changed whole files up to one 64 KiB chunk in path order before larger files. This retains the old index format, existing offsets for referenced data and chunk deduplication. Grouping just the files up to 16 KiB almost doubled GETs in an earlier Git experiment because medium neighbors lost useful locality. Keep 16 KiB as the threshold for initiating a speculative window. Old uncertain publications must match the complete expected root for one of the two packing orders. A matching subset of paths is insufficient.

A separate loopback relay counted range and suffix GET responses after mount startup. Each mount ran Git without an index, then ripgrep. The second search can reuse state. These are response body bytes, excluding headers, transport overhead, credentials and startup. The provider's bill depends on network placement and pricing.

| Mount and search | GETs | Body bytes |
| --- | ---: | ---: |
| Previous live Git | 752 | 102,676,580 |
| New live Git | 708 | 95,567,875 |
| Previous live ripgrep | 1,569 | 251,625,701 |
| New live ripgrep | 1,556 | 241,239,489 |
| Snapshot Git | 781 | 101,621,894 |
| Snapshot ripgrep | 915 | 194,044,763 |
| Repeat live Git | 516 | 73,792,671 |
| Repeat live ripgrep | 1,537 | 243,007,652 |
| Repeat snapshot Git | 0 | 0 |
| Repeat snapshot ripgrep | 0 | 0 |

The first snapshot Git scan used more requests than either live version. Warm snapshot reuse depends on available kernel memory. The live scan still transferred more than the file bytes. A full-tree scan can revisit evicted windows, fetch unused neighbors and read index pages. [S3 range requests](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html) avoid downloading entire objects but can still amplify traffic.

### Delegated reads on a live checkout

A mount retains one range of at most 1 MiB in memory. The first read gets the bytes, generation and file length together. Repeating a read within that range on the same handle normally asks the coordinator to check access and generation. An unchanged file needs only a confirmation. The client checks the exact expected length through EOF before keeping any reply. A short payload inside the file, an inconsistent length for a generation or an invalid sequence closes the connection.

With `project attach --read-delegations` on Linux, a confirmed repeat can grant permission for further reads within that range. The client starts an 80 ms deadline **before** requesting permission. Time in transit counts against it. The coordinator protects the inode for 160 ms **from** the grant. This covers a client clock advancing at half the server rate. The client uses `CLOCK_BOOTTIME` and disables local reuse on a clock error or observed regression. Leave delegation off if pauses, migration or snapshot restoration could violate the rate bound. The default validation path has no cross-host clock requirement.

A read begun after a successful write must see the new data or a later change, or fail. An overlapping read may finish with the earlier data. Another ordinary request surrenders permission before it goes on the wire. A heartbeat cannot renew it. A disconnect leaves the server protecting all byte changes until the last outstanding disconnected grant expires, even if a file is reopened with a different inode number. After restart the server holds its exclusive journal lock for a full protection interval before binding the socket. Both peers check the protocol before allowing operations. Upgrade both ends together and follow the [shutdown instructions](../README.md#coordinate-live-edits-on-linux) before any downgrade.

Writes, appends, size changes and truncating opens or creates can request [early return](#directory-opens-sequential-reads-and-early-recall) of conflicting grants. They still wait for surrender or expiry. During the wait, the server releases the operation lock and temporarily issues no new grants. Other clients can still validate reads. On waking it checks the session, journal, target and grants again. This keeps the existing journal and publication order. The [original plan](../design/features/storage/delegation.md) explains the protection interval. The newer protocol uses the same connection for recall and keeps the expiry fallback.

#### Measurements on a source checkout

These measurements predate early return and sequential read-ahead. Two Linux machines used an authenticated encrypted relay, a single coordinator and loopback Floci. The checkout held 14,387 regular files in 2,167 directories, totaling 182,631,278 bytes. We omitted Git metadata and three symlinks. The native ext4 and local mount runs were on the coordinator host. These numbers describe individual runs with variable relay latency.

| Operation | Native ext4 | Previous coordinator | Validation | Delegation enabled |
| --- | ---: | ---: | ---: | ---: |
| Local repeated 4 KiB read, median | 0.25 µs | 73.58 µs | 67.35 µs | 20.00 µs |
| Remote repeated 4 KiB read, median | — | 45.08 ms | 44.88 ms | 6.54 µs |
| Remote repeated 4 KiB read, p95 | — | 89.40 ms | 102.24 ms | 16.46 µs |
| Local full tree verification, second pass | 1.07 s | 42.53 s | Unmeasured | 42.94 s |
| Local Git search, second pass | 0.091 s | 18.22 s | Unmeasured | 17.20 s |

We read 16 KiB twice on each of eight open files, cycled through four 4 KiB subranges 48 times and repeated the first 4 KiB another 24 times. The table uses the final 192 calls. First remote reads with delegation enabled took a median of 44.54 ms, confirmation 43.86 ms and opening a path 586 ms. With a 20 ms pause before each of 48 further reads on one descriptor, half took over 10 ms and p95 reached 48.08 ms. Across the burst and paced runs, server replies including metadata and heartbeats fell from 2,862,313 bytes to 171,703 with validation and 141,535 with delegation. Counts exclude relay framing and encryption.

The local scan verified every directory, file path, executable bit and Git blob ID. A two-thread `git grep --no-index -l` across two source subtrees returned the same 40 paths. Neither run establishes a speedup for one-pass scans. Traversal and open still contact the coordinator, and the next file replaces the saved range.

The remote reader checked each of 24 acknowledged peer overwrites. Writer latency was 121 ms median and 174 ms maximum. Suspending the reader process across a write, shrinking and regrowing the file, renaming, replacing and reusing its name all preserved the expected bytes on open handles. A separate crash exercise paused Floci and killed the coordinator after it acknowledged a 4,000-byte overwrite. The reader reported an I/O error, the published revision still held the earlier bytes and both mounts saw the acknowledged bytes after journal recovery and reattachment. File sync then confirmed publication.

In a three-mount experiment, holding the operation lock during a conflict delayed an unrelated read issued 20 ms later by a median of 142 ms. Releasing it while waiting reduced this to 0.23 ms over 12 trials. The conflicting write still took 161 ms. Run `just bench coordinated` for a separate, synthetic single-host comparison that warms a reader before each peer overwrite and checks the next read. Production S3 latency, host disk loss and arbitrary VM time jumps remain untested.

### Directory delegations and storage traffic

Coordinator protocol 7 adds a confirmed absent-child outcome to delegated lookups. It preserves the two directory grant intervals and [ordered handle batches](../design/features/storage/reopen.md). Upgrade both ends together. The journal and project object formats are unchanged. See the [feature plan and ordering cases](../design/features/storage/browse.md).

A scan of an ordinary directory can repeatedly resolve every parent of each file. On one source tree a Git search opened 8,697 files. The previous build sent 95,639 lookups and 116,284 attribute requests. With Linux read delegations the same search sent 14,157 lookups and 4,044 attribute requests. File opens were unchanged. Both delivered 85,728,463 file bytes in 8,699 reads. The search command has no privileged storage path.

**Metadata.** During listing, keep size and executable status alongside each name and kind in the coordinator cursor. Populate the live lookup cache only from a current page. This avoids another index read while keeping the kernel's listing response small. Handle-specific hints never become lookup references.

The first positive lookup binds a real inode on the server. A mount using `--read-delegations` can reuse session-backed names and attributes within a directory grant. A cache hit requires a valid elapsed clock, a matching epoch and retained lookup references. A local positive lookup incurs a credit against a later kernel forget. Credits survive observation eviction. At capacity a new credit falls back to the server. A confirmed absent child can be reused under a current directory grant with the same epoch and live parent stamp. It consumes no lookup credit. The kernel receives the ordinary missing error. A backing store reporting a missing object never authorizes a local miss. Handle attributes require a matching validated open or a server check.

A client has one grant slot. It surrenders permission before an ordinary wire request. A matching eligible reply can renew directory permission until the deadline set before sending. The [timing rules](#metadata-latency-and-persistent-postings) cover slow links and restart. Every logical edit conflicts with all directory grants, even in an unrelated subtree. The writer requests return and waits for surrender or expiry. Disconnection preserves protection through the deadline, including before binding a new inode in place of a retired one. A request waiting for its own data or publication barrier can still time out and fence its mount.

**Storage.** A forward-only read window wasted bytes when two readers alternated between different parts of an object. An initial change to eight aligned windows improved the full scan but increased Git search traffic. The adapter was requesting spans larger than 16 KiB a second time even when the entire span was already present. Now that threshold controls which misses can fill a window. Any fully covered span from the same revision can be checked against its digest and reused.

Independent misses in one multi-chunk read are grouped by revision and physical offset. Adjacent ranges coalesce. The store shares four payload GET slots across single and multi-span reads. Concurrent requests for the same window or identical batch demand wait for verified cache insertion and recheck before fetching. Speculative read-ahead does not change a batch's demand key. Other ranges can proceed. The caller checks every completed body and restores logical order. The bound does not cover all metadata requests.

#### Native and mounted searches

We compared `4358469` and `ab19d97` on Linux with native ext4, separate identically seeded S3 prefixes in Floci, and delegated mounts on the coordinator host. Each tree contained 14,387 regular files, 2,167 directories and 182,631,278 file bytes. We excluded Git metadata and three symbolic links. The server, mount and workload ran on separate fixed virtual CPUs. Both search tools ran with two threads on the workload CPU. Each version had a complete tree pass before timing. We ran native, previous, current, current, previous, native. Each cell gives the two wall times in run order. Host load varied.

| Operation | Native | Previous | Current |
| --- | ---: | ---: | ---: |
| Git search over two source subtrees | 95 / 59 ms | 17.27 / 16.00 s | 7.09 / 6.82 s |
| Walk and check all names | 238 / 144 ms | 4.18 / 3.43 s | 2.41 / 2.58 s |
| Stat every file by path and check executable status | 125 / 74 ms | 11.89 / 10.96 s | 5.50 / 5.91 s |
| Fixed-string search over every file with ripgrep | 166 / 99 ms | 59.33 / 45.88 s | 16.10 / 14.34 s |
| Check names, file modes and Git blob IDs | 1.18 / 0.84 s | 55.16 / 38.63 s | 25.54 / 19.90 s |

Git used `grep --no-index -l` and returned the same 40 matching paths. Ripgrep used `--no-config --no-ignore --hidden --no-mmap --text -l -0 -F` and returned the same 6,301 matching paths as an independent byte scan. The tools stop after finding a match in each file. The verification pass checks all file bytes. No repository-specific code runs inside the filesystem.

In the first timed Git run, CPU seconds for the search process, mount, coordinator and emulator respectively went from 2.77, 11.49, 8.34 and 2.50 to 1.81, 4.05, 2.47 and 1.26. CPU time includes system calls and can overlap across processes. The kernel still dispatched roughly 253,000 reads of the FUSE device or other descriptors in the mount process in either run. Local hits save coordinator work while the kernel still crosses into userspace.

#### Object store requests and bytes

We counted range GETs and response body bytes in a separate pass through a loopback HTTP relay. A new mount performed Git search followed by ripgrep. Counts include suffix reads and exclude startup, headers and transport overhead. The second search can reuse state from the first. These are emulator readings. Billing depends on provider, placement and plan.

| Search | Previous GETs | Current GETs | Previous bytes | Current bytes |
| --- | ---: | ---: | ---: | ---: |
| Git | 1,401 | 751 | 123,260,280 | 102,503,854 |
| Ripgrep | 14,553 | 1,571 | 3,396,520,496 | 255,191,571 |

The earlier design could fetch the same neighborhood repeatedly in reverse and interleaved scans. The current design can still waste bytes on an isolated small read, refetch an evicted window or transfer more bytes than the caller consumes. The payload cache remains capped at 32 MiB per store.

We wrote an 8 MiB binary, synced, then made eight separately synced edits to separated chunks. Two cold mounts read the result in 128 KiB calls. The relay delayed each non-suffix range body by 15 ms. One run took 542 ms and 34 GETs before, 344 ms and 32 GETs after. The peak observed overlap rose from one body to two. All 8,388,608 bytes matched the original plus the edits. The [transport tests](../crates/s3/src/tests/fetch.rs) also cover four concurrent bodies, reversed completion order, failed verification and a sequential 8 MiB read in ten GETs including its suffix.

#### Short operations and failure cases

After warm-up, ten alternating rounds on the same checkout gave the following medians. Listings and stat report medians of round medians. Reads report medians of the sum of per-call times. These timings exclude checking the names and bytes. Wider listings and reads did not improve in this run.

| Operation | Native | Previous | Current |
| --- | ---: | ---: | ---: |
| Open and list 68 names | 0.010 ms | 0.371 ms | 0.292 ms |
| Open and list 435 names | 0.072 ms | 0.649 ms | 0.700 ms |
| Stat a file relative to an open directory | 0.00077 ms | 0.185 ms | 0.067 ms |
| 128 consecutive 4 KiB reads | 0.092 ms | 5.69 ms | 5.84 ms |
| 48 disjoint 4 KiB reads | 0.052 ms | 3.51 ms | 3.65 ms |

A single run over a private relay to a second Linux host measured a change from 215 to 81 ms median for opening and listing 68 names. Over 24 repeated relative stats the median fell from 130 ms to 0.031 ms. The slowest new stat took 40.45 ms. A cold lookup or expired permission still incurs network delay.

With both hosts attached to another shared checkout we warmed lookups, suspended the reader, grew a file and changed its mode. The writer took 117 ms for those operations. The resumed client saw the new size and mode. We also checked negative lookups, rename, replacement, detached file handles, pinned listings, name reuse, unlink and twelve replacements with changing sizes and modes.

We paused Floci, obtained acknowledgments for rename, chmod, truncate and 4,476 new bytes, then killed the coordinator. Disconnected probes failed with I/O errors. After resuming the emulator we verified the old published file, restarted with the same journal, checked the restored metadata and bytes on both mounts and independently verified publication after directory sync. This covers a process crash with a surviving disk. It leaves disk loss, real cloud failures and clock rollback untested.

Run `just test coordinated` for kernel checks including a forced publication refusal before the crash. The test relay rejects a PUT immediately, so a stalled publish cannot consume the entire client deadline before the crash. Use `just bench coordinated` for synthetic text and binary search, directory, read, write and sync timings. The source tree, relay counters and two-host tests above were separate experiments.

### Directory opens, sequential reads and early recall

The [metadata plan](../design/features/storage/metadata.md) covers the constraints and tests. The measurements in this section compare the earlier protocol 3 with its predecessor. See [directory delegations](#directory-delegations-and-storage-traffic) for the current behavior. The journal and object formats are unchanged.

**Directory opens.** In protocol 3 a new lookup always asked the coordinator. That version cached up to 256 paths, including misses, and 32 first pages keyed by directory path. A weak reference to the immutable view invalidates both tables when the index, projection base or working tree changes. Inode bindings, reference counts and generations always come from the live registry. A cache limit bounds memory and never limits directory length.

The coordinator returns a warm page together with the directory handle. Cold opens avoid speculative storage scans. The first listing fills the cache only if that handle's view is still current. Each client retains at most one 256-row window per connection. Old directory handles continue to list their original snapshots. New opens observe peer changes. A short page at a window boundary establishes the end. A nonempty suffix inside a page may still have a successor. Close and connection failure discard the affected client state.

**Sequential reads.** After adjacent demand, a miss can double the previous extra byte count, starting with one demand length. Expansion stops at the observed file length, the 1 MiB request bound or the last 64 KiB chunk that demand already touches. This uses bytes from a chunk that the server must verify anyway. It never shortens demand to an old file size. A seek or changed generation resets growth. The client returns a failed read directly because a smaller request would require the same storage chunks.

**Early return.** When a writer encounters a live read grant, the coordinator marks it for recall. During the grant window the connection worker checks for this signal without waiting for the operation lock. It can send one advisory frame on the existing connection. The reader stops local reuse before sending an ordered return. An ordinary request crossing the notice already surrenders permission. A heartbeat crossing it needs a separate return with a fresh operation deadline. If the reader stalls, the coordinator still protects the full grant interval. Writers recheck the target, remaining grants and journal health before each admission.

#### Repeated operations on Linux

We compared `ebe4098` with `f95d5f8`, both using delegated reads on two independent, identically seeded project prefixes. Each held the same source tree of 14,387 regular files and 2,167 directories totaling 182,631,278 bytes. Three symlinks and Git metadata were excluded. The coordinator used local Floci. Each byte range was checked against the original file. Directory checks compared the complete set of names and the count.

The first attempts suffered background filesystem traffic. We moved mounts out of the watched tree and checked idle read counters before timing. The server, client and benchmark ran on separate fixed virtual CPUs. After a warm-up, ten rounds alternated the order of native ext4 and the two mounted builds. These are medians of round medians for individual operations, or medians of the sum of the timed reads per round. Timing excludes validation of results.

| Operation | Native ext4 | Previous | Current |
| --- | ---: | ---: | ---: |
| Open and list 68 names, 14 samples per round | 0.014 ms | 0.618 ms | 0.407 ms |
| Relist those names on one handle, 12 samples | 0.014 ms | 0.229 ms | 0.138 ms |
| Open and list 435 names, 14 samples | 0.109 ms | 0.888 ms | 0.758 ms |
| Relative file stat, 24 samples | 0.0008 ms | 0.214 ms | 0.206 ms |
| Read 512 KiB in 128 consecutive 4 KiB calls | 0.113 ms | 10.12 ms | 6.04 ms |
| Read 48 disjoint 4 KiB ranges | 0.062 ms | 3.93 ms | 3.91 ms |

A separate frame counter showed why the timings differ. Fourteen warm opens of the smaller directory needed 28 separate listing requests before and zero after. The wider directory needed 42 before and 14 after. Open, attribute and close requests still travel to the coordinator. The stat workload issued the same 24 lookups and 48 attribute requests in both versions. The sequential read used 44 read requests instead of 128 and returned exactly 524,288 file bytes on the wire. Random reads used 48 in both versions. A stream interrupted before consuming a window can transfer unused bytes.

#### Whole-tree and cross-host measurements

Two passes over the same tree, in opposite orders, verified the full set of names, file modes and Git blob IDs. A separate `git grep --no-index -l` with two threads over two source subtrees returned the same 40 matching paths each time. Each cell gives both elapsed times in execution order for that build. These checks include filesystem traversal and data processing.

| Operation | Native ext4 | Previous | Current |
| --- | ---: | ---: | ---: |
| Verify tree | 1.23 / 1.31 s | 57.23 / 54.67 s | 47.77 / 49.52 s |
| Git search | 70 / 73 ms | 18.30 / 20.68 s | 17.73 / 17.36 s |

We also moved the client to a second Linux host and connected it to the same coordinator host over an authenticated relay. One run per build measured a median of 289 to 224 ms to open and list the smaller directory, and 124 to 43 ms to relist it. Sequential reads took 5.44 s before and 2.12 s after. Disjoint reads took 2.20 s and 2.19 s. Median relative stat time rose from 124 to 132 ms. Network delay varies. Fresh per-path checks still dominate many operations, especially on distant hosts.

#### Writers, disconnected readers and recovery

The prior build waited for a live grant to expire. In the three-mount test the median conflicting write fell from 161.1 ms to 3.5 ms across 12 samples. A separate two-host trial measured 42.5 ms median and 50.2 ms maximum over 24 overwrites. After every acknowledgment the remote reader checked all bytes. With the reader process suspended across an overwrite the writer took 122.8 ms and the resumed reader saw the new data. Longer stalls can increase write latency.

Across the two hosts we checked negative lookups, growth, chmod, rename, unlink, replacement, old file and directory descriptors, fresh opens and 12 consecutive replacements with changing sizes and modes. We then paused Floci, renamed a file, made it executable, truncated it, wrote 4,476 bytes and killed the coordinator after acknowledgment. Both name probes returned I/O errors on the disconnected client. The emulator still had the previous name and contents. Recovery with the original journal restored the new name, mode, size and bytes on both hosts. Directory sync confirmed publication and an independent read verified the published bytes.

Run `just test coordinated` for synthetic kernel and recovery scenarios and `just bench coordinated` for the single-host measurements. The source checkout and two-host relay were separate experiments. These Linux tests used an emulator, one surviving coordinator disk and well-behaved elapsed clocks. They do not establish behavior after disk loss, clock rollback or failure of a production object store.

### Measurements with two Linux hosts

The following measurements predate the read cache. Two real FUSE mounts shared one coordinator and loopback Floci. The second machine used a temporary authenticated, encrypted relay between private sockets. The native comparison used two processes on the same ext4 volume. Neither mount client had bucket credentials. These are synthetic filesystem calls on virtual disks. Real S3 durability and wide-area latency need separate tests.

Each cell gives p50 / p95 in milliseconds on an open descriptor. We timed the syscall on its own machine. Reads and overwrites used 80 samples each, syncs used 24 and each append writer issued 128 records. Background publication was enabled.

| Operation | Native ext4 | Attached beside server | Attached across hosts |
| --- | ---: | ---: | ---: |
| Read 4 KiB | 0.00033 / 0.00055 | 0.087 / 0.193 | 21.46 / 24.65 |
| Overwrite 4 KiB with a local persistence barrier | 0.236 / 1.51 | 1.92 / 6.33 | 24.14 / 29.90 |
| Concurrent 256-byte append | 0.0020 / 0.0170 | 7.35 / 20.41 | 27.00 / 55.53 |
| File fsync after a 4 KiB write | 0.843 / 1.45 | 6.87 / 18.17 | 29.77 / 37.79 |

For the overwrite row ext4 used `pwrite` plus `fdatasync`. Nessa waited for the server journal in `pwrite`. Buffered ext4 `pwrite` alone took 0.0011 / 0.0042 ms. Native append was buffered and the table shows the first native writer. Nessa appends also paid for journal persistence. File sync on Nessa waits for emulator publication. These barriers cover different failures. Small relay echoes typically took around 21 ms. The slowest remote overwrite took 254 ms. A median cannot describe interactive stalls. Use `just bench coordinated` to run the separate single-host comparison with two local mounts and 32-byte records.

The mounts agreed with ext4 on disjoint edits, ordered overwrites, rename over an open destination, unlink and name reuse, exclusive create and nonblocking `flock` through a duplicate descriptor. All 256 binary records were present exactly once and in each writer's order, with 57 changes of writer. Cutting the second connection released its advisory lock and a subsequent write through the stale mount failed with `EIO`.

Two differences matter for applications.

- Both hosts obtained the same one-byte POSIX lock. The second ext4 caller was refused. Linux handles those locks locally on these mounts. Routing them through the same whole-file lock callback was unsafe in a kernel experiment. An unrelated POSIX unlock released a live `flock` because [fuser 0.19](https://docs.rs/crate/fuser/0.19.0/source/src/request.rs) does not pass the kernel's lock-kind flag to that callback.
- With 48 competing appends per host, all 96 records landed intact, but 95 subsequent `SEEK_CUR` results differed from the ends of the actual records. Native ext4 had zero mismatches. A FUSE write reply carries a count and cannot return the server's chosen offset. Do not clear append mode and continue sequential writing from that position. Two concurrent 1.25 MiB writes happened to remain contiguous in this run. The ordering guarantee applies to a single FUSE request, at most 1 MiB. A larger write can interleave with another writer.

### Publication and peer visibility

The following sequence describes independent mounts.

1. A new mount lists one key. Each revision name is the 20-digit, zero-padded difference between the maximum unsigned 64-bit value and the revision number, so the newest sorts first. An empty prefix starts at zero.
2. The mount keeps edits on the open handle until flush. A newly opened file reserves its name in memory. Flush, another durable mutation or publication capture checkpoints that reservation to the private journal. An immediate create, write and close can persist together. Even an empty close must succeed before relying on local recovery. Creation of names, moves and deletions are separate namespace operations. Polling can expose an empty new file before its first write closes. Use a temporary file and rename for atomic replacement.
3. A worker or file fsync persists the attempted snapshot, then issues a [conditional PUT](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) for the next number. This object contains new payload, any new metadata pages, a flat index or page root and a length trailer. Files larger than 64 KiB use ordered 64 KiB pieces with a possibly shorter tail. The chunk index stores an ordered array of `[revision, offset, length, SHA-256]` descriptors. Each digest retains all 32 bytes as hexadecimal digits. Unchanged pieces point to byte ranges in older versions. There is no separate head update. Keep the full revision history.
4. A clean reader probes the next revision once per tick. A second consecutive hit triggers a check for a newer head. The default 100 ms interval can approach ten requests per second per idle mount. Include polling cost in deployment estimates. Open handles keep their versions. Reopen files to see changes. File timestamps track changes observed by this mount while it holds the inode. They are not shared commit times.
5. Each index read starts with the last 64 KiB. For a longer flat index or page root, request only the missing prefix and require the same strong ETag. Payloads from the suffix can satisfy small reads immediately. A miss of up to 16 KiB can load one of eight 256 KiB aligned windows within a revision. If a span crosses a boundary, try two adjacent resident windows of the same origin and verify the entire span. A cold crossing uses an exact fetch. An isolated read of a chunked file requests the intersecting pieces. After three consecutive full pieces from one packed revision, the S3 adapter can fetch up to 1 MiB at a time. Each piece must pass a digest check before admission to the verified cache. Cached payloads including these windows are capped at 32 MiB per store. Indexes, open files, pending edits and in-flight transfers have separate memory costs.

### Directory index and memory limits

A new small tree starts with a flat ordered index. When it grows past 512 entries it switches to pages and stays paged even if it shrinks. In a paged revision, the high bit of the eight-byte little-endian length marks a paged root. Each descriptor names the first and last paths, entry and chunk counts, source revision, offset, size and SHA-256 of the encoded page. A page contains at most 256 entries and 1 MiB. After 16 entries, a path whose SHA-256 starts with byte 0 or 1 starts a new page. Those boundaries let an insertion or deletion stop moving subsequent entries when the next stable boundary is reached.

Each leaf covers a range of sorted paths. The writer copies changed leaves and writes a new root in the same conditional PUT. Unaffected descriptors come from the pinned base. Reading or rewriting a leaf checks the source root, byte range and digest. A sparse commit does not audit every untouched byte in the repository. Damage to an unrelated leaf can surface later when it is accessed. Payloads retain their own origins. Keep the full history.

A root can name 16 historical page sources plus its own revision. At overflow, order sources by total bytes still referenced and then by oldest revision. Copy the cheapest into the new revision. If that source exceeds 1 MiB and the second costs at most twice as much, copy both. This makes room for a subsequent small edit without having to copy a large source again. A consolidation can still dominate an individual save.

A cold mount loads the entire root index of page descriptors, then locates a path by binary search. Each missing page is checked against the source revision. The first access to a historical source can fetch and decode another complete root to check which of its pages the current view references. These checks can cost more than reading a leaf. The store keeps the relevant proofs and validator for the view. It can retain up to 1,024 decoded pages accounting for 16 MiB in addition to the payload cache. Roots, historical proofs, pending edits, active buffers, pinned entries and open views have separate memory costs.

A directory handle pins an immutable view of the index and local changes. It retains a window of up to 256 immediate children and a cursor. Forward reads resume by name. Rewinding beyond the window replays the listing. The mount reports stable inode hints for listings and resolves real inode bindings on lookup. A concurrent rename does not change an already open listing. Reads can combine adjacent leaves of one source within 512 KiB, with sequential read-ahead targeting 2,048 entries. If the speculative range fails, the store retries the required range once without that extra read-ahead. Single leaves can be up to 1 MiB.

The [domain](../crates/core/src/project.rs) permits 1,250,000 paths in a paged snapshot. The [codec](../crates/records/src/pages.rs) caps the root at 32 MiB, aggregate leaf metadata at 384 MiB and the chunk count at 262,144. It also bounds descriptor count independently. Path length, fragmentation and chunk count can limit usable capacity before the path ceiling. Whole single-span files do not consume the chunk budget. The flat tree and projected working set are each bounded at 20,480 paths, with 65,536 chunk spans per working tree. Large directory moves require a complete bounded subtree for atomic conflict handling. They can fail even when the directory can be listed.

### Updating one range

The first read on a handle validates the file layout. Later reads divide the requested offset by the fixed chunk size to find the first piece directly. A draft edit or a switch from local bytes to published spans invalidates the handle’s read view. An outstanding read can finish against its earlier immutable view without holding the handle lock during the fetch.

A 4 KiB write inside a chunk needs that chunk's old bytes unless they are already cached. A write spanning a boundary can require two reads. A full aligned overwrite needs no previous bytes. The workspace reuses accepted span references when later edits arrive during publication. Extending a truncated file fills the gap with zeros. The writer still processes the root descriptors on every publication. The number of descriptors grows with the project.

A new empty file and a file of up to 64 KiB retain the whole-file encoding. An older file stored as a single span has one digest covering the entire file. Its first partial edit can require a whole-file read and publication to establish independent piece identities. The original revision stays readable. Update all clients together. Older clients may be unable to read paged indexes, chunked files or the incremental recovery log. For a historical export, check the exit status of `project cat`. A failure late in the stream can leave partial output.

### Conflicts and recovery

A writer can lose a conditional PUT or the reply to one. Compare the attempted revision with the stored object before retrying. If another writer won, merge based on the original tree. Changes to independent paths combine. Identical edits converge. Different changes to a single file receive file-level conflict handling, even when the edits touch disjoint chunks. For different edits to one file, preserve the published version at the original name and create a conflict sibling, adding a number if needed. If a peer deletes a parent while a file is open, a single-file save can recover to a conflict file at the root. After four collisions a sync reports contention and keeps pending work for a later retry.

A temporary file has no intrinsic connection to the document an editor read. Renaming it over an already visible peer change replaces that change. Inspect earlier versions with `project log` and `project cat`. The tree identifies a file by path, content and executable flag. Recreating identical content at the same path can be indistinguishable from leaving it there. The prototype does not provide shared locks, full POSIX metadata, symbolic links, remote filesystem notifications or automatic text merging.

Overlapping FUSE flushes can share a durable journal transition. The first caller starts immediately. Each leader drains up to 32 waiting requests, checks the inode and handle pairs, and stages distinct handles in order. Actual groups depend on kernel concurrency. A single worker can run every save separately. The queue lock is released during storage I/O. The mount keeps participating drafts locked until staging finishes. Invalid requests retain their own errors. A failed save reports failure for all edits that depended on it. Successful callers wait until the journal has synced. File fsync still waits for remote publication.

On a paged base, the working set contains original and desired entries for touched paths and their ancestors. Removing a path leaves its original entry in the base. A reservation is included when the mount journals it. The initial checkpoint records the base revision and root fingerprint, this sparse working set and any outstanding publication attempt. Further saves append checksummed, ordered records. A change from a local piece to a stored span counts even with identical bytes. Switching between full and sparse formats installs a new checkpoint. Older decoders refuse the sparse tag. Legacy full records remain readable.

Recovery pins the exact base revision and verifies its fingerprint and original entries. This needs access to storage. An unavailable root prevents reopening the workspace and leaves the journal for retry. Recovery validates the frame sequence, trims an incomplete final append and refuses a corrupt complete record. An uncertain write requires reopening the journal. If a PUT reply was lost, the store recomputes the expected root and checks the full fingerprint. Matching only a writer name and the edited files could hide a different published tree.

Writable opens retain verified metadata for existing paths and their ancestors. When the workspace adopts a peer revision it prepares the new pins before replacing state. This allows a full overwrite on a still-valid open path to close locally even after page eviction. Uncached payloads, lookup of a new conflict name, changed paths, namespace operations, restart and publication can still require the network. Check the return value of every write, flush and fsync.

Before a change would exceed 512 appended records or 8 MiB of appended data, the writer installs a replacement checkpoint. This bounds replay between checkpoints. The checkpoint and its temporary replacement can both occupy disk during compaction. Finding changes walks the old and new ordered working sets, comparing exact storage descriptors. The cost of saving a large batch still grows with its pending paths. See the [recovery transitions](state/projects.md). Use persistent private storage. An accepted local flush survives a mount process restart with that journal. A successful file fsync waits for remote publication. If flush fails, save the draft separately before closing the application. Multi-path directory conflicts can block automatic publication. Preserve the journal and recover edits from the local view. Uncached remote data still needs the network. Losing the journal before publication can lose unsynced edits.

[Skywake’s ref updates](https://github.com/skywakehq/skywake/blob/f0725d0d9483eb1a5579deb3702b48f395e46908/crates/core/src/store/refs/bucket.rs#L41-L139) and [LayerFS’s commit flow](https://github.com/Ephemeral-AI-Lab/layerfs/blob/55f2f59f06e53a1b86b1828aaf352ad904d6f15e/docs/architecture/flows/commit.md#L45-L65) informed the publication design. See the [project plan](../design/features/storage/projects.md) for checked failure orderings.

### Lazy traversal benchmark on Linux

We compared the [eager paged build](https://github.com/nessalabs/nessa-storage/commit/d5a7c841c75d92c19bb056f9a1b0e46914ee996d) with lazy traversal and sparse journals. Both release builds ran on the same Linux VM with kernel FUSE and Floci on loopback. A remote bucket adds network latency and bandwidth costs.

#### Verification on the published build

The initial comparisons in the following sections used a candidate built before the last change to the open-path pin registry. We repeated the workloads with a release build of [the published source](https://github.com/nessalabs/nessa-storage/commit/8628603846f560d47abff9fbc5931f42d714ab43). These are separate runs on the same Linux VM. Some trials overlapped with other checks. The native reference numbers come from the initial measurements on each checkout.

| Operation | Source checkout, ext4 | Source checkout, mount | Mixed checkout, ext4 | Mixed checkout, mount |
| --- | ---: | ---: | ---: | ---: |
| Full walk and Git blob verification | 618 ms | 8,433 ms | 278 ms | 2,122 ms |
| Git search after the walk | 33.86 ms | 2,227 ms | 21.86 ms | 528 ms |
| 4 KiB edit with local sync | 0.441 ms | 1.79 ms | 0.715 ms | 2.54 ms |
| 4 KiB edit with file fsync | 0.532 ms | 5.29 ms | 0.551 ms | 5.46 ms |
| Create and locally sync 256 files | 127 ms | 163 ms | 157 ms | 231 ms |

The second checkout held 4,540 regular files, 771 directories and 58,751,303 file bytes. We excluded Git metadata and one symbolic link from both sides. Both checkouts passed path, executable flag and byte checks. In separate fresh-mount searches, the experimental local index and exact verifier found the same 40 and 35 matches as Git. With process launch and index access included, the medians were 70 ms for the source checkout using positional reads of the local index and 45 ms for the mixed checkout using the 6.87 MB hybrid index. The corresponding Git medians were 2,187 and 559 ms. The [search experiments](#searching-file-contents) explain the tradeoffs.

The release build enumerated a million names in 1.76 s, with 44.6 MiB peak daemon memory at that point. A separate full scale workflow on another VM took 3.63 s on FUSE and 628 ms on ext4. The process-kill checks recovered all 64 acknowledged edits on each of the source checkout and the million-file tree. The conflicting writes and exclusive-create limitations below also reproduced.

#### Source checkout

The input contained 14,387 regular files, 2,167 directories and 182,631,278 file bytes. Both sides excluded Git metadata and three symbolic links. Each project started with nine published revisions. We verified directories, paths, executable bits and Git blob IDs of every regular file. Search used two source directories and returned the same 40 matching paths.

| Operation | Native ext4 | Eager paged | Lazy paged |
| --- | ---: | ---: | ---: |
| Mount ready | — | 40.89 ms | 9.15 ms |
| Bytes sent by Floci at mount, including protocol | — | 3,529,482 | 67,591 |
| Full walk, read and Git blob verification | 618 ms | 6,602 ms | 6,541 ms |
| Two-thread `git grep --no-index -l` | 33.86 ms | 1,587 ms | 1,785 ms |
| Hot 4 KiB read on one handle | 0.4 µs | 5.8 µs | 5.6 µs |
| 4 KiB edit with local sync, p50 / p95 | 0.441 / 1.465 ms | 62.45 / 128.42 ms | 2.11 / 4.35 ms |
| 4 KiB edit with file fsync, p50 / p95 | 0.532 / 0.773 ms | 221.93 / 272.64 ms | 4.60 / 5.72 ms |
| 40 durable closes in five waves of eight | 8.53 ms | 1,213 ms | 21.06 ms |
| Create and locally sync 256 files in sequence | 127 ms | 16,440 ms | 219 ms |
| Journal after 12 edits | — | 6,752,588 B | 147,849 B |

Mount, walk and search are medians of three runs. Each project scan began with a fresh mount. We alternated the order across pairs and reused the native copy. Host and emulator caches stayed warm. The scan ranges overlap at 5.24–6.97 s for eager and 6.29–7.61 s for lazy. The search median was slower with lazy traversal, also with overlapping ranges. Tools reading all files still cross the kernel boundary and fetch payloads. Hot reads used 1,000 calls on one open file.

We wrote identical patches to separate copies of the tree. Local sync includes open, patch and close, with native `fdatasync` or mount journal sync. File fsync waits for remote publication on the mount and local sync on ext4. We set the polling interval to one hour to isolate saves from background publication. Three rounds each used 12 edits, five explicit file syncs and five waves of eight closes after writing. We report medians of round results. These small p95 samples can be the slowest operation of a round. The 256-file run used one 4 KiB write per new file and one sync per file, excluding native parent directory sync. The first checkpoint in a separate pass shrank from 6,711,392 B to 6,419 B.

#### One million files in a single directory

We generated 1,000,000 eight-byte files on ext4 and imported the equivalent project in 50 batches. A fresh mount took 12.83 ms and received about 1.47 MB from Floci. The daemon's peak resident memory was 13.6 MiB at mount, 43.8 MiB after listing and 77.5 MiB including publication. Twelve edits left a 9,446-byte journal.

| Operation | Native ext4 | Lazy paged |
| --- | ---: | ---: |
| Random open, read, verify and close, 64 samples, p50 | 0.0043 ms | 1.56 ms |
| Hot eight-byte read, 1,000 samples, p50 | 0.34 µs | 5.01 µs |
| First directory entry after random reads | 0.244 ms | 1.89 ms |
| Enumerate and check every name | 535 ms | 1,304 ms |
| Eight-byte edit and local sync, 12 samples, p50 | 0.549 ms | 1.36 ms |
| Subsequent edit and file fsync, three samples, p50 | 0.669 ms | 14.09 ms |

The listing checks every expected name exactly once. It does not stat every file or read every payload. Random reads check the file contents. We verified all 15 edited files after reopening. These are single runs. A separate run of the scale workflow on another VM took 759 ms on ext4 and 3,837 ms on the mount to list the directory.

The timed file syncs follow a separate publication of the first 12 edits. That publication wrote 18.22 MB, including consolidation of historical metadata. In a separate sustained run the first publication took 542 ms and wrote 18.28 MB. The following 32 single eight-byte edits with fsync and close, timed after open, took 24.77 ms at p50 and 35.43 ms at p95. Each revision occupied 1.51–2.40 MB. All 44 edits survived remount. Rewriting the complete root and moving old leaves can dominate small publications. A multi-level copy-on-write index could reduce this cost.

For both the checkout and million-file project, we killed the mount after 64 successful closes from concurrent writers while the published revision was unchanged. Replay, publication and a fresh mount recovered all 64 edits in each test. We also kept a writable handle open while a second mount published a different file, adopted that revision, scanned a million names to evict cached leaves and paused the emulator. A full overwrite and close took about 1 ms. Both changes survived process kill, replay with the service available, publication and remount. These experiments assume the journal disk survives. They do not simulate power loss.

Run `NESSA_SCALE_FILES=1000000 just bench scale` on a Linux host with FUSE, Docker and enough temporary space. The [workflow](../scripts/project-scale.sh) creates its own native files and emulator, measures both filesystems and verifies the edits after remount. Its startup probe uses polling. The finer startup timing, private checkout, sustained writes and fault injections above were separate experiments.

#### Two writers on the same file

We compared two file descriptors on ext4 with two independent mounts on a million-file project. Each mount opened the original bytes before either writer saved. Writer A finished first. Writer B then wrote through the older descriptor. We forced publication and checked the resulting paths from a fresh mount. We disabled frequent polling to reproduce the stale view.

| Operation | Native ext4 | Independent project mounts |
| --- | --- | --- |
| Write the same byte | B's byte is visible | A keeps the name and B gets a conflict copy |
| Write different offsets | One file contains both edits | Two complete versions |
| Append once per writer | Both appends in order | Separate copies, one append each |
| Rename while B holds an open descriptor | B updates the renamed file | The renamed file retains the old bytes and B gets a conflict copy under the old name |
| Unlink while B holds an open descriptor | Closing the last descriptor leaves no name | B's changed bytes appear under a conflict name |
| Create the same absent lock file with `O_CREAT` and `O_EXCL` from stale views | Second create fails | Both creates can report success, then differing contents produce a conflict copy |

Keep repositories with shared lock files, database writers and concurrent append logs off independent mounts that share a prefix. A conditional revision PUT orders publication. It cannot retroactively give callers exclusive ownership of a name. Stronger semantics would need stable file identities across renames, ordering of namespace and byte operations before success, cache coherence and a way to reject stale writers. During a partition a client unable to establish authority would need to wait or fail such operations.

### Searching file contents

We ran a separate Rust experiment on a static snapshot. The project mount and ordinary `git grep` have no built-in content index. The experiment indexed every overlapping three-byte sequence in 8,697 files from the same two source directories. It kept sorted file IDs as variable-length deltas. For each case-sensitive literal, it intersected the shortest encoded lists first and verified the complete literal against every candidate file. The two-byte case scanned all files. All five sets of paths agreed with both a direct byte scan and `git grep --no-index -F -l`.

| Query | Candidates / matches | Candidate file bytes | Git on fresh mount | Indexed on fresh mount | Indexed repeat |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original search | 48 / 40 | 800,374 | 2,071 ms | 72.8 ms | 8.67 ms |
| Second identifier | 36 / 34 | 2,990,161 | 2,007 ms | 56.9 ms | 5.35 ms |
| Common literal | 2,040 / 1,997 | 24,349,886 | 2,255 ms | 889 ms | 285 ms |
| Absent literal | 0 / 0 | 0 | 2,479 ms | 0.001 ms | 0.001 ms |
| Two-byte literal | 8,697 / 4,966 | 85,728,463 | 1,773 ms | 2,546 ms | 2,070 ms |

Each method used one fresh mount per case on loopback. The server and OS caches remained warm. The index was built from a native copy of the verified snapshot, occupying 15,680,051 bytes for 85,728,463 source bytes. Building and saving it took 3.04 s initially and 1.02 s on repeat. Index timings cover filtering and verification inside a running process. They exclude the 57–92 ms local index load and formatting results. Git timings include launching the process and collecting paths. A direct scan using the same in-process verifier took 2,106 ms on a fresh mount for the original search. Candidate file bytes exclude index, metadata, protocol and read-ahead traffic.

A second layout opened a local index per query. It kept sorted gram offsets, file IDs and separate path offsets. For the original query it requested 18,172 index bytes across 229 positional reads from a 15,645,278-byte file. This counts requested bytes only. With index eviction advice and five fresh mounts it took 78–100 ms including process launch. Turning those small reads into individual object requests would be expensive. The service should coalesce nearby ranges and cache the directory of offsets. A small in-memory test combining the base results with one creation, one deletion and two updates matched a direct scan, including a newly matching file outside the original candidates.

A second, mixed source and binary checkout exposed a weakness. The same layout grew to 80,573,536 bytes for 28,036,369 bytes of files. A nine-byte identifier narrowed 2,219 files to 61 candidates and yielded the same 35 matches. The median time was 133 ms over five fresh mounts, including process launch, with a local index. A separate Git search took a median 1,096 ms over three fresh mounts. Indexing every distinct three-byte sequence in compressed assets can cost more than the originals.

A third experiment kept postings for ordinary text and used two bounded per-file bitsets for files containing a zero byte or more than 8,192 distinct trigrams. A file stayed eligible if its bitsets contained the hashes of every three-byte and five-byte sequence required by the literal. Every candidate still went through exact byte verification. This reduced the mixed index to 10,416,496 bytes. Three fresh mounts returned the same 35 matches in a median 102 ms including process launch and local index loading. A PNG header marker selected 83 files and matched the same 80 paths as Git. Halving the per-file bitset budgets cut the index to 6,872,944 bytes and kept 61 candidates for the identifier. Its median time across three fresh mounts was 77 ms. It also made an absent query read one unnecessary 2.04 MB file. Reducing the budgets again left a 5,101,168-byte index and increased verification for the identifier from 1.29 to 5.80 MB. These measurements cover a fixed snapshot. They do not establish correct invalidation under concurrent writes.

#### Design implications for a search service

* Pin the revision and an immutable view of local changes. Only skip files with authenticated index coverage for those exact bytes and matching query semantics. Apply renames, permissions and deletions to visible paths. Scan locally changed and uncovered files, including files excluded by a size guard. A failed authoritative read means an incomplete search. Never turn an index outage into an empty result.
* Use [Google Code Search's required trigrams](https://swtch.com/~rsc/regexp/regexp4.html) to conservatively filter regular expressions. An alternative with no required grams may force a full scan. Verify candidates with the requested matcher. [Zoekt](https://github.com/sourcegraph/zoekt/blob/main/doc/design.md) adds positional checks when frequent grams produce too many false candidates.
* [Blackbird](https://github.blog/engineering/architecture-optimization/the-technology-behind-githubs-new-code-search/) indexes content by identity and tracks paths separately. Shared snapshots could reuse one posting per distinct blob, with small immutable change segments. An asynchronous indexer should never hold up journal sync or publication.
* [Quickwit](https://quickwit.io/blog/quickwit-101) keeps search metadata close to the query worker and fetches selected object ranges. Keep verification close to the stored bytes, return only matching paths or requested snippets and merge private pending edits on the client. An authorized search API would be a separate entry point. Arbitrary filesystem reads provide no information about a process's search expression.
* Estimate candidate bytes and distinct ranges before choosing postings or a batched sequential scan. For common queries the verifier dominates. Compare [REI's grouped bit vectors](https://arxiv.org/abs/2510.10348) for log-like data, [suffix arrays](https://blog.nelhage.com/2015/02/regular-expression-search-with-suffix-arrays/) for dense literal searches and [compressed document listing](https://arxiv.org/abs/1902.07599) for deep history. [Gram selection experiments](https://arxiv.org/abs/2504.12251) motivate measuring index size and end-to-end time on each workload.

### Paged index benchmark on Linux

These historical measurements predate lazy traversal and sparse journals.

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

The remaining scaling cost is the single root. A multilevel copy-on-write index could route reads through bounded internal nodes and replace only the affected branch. Before removing the finite root limits, measure foreground latency and peak memory during large concurrent scans, cancellation and retries. Bound outstanding requests and transfer bytes, reserve progress for interactive edits and reduce speculative reads during throttling. A network outage or a full disk must never turn into a partial successful listing or an acknowledged write without a synced journal.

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

The S3 client uses the official AWS SDK for Rust and Smithy libraries. The mount uses [fuser](https://github.com/cberner/fuser) 0.19 for compatibility with the macFUSE interface on macOS 14. The CLI uses the same locked nix and signal-hook crates as the mount for kernel peer checks, socket polling, elapsed time and shutdown. The JSON Lines client uses the already locked [Serde](https://serde.rs/) derive support to validate field names, duplicate keys and value types. This adds a direct dependency to the CLI without adding a package to the lockfile. The existing nix resource feature supplies the process file-size limit check for optional page backing. The journal uses the existing libc binding for private file handling. No new third-party package was added for coordination. The Swift launcher uses system frameworks. Floci, FFmpeg and boto3 are test tools.
