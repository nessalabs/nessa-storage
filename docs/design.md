# Reading a remote file

The first question is whether an unmodified application can seek in a remote source without staging the whole file. The Linux test compares decoded frames as well as byte ranges. This isolates the read path before introducing directory trees, mutation or conflict resolution.

## One mount, one object

1. The [CLI](../crates/cli/src/main.rs) opens a literal S3 bucket and key. The [S3 adapter](../crates/s3/src/lib.rs) issues a HEAD for the length and strong ETag. Directory listing and file size queries can now be answered locally.
2. The [mount](../crates/mount/src/fuse.rs) exposes the last key segment as a read-only file. The [macOS app](../apps/macos) manages the same CLI as a child process.
3. The [reader](../crates/core/src/lib.rs) aligns reads to 256 KiB blocks by default. It groups contiguous misses within a read into one [S3 range GET](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), up to 1 MiB or 256 blocks per batch. A larger configured block is fetched alone. Overlapping requests share work. Up to eight source requests per reader may run concurrently, with no cache lock held during I/O.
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
- **A project with thousands of small files.** Put size and identity in directory entries, then test indexed packs of related files. See [EdenFS](https://github.com/meta/sapling/blob/main/eden/fs/docs/Data_Model.md), [Slacker, FAST ’16](https://www.usenix.org/conference/fast16/technical-sessions/presentation/harter) and [eStargz](https://github.com/containerd/stargz-snapshotter/blob/main/docs/estargz.md). Compare cold and warm `git status`, search and incremental builds with local disk. Track metadata requests and unused bytes per pack.

Run with realistic round-trip delay and bandwidth limits. Report cold and warm runs separately. Loopback tests establish correctness and transfer volume only.

## Shared workspaces

A future writable mount could start at an immutable directory snapshot, keep each writer’s changes in a recoverable overlay and upload only changed blocks. Publish all referenced data before conditionally updating the shared head. If a concurrent writer wins, preserve both versions. If the reply is lost, reconcile the commit attempt before retrying. [Skywake’s ref updates](https://github.com/skywakehq/skywake/blob/f0725d0d9483eb1a5579deb3702b48f395e46908/crates/core/src/store/refs/bucket.rs#L41-L139) and [LayerFS’s commit flow](https://github.com/Ephemeral-AI-Lab/layerfs/blob/55f2f59f06e53a1b86b1828aaf352ad904d6f15e/docs/architecture/flows/commit.md#L45-L65) outline these concerns. The current mount has no write path.

## Dependency review

Use maintained upstream projects with a clear owner, published releases, recent maintenance and a security response channel. Check feature flags and the resulting transitive graph before adding a crate. Commit the lockfile, build with `--locked`, review changes with `cargo tree`, and check RustSec advisories with `cargo audit --deny warnings`. CI fails on reported vulnerabilities and warnings, including unmaintained, unsound and yanked dependencies. A clean advisory scan cannot establish that all code is safe.

The S3 client uses the official AWS SDK for Rust and Smithy libraries. The mount uses [fuser](https://github.com/cberner/fuser) 0.19 for compatibility with the macFUSE interface on macOS 14. The Swift launcher uses system frameworks. Floci, FFmpeg and boto3 are test tools.
