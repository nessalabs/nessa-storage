# FSKit streaming eval

Run `just eval fskit` at the repository root or from the standalone lab. On an Apple silicon Mac use macOS 26, a current Xcode with the macOS 26.4 or newer SDK, Python 3.10+ and just. The default runs offline without signing, mounting, Blender, a movie, credentials or a cloud account. Binaries go in a temporary directory. The unrelated writable launcher does not use this reader.

```sh
just eval fskit > /tmp/fskit.json
just eval fskit ingest
just eval fskit trace
just eval fskit jitter
just eval fskit portable
just eval fskit replay
```

Check the exit code first. A successful command returns one JSON object with `namespace`, `ok` and `suites`. A failed suite returns nonzero with `failed`, `error` and completed results. Diagnostics go to stderr. Linux agents must explicitly select `portable`. Missing Swift capability fails the full command.

| Suite | What runs now |
| --- | --- |
| `reads` | [Reader and scheduler scenarios](Ranges/scenario.md) including EOF, eviction, coalescing, priority, cancellation and version checks |
| `jitter` | [Virtual-time replay](jitter-replay.md) of 2 and 4 MiB/s consumer traces on fast, slow and delayed links. See [playback rules](jitter-plan.md) and [seek checks](Ranges/seek.md). |
| `retry` | [Transport tests](Ranges/Tests/retry.md) for interrupted responses, status, bounded retries, cancellation and invalid ranges |
| `volume` | [FSKit volume](Volume/scenario.md) metadata and write rejection in process |
| `scale` | The real Swift reader, 128 cold sparse positions with immediate repeats at each of 1 GiB, 1 TiB and 1 PiB logical size. No giant files are created. |
| `trace` | Real Swift reader over five recorded read sequences. A deterministic absolute-offset generator supplies the bytes. Each read drains all speculation before the next and the clock stays fixed. This exercises coverage, eviction and the minimum sequential window. |
| `recovery` | Mocked [Blender export guard](guard-spec.md) against success, interruption, source changes, invalid evidence and failed publication |
| `accounting` | Negative controls for missing traces, overlapping reads, bad timing boundaries, overspending and undercounting |
| `profile` | Recalculates the **historical** Mac and Floci observations from the checked numerical fixture. No fresh app timing. |
| `ingest` | Offline [ingestion and publication tests](ingest.md) with injected packet metadata, including partial publication and malformed input. |
| `regional` | Offline [regional range checks](Ranges/representation.md) for the synthetic ca-west-1 S3 fixture. Covers private origin pinning, upload receipts, conditional byte ranges and bad responses. No network or credentials. |
| `portable` | Python-only ingestion, recovery, accounting, regional requests and profile. Works on Linux or macOS. |
| `replay` | Optional [local HTTP benchmark](Replay/README.md). Starts a temporary loopback server and tests real transport faults, slow links and seeks. Excluded from the deterministic default because timings and prefetch counts vary. |

## Comparing changes

Use `suites.trace` and `suites.scale` to compare live code. The mock fetch closure meters actual bytes and calls and verifies consistency with scheduling events. `range_GETs` here counts mock range fetches. HTTP retries are counted separately by `replay`. `budgets.json` pins upper limits for bytes, fetches and completed cache payload, and exact workload sizes. The initial values came from running the serial replay. A reduction passes if content and accounting still agree. Investigate a failure before revising any budget. Restrict updates of the fixture and its SHA to reviewed recaptures. Never copy a live session into the repository.

For recorded data consult `suites.profile.trials`. `old` is the original 2 MiB reader, `pooled` adds connection reuse, `adaptive*` expands concurrency at 2 MiB, `small*` switches to 512 KiB, `final*` exercises cancellation changes, and `verified` and `verified2` use the final checksum build. `qt` and `ql` are interactive QuickTime and Quick Look sessions of different lengths. `blender`, `guard` and `verify` cover rendering, disconnection and cold-range faults. Blender fields ending in `_at_ms` are cumulative. AVPlayer seek times are durations.

The capture stores only synthetic observations. Each read is [offset, length]. Each completed range is [offset, payload bytes, upstream first chunk µs, upstream total µs, Mac meter headers µs, Mac meter total µs, reused connection flag]. Meter totals include the forwarded path through the fixture service. Compare distributions per stage. Calls overlap, so summing them overstates wall time. Percentile pairs use the median and nearest-rank p95. `outside_reads_B` counts distinct payload outside the union of observed reads. `duplicate_B` counts returned bytes beyond unique coverage. `after_exit_B` overlaps other categories and includes responses completed after the player-exit marker. A null exit count means no exit marker was taken. RSS is in KiB. Disk counters cover regular files in the lab containers only.

`ok` means the selected lab checks ran successfully. The historical report deliberately exposes an unsafe ordinary Blender render with `stale_interrupted_frame`. Only the guarded fixture export was verified. No production write, rendering or crash-durability guarantee follows from this eval.

For the fixed movie probe, `first_body_ms` is the interval from starting playback to the first complete meter response. `through_first_B` and `through_first_GETs` include all responses through first-frame observation. `during_seek_B` includes any earlier speculation completed while the seek was pending. These boundaries align wall timestamps on the Mac. The player itself measures durations with a monotonic clock.

## Comparing movie reads

The lab and media traces use movie reads. Only the connected lab and targeted tests opt in to startup buffering and speculative reads after a sustained stream jumps. Frozen traces and virtual scheduling isolate the underlying range policy. Zero-length reads and metadata queries fetch no payload. A movie opened at zero permits one 1 MiB prefix. The scheduler combines up to two adjacent 512 KiB misses per verified GET. A single small header probe can therefore cost one extra block. The scale suite keeps the general policy for sparse data. The six-flight ceiling counts reserved logical blocks. Each grouped transfer produces one fetch event and at most one failure event. The meter counts physical attempts, including retries.

Compare `just eval fskit` on both revisions with the same fixture. The five range count ceilings were tightened after coalescing. The byte, cache and workload checks are unchanged. For stage timings, keep the fixed replay separate from measured player results. A low GET count during a stalled playback can simply reflect fewer bytes consumed. See the [range scenarios](Ranges/scenario.md) for the startup and failure checks.

## Playback consistency

The movie reader can deliver a complete first block from an in-progress pair when the fixture provides an independent checksum for it. A request spanning both blocks waits for the complete verified result. An older server that supplies just the range checksum retains whole-response verification. The lab trusts the local checksum manifest made from a separately pinned reference. A production object store needs its own authenticated block metadata.

The default `reads` suite exercises a held tail, failed tail, crossing reads, cancellation, replayed callbacks, cache pressure, and a virtual clock with a delay spike. `retry` exercises the HTTP adapter with split responses. `trace` uses a frozen clock and measures equal work. It cannot predict dropped frames or the amount of speculative data on a live network. The separate timed replay sends paired-block evidence where eligible. The historical profile remains unchanged.

## Preparing media and checking seeks

The ordinary eval remains offline. For a real single-video fixture run
`just ingest fskit SOURCE RECEIPT OUTPUT` with paths outside this checkout.
See the [ingestion contract](ingest.md) for prerequisites and recovery.
The representation index is an optional hint. It cannot change the file,
its bytes, the verification policy or the storage identity. See the
[seek plan](seek-plan.md) and [keyframe scheduling rules](Ranges/keyframes.md).
The default `reads` suite exercises indexed and ordinary access. The
[access policies](policies.md) cover demand priority, capped seeking, adaptive playback
and directional scrubbing. Use the `preview` receipt for an original and a single
360p editing proxy. Only the explicit `comparison` receipt adds a 540p proxy.
