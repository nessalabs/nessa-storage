# Local range replay

Run this from the lab on a Mac with Python 3.9+ and Xcode or the Apple command-line tools.

```sh
./Replay/run.sh
./Replay/run.sh --blocks 64 --steps 48 --seed 771 --time-scale 0.5
./Replay/run.sh --profiles constrained high-latency --steps 24
```

The command compiles the lab’s Swift range reader in a temporary directory and starts its own ephemeral IPv4 loopback fixture. It uses a fake bearer and generates versioned, byte-checkable media on demand. The virtual file has the same block and EOF behavior as a movie file. Playback is a scripted sequential read workload, so it requires no media decoder, mount, signing, or cloud session.

The default run plays through 14 blocks and issues 14 seeded random seeks per profile, with a cold reader for each workload. The range server applies a delay before response headers and a bandwidth ceiling to each individual response. `--time-scale` multiplies those durations and the playback clock. Increase it to stretch a run and `--blocks` to increase the virtual file size. Repeat a command for the same offsets, timings configured on the server, and scripted faults. Measured timing and read-ahead activity can vary with macOS scheduling. The report includes the compiled block size. A different block size changes the virtual byte length and playback read length at the same CLI settings.

The command prints JSON with verified cases and per-workload p50/p95 read latency, deadline misses, range attempts and bytes, cache and flight peaks, and the Swift process's peak RSS in bytes across the entire run. The server counts bytes handed to its socket, including partial transfers. Status `0` means the client closed the socket before an HTTP status was sent. Cache peak counts only complete blocks retained in LabSource. Use `requestedBytes` for the workload's logical bytes and `server_range_attempts` for actual HTTP attempts.

The fixture sends an `X-Lab-SHA256` digest for each range. The corruption check flips a byte while preserving the original digest and verifies that the reader rejects the response before caching it. A clean retry must return and cache the expected bytes. See the scenario table for the checks and assertions. [scenario.md](scenario.md)

The Swift runner reports its logical block and maximum transfer sizes to the loopback server. `peakFlights` counts reserved logical blocks. `fetches` and `failedFetches` count groups. A group can contain two adjacent blocks, and HTTP retries happen within a group. The bandwidth ceiling applies to each response independently, so changing the group size can change effective aggregate throughput.

Playback and seek fixtures include an independent first-block digest on paired responses. A transfer with no independent digest must still pass the entire response checksum before delivery. The first-block callback alone cannot satisfy a read spanning the tail.
