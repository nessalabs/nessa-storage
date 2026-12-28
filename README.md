# Nessa Storage

Open a cloud object as a normal, seekable file. An editor can jump to a frame in a video while the source stays in S3. Nessa fetches aligned byte ranges on demand and keeps a bounded cache in memory.

**Early prototype.** Each mount exposes one read-only object. Keep project files, render caches and exports in a writable directory elsewhere. Folder mounts, shared edits, background sync and Windows support are future work.

## Try it on Linux

Use Rust 1.97 or newer, a C toolchain, CMake, and FUSE 3 with access to `/dev/fuse`. On macOS 14 or newer, follow the [macFUSE and SwiftUI launcher instructions](apps/macos/README.md).

Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the launching environment. Use short-lived, read-only credentials scoped to the object and set `AWS_SESSION_TOKEN` for temporary credentials. `AWS_REGION` defaults to `us-east-1`. The client reads these variables once and does not load profiles or renew credentials. For a trusted S3-compatible service, set `AWS_ENDPOINT_URL` to its HTTPS endpoint. Overrides use path-style addressing. Plain HTTP is restricted to loopback.

```sh
cargo build --release --locked -p nessa-storage
mkdir -p "$HOME/nessa-media"
./target/release/nessa-storage mount s3://example-bucket/media/clip.mov "$HOME/nessa-media"
```

The mount directory must be empty. Open `~/nessa-media/clip.mov` in a second terminal or application. The name comes from the final segment of the object key. Leave the mount command running. Close the file and press Ctrl+C to unmount.

## Inspect reads

```sh
./target/release/nessa-storage probe s3://example-bucket/media/clip.mov \
  --offsets 0,1048576,0 --length 4096
./target/release/nessa-storage read s3://example-bucket/media/clip.mov \
  --offset 0 --length 4096 --stats > header.bin
```

`probe` prints JSON with timing per read and cache counters. On a large file the default settings turn the three reads above into two 256 KiB range requests and a cache hit. `read` writes raw data to stdout and optional statistics to stderr. Each process starts cold.

Both `mount` and `probe` accept `--block-size` and `--cache-bytes` in bytes. The default 32 MiB budget covers cached payload. Active reads, filesystem buffers and application caches use additional memory. Nessa creates no on-disk media cache. A player, editor or indexer that reads the entire file can still download every byte.

## Test without an AWS account

```sh
cargo test --locked --workspace
./scripts/floci-media-smoke.sh
```

The Linux smoke test also requires Docker Engine 28 or newer, FFmpeg, Python 3 with boto3, curl and the standard Linux command-line utilities including `fusermount3`. It starts an isolated [Floci](https://github.com/floci-io/floci) container on loopback, uploads a generated silent MOV, checks the bytes and read-only mount, compares three decoded frames against the original, and checks that the mount transferred less than the full object. The temporary media and container are removed on exit.

See [read semantics, design references and performance experiments](docs/design.md) for how the reader works and what to measure next.

## Development

Use Python 3.11+, [uv](https://docs.astral.sh/uv/), Git, curl and shasum alongside the build prerequisites. The bootstrap installs pinned versions of `just`, `cargo-nextest` and `spec-test` under your user account. It replaces those three commands in `~/.local/bin`. These tools are for development only.

```sh
./scripts/setup-tools.sh
export PATH="$HOME/.local/bin:$PATH"
just test plan
just test unit
```

| Command | What it checks |
| --- | --- |
| `just test` or `just test unit` | Locked Rust workspace tests while editing |
| `just test plan` | Inspect the feature rules |
| `just test spec` | Run Nextest and verify fresh evidence at a clean Git revision, including a missing-scenario negative control |
| `just test ci` | Check architecture, formatting, Clippy, spec evidence and doctests |
| `just test integration` | Exercise a Linux kernel mount, an isolated S3 emulator and video seeks |
| `just test all` | Combine the Rust CI and Linux integration checks |
| `just test swift` | Check Swift boundaries and run the launcher domain and application scenarios with Swift 6 |
| `just up` and `just down` | Start and remove the disposable development Floci container on `127.0.0.1:4566` |

Use `just up` for interactive experiments with Docker Engine 28 or newer. Earlier versions have a [localhost publishing limitation](https://docs.docker.com/engine/network/port-publishing/). Its storage is temporary and `just down` discards its contents. For that emulator only, use a dedicated shell with `AWS_ENDPOINT_URL=http://127.0.0.1:4566`, `AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test` and `AWS_REGION=us-east-1`. The integration suite starts separate instances on ephemeral ports and supplies its own credentials. It does not require `just up`.

The Swift suite runs separately on Linux and macOS. The desktop executable requires macOS. See [contributor guidance](AGENTS.md), [the module map](docs/ARCHITECTURE.md) and [the read specification](design/features/storage/reads.md) before changing behavior.
