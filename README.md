# Nessa Storage

Mount a versioned project on two machines and edit it with ordinary filesystem tools. For large source media, mount a single S3 object as a read-only file and seek through it on demand.

**Early prototype.** Use disposable projects and trusted collaborators. The writable CLI has been exercised on Linux with FUSE and an S3 emulator. The macOS launcher handles single objects. Windows support is pending.

**Concurrent writers.** Two mounts can both report success creating the same exclusive lock file. Separate appends can produce separate files. Use separate writable projects for Git worktrees, databases and other tools that require exclusive access. See the [comparison with native file operations](docs/design.md#two-writers-on-the-same-file).

## Try it on Linux

Use Rust 1.97 or newer, a C toolchain, CMake, and FUSE 3 with access to `/dev/fuse`. On macOS 14 or newer, see the [macFUSE and SwiftUI launcher instructions](apps/macos/README.md).

Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the launching environment. Use short-lived credentials scoped to the example you run and set `AWS_SESSION_TOKEN` for temporary credentials. `AWS_REGION` defaults to `us-east-1`. The client reads these variables once and does not load profiles or renew credentials. For a trusted S3-compatible service, set `AWS_ENDPOINT_URL` to its HTTPS endpoint. Overrides use path-style addressing. Plain HTTP is restricted to loopback.

```sh
cargo build --release --locked -p nessa-storage
```

## Share a project

Use an existing bucket and a fresh prefix. The project stores its own revision objects under `.nessa/revisions/`. It cannot import an existing folder of S3 keys. Give each writer permission to list this prefix, read revisions and create new revisions. Require conditional creation with `If-None-Match: *` and prevent deletion and unconditional overwrite. The backend must offer strongly consistent reads and lexicographic listing. Existing revisions may contain bytes needed by the latest version. Exclude them from expiration policies.

Run this in a terminal on each machine. Set `agent=bob` on the second one. Give each writer a unique name and a private, persistent journal outside the mount. On an ephemeral machine, a journal on ephemeral disk will disappear with the machine.

```sh
agent=alice
project=s3://example-bucket/projects/demo
state="$HOME/.local/state/nessa-storage/$agent"
mkdir -p "$HOME/nessa-project"
mkdir -m 700 -p "$state"
./target/release/nessa-storage project mount "$project" "$HOME/nessa-project" \
  --agent "$agent" --journal "$state/demo.pending"
```

In another terminal, save a file on Alice's machine. Reopen it on Bob's after it syncs.

```sh
mkdir -p "$HOME/nessa-project/src"
printf 'fn main() {}\n' > "$HOME/nessa-project/src/main.rs"
```

A successful file flush on close records pending edits in the local journal. Overlapping flushes can share a sync. Each changed file waits for its group to reach disk. The mount checks for work every 100 ms by default, plus request time. Shorter intervals with `--poll-ms` cost more requests even when idle. A successful `fsync` on the file waits for publication. Check errors on both close and fsync. Close files and use Ctrl+C to unmount. Keep the journal after any failure. To retry, remount with the same project, endpoint, agent and journal.

If both writers open the same version of `src/main.rs` and save different bytes, the first published edit keeps the name. The other becomes a sibling such as `src/main.rs.conflict-bob`. Both machines see both files. Review and merge them manually. An editor that replaces a file by renaming a temporary file uses the destination visible at rename time. A change already visible then can be replaced without a conflict copy. Previous published bytes remain in history.

```sh
./target/release/nessa-storage project log s3://example-bucket/projects/demo --limit 10
./target/release/nessa-storage project cat s3://example-bucket/projects/demo src/main.rs
```

Add `--revision N` to `project cat` to read a file from a revision shown by the log. A revision can batch several saves. A file must exist at the selected revision.

Files larger than 64 KiB use **64 KiB chunks**. After conversion, an isolated edit within one chunk publishes that chunk and index metadata. Above 512 entries the index splits into pages. On a paged project the mount loads the root first and fetches leaves on demand. An open directory lists one snapshot. Reopen it to see later changes. The journal stores changed paths, their original values and required ancestors. Restarting from a sparse journal requires access to the original remote revision. Earlier single-span files and flat indexes remain readable. The first partial edit of a large legacy file can read and republish the entire file. Upgrade all clients together. Older clients can fail to open a paged revision, a chunked file or an updated journal.

Paged projects can hold up to **1,250,000 files and directories** below the root. Long names, metadata size, page count and chunk limits can reduce that capacity. The [Rust domain](crates/core/src/project.rs) separately limits a flat snapshot and the paths involved in a pending edit to 20,480 entries. A single large directory move can exceed that working set. Publish smaller batches when importing files.

The writable limits include **256 MiB per file**, **32 MiB of pending payload per tree**, **65,536 chunk spans per working tree** and **262,144 chunk spans per paged revision**. To write more than 32 MiB, publish smaller batches with `fsync` before continuing. An ordinary copy that writes more than the pending budget before syncing can fail. Keep large media originals on the streaming mount below. See [project semantics and measurements](docs/design.md#shared-workspaces) for recovery and performance details.

## Stream a single object

Use read-only access to the source.

```sh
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
./scripts/project-smoke.sh
./scripts/floci-media-smoke.sh
```

The [project test](scripts/project-smoke.py) checks two real Linux mounts, historical reads, independent saves, conflicts and remount. It also measures local and peer-visible latency. The Linux smoke tests require Docker Engine 28 or newer, FFmpeg, Python 3 with boto3, curl and the standard Linux command-line utilities including `fusermount3`. The media test starts an isolated [Floci](https://github.com/floci-io/floci) container on loopback, uploads a generated silent MOV, checks the bytes and read-only mount, compares three decoded frames against the original, and checks that the mount transferred less than the full object. The temporary media and container are removed on exit.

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
| `just bench scale` | Compare 10,000 generated files on native disk and FUSE, including verified traversal, writes, sync and remount |
| `just bench projects` | Compare release-mode FUSE with native disk using the same 8 MiB file and 4 KiB edits on Linux with Floci |
| `just test projects` | Run the two-writer FUSE test with isolated Floci |
| `just test integration` | Run kernel, S3, media and project tests |
| `just test all` | Combine the Rust CI and Linux integration checks |
| `just test swift` | Check Swift boundaries and run the launcher domain and application scenarios with Swift 6 |
| `just up` and `just down` | Start and remove the disposable development Floci container on `127.0.0.1:4566` |

Use `just up` for interactive experiments with Docker Engine 28 or newer. Earlier versions have a [localhost publishing limitation](https://docs.docker.com/engine/network/port-publishing/). Its storage is temporary and `just down` discards its contents. For that emulator only, use a dedicated shell with `AWS_ENDPOINT_URL=http://127.0.0.1:4566`, `AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test` and `AWS_REGION=us-east-1`. The integration suite starts separate instances on ephemeral ports and supplies its own credentials. It does not require `just up`.

Run `NESSA_SCALE_FILES=1000000 just bench scale` on Linux to test one million eight-byte files in one directory. The native copy alone needs about five GiB of temporary space and one million free inodes. Allow additional room for the build, Docker and Floci. Use a disposable disk with enough space. See [scale measurements and limitations](docs/design.md#lazy-traversal-benchmark-on-linux).

The Swift suite runs separately on Linux and macOS. The desktop executable requires macOS. See [contributor guidance](AGENTS.md), [the module map](docs/ARCHITECTURE.md) and the [read](design/features/storage/reads.md), [project](design/features/storage/projects.md), [chunk](design/features/storage/chunks.md), [page and group commit](design/features/storage/pages.md) and [lazy traversal](design/features/storage/lazy.md) specifications before changing behavior.
