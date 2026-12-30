# Nessa Storage

Search and edit live files directly from the command line, mount the same project on two machines or give a build its own writable copy of a published revision. For large source media, mount a single S3 object as a read-only file and seek through it on demand.

**Early prototype.** Use disposable projects and trusted collaborators. The writable CLI has been exercised on Linux with FUSE and an S3 emulator. The macOS launcher opens writable R2 and Railway projects and read-only videos. Native Finder and FSKit verification is in progress. Windows support is pending.

**Choose a write mode before starting.** For live edits to the same files, use one [coordinator](#coordinate-live-edits-on-linux). Independent mounts exchange revisions and can produce conflict files or both succeed at exclusive creation. Neither mode is ready for databases or applications that require full POSIX locking.

## Try it on macOS

Build the app on macOS 14 or newer and open it from Finder. Select **Project** to work in an independent cloud project with local recovery. See the [Mac setup and mount guide](apps/macos/README.md).

## Try it on Linux

Use Rust 1.97 or newer, a C toolchain, CMake, and FUSE 3 with access to `/dev/fuse`.

```sh
cargo build --release --locked -p nessa-storage
```

## Choose an object store

The same `s3://bucket/key` and `s3://bucket/project` addresses work across providers. The endpoint selects the service. Keep the bucket name in the URI and supply the service's S3 API base URL separately. An AWS account is only needed for AWS.

| Object store | `AWS_ENDPOINT_URL` | `AWS_REGION` | Where the bucket goes |
| --- | --- | --- | --- |
| Amazon S3 | Leave unset | Bucket's AWS region | AWS SDK default |
| [Cloudflare R2](https://developers.cloudflare.com/r2/api/s3/api/) | `https://<account-id>.r2.cloudflarestorage.com` | `auto` | URL path |
| [Railway Buckets](https://docs.railway.com/storage-buckets) | `https://t3.storageapi.dev` | `auto` | Hostname for current buckets |
| Other compatible services | Trusted HTTPS base URL | Provider's signing region | URL path |
| Local Floci | `http://127.0.0.1:4566` | `us-east-1` | URL path |

Supply `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` through your secret manager. Use the S3 key pair from your bucket provider. Set `AWS_SESSION_TOKEN` only for credentials that come with a session token. Scope access to the required bucket and operations. Nessa reads these settings once when it starts. It does not load profiles or renew credentials. An explicit `AWS_REGION` wins. The default is `auto` for the recognized Railway and R2 endpoints and `us-east-1` elsewhere. Plain HTTP is restricted to loopback.

For R2, copy the S3 API endpoint from the dashboard. Use the matching `.eu.r2.cloudflarestorage.com` or `.fedramp.r2.cloudflarestorage.com` endpoint for a jurisdiction-specific bucket. For Railway, use the endpoint and generated bucket name from **Credentials**. The name must form one lowercase DNS label without dots. Older Railway buckets marked path-style at the same endpoint are unsupported. Custom endpoints reject names ending in `--x-s3` or `--xa-s3` because the AWS SDK applies S3 Express signing rules to them.

For example, with credentials already loaded, read a small range of an existing private object. Replace the account ID, bucket and key with your own values. For Railway change the endpoint to `https://t3.storageapi.dev`.

```sh
export AWS_ENDPOINT_URL="https://<account-id>.r2.cloudflarestorage.com"
export AWS_REGION=auto
./target/release/nessa-storage probe s3://example-bucket/media/clip.mov \
  --offsets 0 --length 4096
```

Use [single-object streaming](#stream-a-single-object) for existing media. For an editable directory choose a fresh prefix and [check the provider](#check-an-object-storage-provider) in a dedicated scratch bucket first. A range read alone cannot establish safe writes. The [offline tests](crates/s3/src/tests/addressing.rs) inspect signed requests. The integration tests use Floci. Live R2 and Railway conformance remains unverified.

## Share a project

Use an existing bucket and a fresh prefix. Give each project a dedicated local state directory. Changing the endpoint selects a separate destination and does not migrate existing files or pending edits. The project stores its own revision objects under `.nessa/revisions/`. It cannot import an existing folder of S3 keys. Give the server or independent writers permission to list this prefix, read and create revisions, and read and conditionally create `.nessa/write-claim`. Require conditional creation with `If-None-Match: *` and prevent deletion and unconditional overwrite. The backend must offer strongly consistent reads and lexicographic listing. Existing revisions may contain bytes needed by the latest version. Exclude them from expiration policies.

The first successful claim permanently chooses independent mounts or binds the project to one coordinator identity. Protect the claim like the revisions. Even if startup later fails, the claim may exist. Upgrade all writers together and stop older binaries before starting. Direct bucket writers can bypass these rules.

### Coordinate live edits on Linux

On one persistent host, start a server with storage credentials. Keep the entire private state directory, including its hidden files and lock directory. Never copy a live identity to a second server. Use a fresh project prefix for this example.

```sh
state="$HOME/.nessa-live"
mkdir -m 700 -p "$state"
./target/release/nessa-storage project serve s3://example-bucket/projects/live \
  "$state/project.sock" --journal "$state/project.pending" --agent coordinator
```

In another terminal on that host, mount the project. Attached clients need no S3 credentials.

```sh
mkdir -p "$HOME/live-project"
./target/release/nessa-storage project attach "$HOME/.nessa-live/project.sock" "$HOME/live-project"
```

A Linux attach uses one FUSE worker by default. Set `--workers 2` or `--workers 4` to compare workloads with overlapping filesystem callbacks. Each mount still uses one ordered coordinator connection. See [Linux measurements](docs/design.md#linux-lookup-and-scheduling-costs) for worker counts, kernel requests and object traffic.

The server can return the first directory page when opening a directory it has already listed. A directory handle keeps its original listing. Reopen it to see a peer's changes. The server packs sizes, types and executable bits with the names it lists. By default every live lookup and attribute check still reaches the server. Sequential reads can bring back more of the last 64 KiB chunk already needed for the read. These caches use memory only.

By default, a repeat read asks the coordinator whether the saved bytes still match the file. This saves bandwidth. On Linux, for bursts of reads on the same open file, you can use this attach command instead.

```sh
./target/release/nessa-storage project attach --read-delegations "$HOME/.nessa-live/project.sock" "$HOME/live-project"
```

This option also lets the mount reuse linked names and attributes it has already looked up, including parent directories. It can also reuse a confirmed missing name while the directory grant and parent remain valid. The first lookup goes to the server. A writer can request those permissions back before changing any name or file. The cache works with ordinary directories, including trees without version control.

A second read inside a saved range can grant brief permission for local reads. While directory permission is current, a validated read-only open can also answer metadata, EOF and matching resident reads locally. A waiting writer asks the reader to return that permission early. If the reader is unreachable, the writer waits for protection to expire. A file grant or ordinary directory grant can block it for up to 160 ms. On a slow link a directory grant can block it for up to 1,600 ms. Leave this option off for contended files or if the client's elapsed clock could freeze, roll back or advance at less than half the server's rate, including during VM suspension or migration. See [timing assumptions and measurements](docs/design.md#delegated-reads-on-a-live-checkout).

Upgrade both ends together. Attach checks coordinator protocol 7 before mounting. With four workers, eligible read-only opens and releases can share a request. The coordinator still acknowledges each handle operation. The coordinator waits at least 1,600 ms at startup to cover prior grants. See [directory caching, search and transfer measurements](docs/design.md#directory-delegations-and-storage-traffic) for measurements and limits. Before any downgrade, unmount every client, stop the coordinator and allow at least 1,600 ms for outstanding permissions to expire. Never restart an older coordinator while clients could still be using grants.

On a second host, forward the socket privately with OpenSSH. Replace the SSH destination and absolute server path. Leave the tunnel open, then run the same attach command in a second terminal there.

```sh
mkdir -m 700 -p "$HOME/.nessa-live"
ssh -N -o ExitOnForwardFailure=yes -o StreamLocalBindMask=0177 \
  -L "$HOME/.nessa-live/project.sock:/srv/example/.nessa-live/project.sock" example@server
```

Only forward for trusted peers. Each socket must belong to the connecting user on that host in an owner-only directory with protected ancestors. Access grants full project control. There is no per-user authorization. The server records one agent name for all clients.

A successful linked write has reached the server's local recovery journal. Use file `fsync` to wait for S3 publication. During an upload other sessions can read and journal edits. A failed sync leaves the result uncertain. Keep the journal and check the recovered state before repeating a write. Appends reserve the current end per FUSE write request. A large syscall can split across requests. With competing appends the kernel's file position may differ from where the bytes landed. Open handles follow renames. Replacing or unlinking a file leaves old handles usable until close.

Linux supports exclusive creation and nonblocking `flock`. Contended blocking locks return `EOPNOTSUPP`. **POSIX byte-range locks can succeed independently on different hosts.** Avoid applications that rely on them.

Close files and unmount clients with `fusermount3 -u "$HOME/live-project"` before stopping the tunnel and server. After a disconnect or an ambiguous write error, unmount, restore the same server from its state if needed and attach again. Inspect the data before retrying. A request may have completed. Remove a stale socket only after verifying its process has stopped. See [ordering, durability and limits](docs/design.md#one-order-for-live-operations).

### Run a coordinator for one tenant

On a trusted Linux host, provision a separate unprivileged account and persistent private state directory for each isolated worker. Supply credentials restricted to its project prefix. For this example that prefix is `s3://example-bucket/base/tenants/t1/projects/p1`. Include the necessary list permission. Use an absolute state path with protected ancestors and no symlinks.

```sh
state="$HOME/.nessa-t1-p1"
mkdir -m 700 "$state"
./target/release/nessa-storage project serve-tenant \
  --root s3://example-bucket/base --tenant t1 --project p1 \
  --state-dir "$state" --agent worker
```

In another terminal under that account, use `export NESSA_SOCKET="$HOME/.nessa-t1-p1/project.sock"` with the commands below. A live mount can use `project attach "$NESSA_SOCKET" "$HOME/live-project"` with an empty mountpoint. Tenant and project IDs are 1–64 lowercase ASCII letters, digits, underscores or hyphens. Use opaque IDs. Give each fork its own state directory and supply both `--fork` and `--from`. Keep the entire directory across restarts. Do not reuse it for a different project.

The operator chooses the scope. Every client with access to that socket can operate on the project. **There is no per-user authorization or revocation.** Keep untrusted clients outside the coordinator account. See [trust boundaries and memory costs](docs/search-and-tenancy.md#deployed-by-a-trusted-operator).

The scoped server writes JSON Lines to stderr. Correlate events by `request_id`. It logs direct commands, mutations, locks and failures. Routine successful mount reads and handle operations get IDs but normally emit no records. Use `--trace-mount-reads` for short diagnostics. Restrict access and rotate logs. The 1,024-event queue and 250 ms shutdown drain are best effort. A later record can report `dropped_events`. Use command status and recovery state to determine whether a write succeeded.

### Use a live project without a mount

Start the coordinator above. With the release binary on your path, point the CLI at its private socket. No S3 credentials or FUSE mount are needed on the client. A socket grants read and write access to the project. Share it only with trusted clients.

```sh
export NESSA_SOCKET="$HOME/.nessa-live/project.sock"
nessa-storage ls --json
printf 'review pending\n' | nessa-storage put notes.txt --create-only
nessa-storage search 'review pending' --json
nessa-storage cat notes.txt --offset 0 --length 6
```

Use `--socket PATH` to override the environment for one command. Paths are relative to the project root. Each listing or search selects one live view, including journaled changes. Reissue the command to see later edits.

| Command | Result |
| --- | --- |
| `ls [DIRECTORY]` | List immediate entries as project-relative paths. Use `--json` for one object per line with path, kind, size and executable status. |
| `search TEXT [PATHS...]` | Find files containing the exact case-sensitive bytes, including hidden and binary files. Search the whole tree by default, or name up to 32 files or directories. Supply 1 to 4,096 bytes of text. Use `--json` for one path object per line or `--null` for NUL-delimited paths. |
| `cat PATH` | Stream raw bytes, optionally starting at `--offset` and capped by `--length`. |
| `put PATH` | Read up to 1 MiB from stdin and replace the entire file, preserving its executable bit, or create it in an existing directory. Use `--create-only` to refuse overwrites. |

Success exits with 0. An empty search exits with 1. Direct command errors exit with 2 and write diagnostics to stderr. Check status before trusting streamed output. A failed command may have emitted a partial result. An interrupted put can have taken effect. Inspect the file before deciding whether to try again. A successful put has reached publication.

Each search selects one view and checks the current paths. The coordinator records compact summaries of fully verified files. Broad scans defer trigram indexing until a later search needs the bytes again. A summary can answer a one-byte query exactly or rule out a longer term. The trigram index can rule out more files. After a complete scan the coordinator can skip whole groups of files in the same view. Accepted direct puts and mounted writes can also supply verified bytes for indexing. Chunk filters narrow reads in large files. A common term may still read most of the data. See the [measurements](docs/design.md#coherent-reads-and-search-groups) for first use, repeat queries and restart.

The coordinator may use up to 96 MiB for `search-index` inside the journal’s private lock directory. The file contains digests and facts about bytes in the project. Protect it like project data. Restart can reuse intact summaries, rebuild postings and recover verified matches and misses. The index stores a digest of each literal with the content identity and decision. Someone with the file can test guesses for a search term. Keep it private and writable only by the trusted coordinator owner. Checksums detect accidental damage. They cannot protect this cache from a malicious owner. A search can finish before its cache entries reach disk. The current format skips older batches and rebuilds on demand. Compact filters can cause extra checks after restart. A missing or damaged cache causes extra reads. An append failure stops background cache writes for that coordinator. Searches can still retry. If the file is damaged, stop the coordinator and inspect it before removing only that file. Preserve the journal, its lock directory and coordinator identity. See [search design and the proposed hosting boundary](docs/search-and-tenancy.md).

### Keep an agent connection open

Use `nessa-storage session` for a series of commands over the same private socket. Set `NESSA_SOCKET` as above or pass `--socket PATH`. Send one JSON object per line.

```sh
nessa-storage session <<'REQUESTS'
{"op":"ls"}
{"op":"search","text":"review pending"}
{"op":"cat","path":"notes.txt","offset":0,"length":16}
REQUESTS
```

Search accepts a `paths` array and listing accepts a directory `path`. Both default to the root. Reads return chunks such as `{"hex":"6869"}`. Send `{"op":"put","path":"todo.txt","text":"review pending","create_only":true}` to create a file. A put accepts exactly one of `text` or `hex` and up to 1 MiB of decoded bytes. Omit `create_only` to allow replacement.

Read through `{"done":true}` for each command, including a search with no matches. Commands run sequentially. Each sees a fresh view. A failure ends the session with status 2 and a diagnostic on stderr. Discard partial output if you see `{"done":false}` or lose the stream before success. A write might already have taken effect. Check its state before retrying. The coordinator closes an idle session after 60 seconds. Start a new session to resume.

### Reuse verified bytes on Linux

The Linux attachment is private to the mounting user. Its kernel entries and attributes have zero validity. Directory grants can still save coordinator calls. Explicit access and executable checks use current permissions.

Use `project attach --cache-mib 256 "$NESSA_SOCKET" "$HOME/live-project"` to give one client up to 256 MiB of anonymous kernel pages. The default is 0 and the maximum is 1,024 MiB. This uses memory and may use swap. The client keeps no persistent download directory. Every reopen still goes through the coordinator. A read can use up to four adjacent resident ranges of one inode, generation and size. With `--read-delegations`, that open can confirm resident bytes of the same generation and size under a current directory grant. Otherwise the client asks the coordinator to confirm the read. The client protects frequently reused, validated ranges within a quarter of its budget. A long scan can still displace them. The S3 adapter reuses overlapping bytes from the same immutable revision and grows sequential read-ahead up to 1 MiB. See [measurements above the cache budget](docs/design.md#searches-above-the-cache-budget).

### Work on a writable fork

Use `--fork NAME --from N` to give a build its own writable history starting at published revision N. Use the same pair to reopen it. Choose a different pair for a separate fork. The base must remain available and immutable. No full checkout is copied when opening the fork.

```sh
project=s3://example-bucket/projects/live
mkdir -p "$HOME/build-tree"
mkdir -m 700 -p "$HOME/.nessa-build"
nessa-storage project mount "$project" "$HOME/build-tree" \
  --fork build --from 9 --agent builder --journal "$HOME/.nessa-build/build.pending"
```

Use a private journal per mount. The name is 1–64 ASCII letters, digits, hyphens or underscores. `--from` is a positive published revision with room for a next revision. Later parent writes stay separate. Fork writes never merge into the parent automatically. A fork shares the parent bucket and its access controls.

`project log`, `project cat` and `project snapshot` accept the same pair. To share a fork live, start `project serve` with the pair and attach clients to its socket. As with the main project, choose one write mode for each fork. An independent writable mount uses the exchange and conflict behavior below.

### Mount a published revision for reading

Use a snapshot for repeated searches, build inputs or comparisons that should stay at one revision. Use credentials with read access to the project and its history. Choose a positive revision from the log. This example uses revision 9.

```sh
project=s3://example-bucket/projects/live
./target/release/nessa-storage project log "$project" --limit 10
mkdir -p "$HOME/project-at-9"
./target/release/nessa-storage project snapshot "$project" "$HOME/project-at-9" --revision 9
```

The command stays in the foreground. It makes no write claim and creates no journal. A missing revision fails at startup. Keep the referenced objects immutable and available. Uncached reads can still fail if storage becomes unavailable.

The snapshot excludes unpublished changes. It never switches to a newer revision. Mount a new revision to see later work or use the live mount for edits. Put build outputs in a separate writable directory. The kernel can retain data and directory entries in memory across opens. Linux can also remember a confirmed missing name for 60 seconds within that revision. Cache eviction can cause another download. Close files and use Ctrl+C to unmount.

### Exchange revisions with independent mounts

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

### History and storage limits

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

## Check an object storage provider

`./scripts/floci.sh test` runs the synthetic checks locally. For a live check, use an existing **disposable, dedicated bucket** and short-lived credentials scoped to it. The probe creates small objects, reads and conditionally deletes them. Requests, traffic and retained versions may incur charges. Use a bucket without retention policies. Never use a project bucket.

| `NESSA_S3_PROVIDER` | `AWS_ENDPOINT_URL` | Addressing in the probe |
| --- | --- | --- |
| `railway` | `https://t3.storageapi.dev` | Virtual host, current buckets with dot-free names |
| `r2` | `https://<account-id>.r2.cloudflarestorage.com` | Path |
| `b2` | `https://s3.<region>.backblazeb2.com` | Path |

Set those variables, `AWS_REGION`, `NESSA_S3_SCRATCH_BUCKET`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, if applicable, `AWS_SESSION_TOKEN` through your secret manager. Use the provider's signing region. Run one provider at a time.

```sh
NESSA_S3_ALLOW_SCRATCH_WRITES=1 just test providers
```

The [probe](crates/s3/tests/providers.rs) races two create-only writes, retries the winner, checks listing, reads with matching and stale validators and checks cleanup. If a request fails or the version is uncertain, inspect the scratch bucket for leftover versions under `nessa-storage-conformance/`. The probe never provisions a live bucket. Passing covers the tested operations only. The probe and the application share [endpoint selection and signing defaults](design/features/storage/addressing.md). Only the live probe needs `NESSA_S3_PROVIDER` and scratch settings. Floci rejects `auto` because it requires a published AWS region.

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
| `just test providers` | [Probe one explicitly configured live scratch bucket](#check-an-object-storage-provider). Excluded from `all`. |
| `just test coordinated` | Check directory snapshots, metadata, streaming, lock behavior, disconnection and crash recovery with two Linux mounts and isolated Floci |
| `just bench coordinated` | Compare directory listings, nested path checks, recursive content searches, sequential and repeated reads, competing writes and syncs with native ext4 on Linux |
| `just profile-fuse < capture.trace` | [Summarize elapsed kernel FUSE requests](docs/fuse-profile.md) from a saved Linux tracefs snapshot |
| `just test fuse-profile` | Check pairing, trace integrity and aggregate reporting with offline fixtures |
| `just test integration` | Run kernel, S3, media and project tests |
| `just test all` | Combine the Rust CI and Linux integration checks |
| `just test swift` | Check Swift boundaries and run launcher scenarios with Swift 6, including native adapter tests on macOS |
| `just up` and `just down` | Start and remove the disposable development Floci container on `127.0.0.1:4566` |

Use `just up` for interactive experiments with Docker Engine 28 or newer. Earlier versions have a [localhost publishing limitation](https://docs.docker.com/engine/network/port-publishing/). Its storage is temporary and `just down` discards its contents. For that emulator only, use a dedicated shell with `AWS_ENDPOINT_URL=http://127.0.0.1:4566`, `AWS_ACCESS_KEY_ID=test`, `AWS_SECRET_ACCESS_KEY=test` and `AWS_REGION=us-east-1`. The integration suite starts separate instances on ephemeral ports and supplies its own credentials. It does not require `just up`.

Run `NESSA_SCALE_FILES=1000000 just bench scale` on Linux to test one million eight-byte files in one directory. The native copy alone needs about five GiB of temporary space and one million free inodes. Allow additional room for the build, Docker and Floci. Use a disposable disk with enough space. See [scale measurements and limitations](docs/design.md#lazy-traversal-benchmark-on-linux).

The Swift suite runs separately on Linux and macOS. The desktop executable requires macOS. See [contributor guidance](AGENTS.md), [the module map](docs/ARCHITECTURE.md) and the [read](design/features/storage/reads.md), [project](design/features/storage/projects.md), [chunk](design/features/storage/chunks.md), [page and group commit](design/features/storage/pages.md), [lazy traversal](design/features/storage/lazy.md), [coordination](design/features/storage/coordination.md), [read delegation](design/features/storage/delegation.md), [metadata, read-ahead and recall](design/features/storage/metadata.md) and [directory delegation and fetch](design/features/storage/browse.md) specifications before changing behavior.

### Evaluating streaming reads

Run `just eval fskit` on an Apple silicon Mac to replay real application read offsets against a synthetic source and check traffic, cache use, retries and export recovery. `just eval fskit portable` runs the Python subset. `just eval fskit jitter` isolates virtual transfer delays and reports byte-delivery deadlines at two consumption rates. Measure frame timing separately on a real mount. See the [FSKit eval guide](evals/fskit/README.md) for JSON fields, recorded observations and the separate timed replay.

Run `just eval fskit regional` for offline regional S3 response checks. The read-only Mac lab also tests [explicit, version-pinned video proxies](evals/fskit/Ranges/representation.md). The shipped mount does not transcode files or substitute proxies.

The [indexed seek lab](evals/fskit/seek-plan.md) includes a separate ingestion step. `just eval fskit ingest` checks indexing and atomic publication offline. `just ingest fskit SOURCE RECEIPT OUTPUT` requires the specified synthetic inputs and ffprobe. Use private directories outside the repository for all generated material.
