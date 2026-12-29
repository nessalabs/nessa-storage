# Storage module map

The CLI composes the single-object reader and the writable project workspace. The desktop launcher starts that CLI with an object URI and an empty directory. The arrows point from consumers to code they depend on.

```mermaid
flowchart LR
    App[macOS launcher] -->|subprocess| CLI[CLI composition]
    CLI --> Cmd[Command runner]
    CLI --> S3[AWS adapter]
    CLI --> FUSE[Mount adapter]
    Cmd --> Reader[Reader and source port]
    S3 -->|implements RangeSource| Reader
    FUSE --> Reader
    Reader --> Core[Storage domain]
    Cmd --> Workspace[Project workspace and ports]
    CLI --> Link[Private socket adapter]
    Link --> Coordinator[Ordered operations and client port]
    Cmd -->|Direct commands| Link
    FUSE --> Coordinator
    Coordinator --> Workspace
    Coordinator --> Core
    FUSE --> Workspace
    S3 --> Workspace
    CLI --> Journal[File journal]
    Journal --> Workspace
    S3 --> Records[Record codec]
    Journal --> Records
    Records --> Workspace
    Workspace --> Core
    Cmd --> Core
    FUSE --> Core
```

## Where a change belongs

| Owner | Responsibility | Evidence |
| --- | --- | --- |
| [Domain](../crates/core/src/lib.rs) | Literal bucket and key, filename validity, block layout, clipping and boundary arithmetic. No infrastructure dependencies. | [Finite enumeration and name cases](../crates/core/tests/domain.rs) |
| [Reader](../crates/reader/src/lib.rs) | One object per reader, aligned batches, miss sharing, payload budget and statistics. The caller supplies a `RangeSource`. | [Concurrent readers and injected failures](../crates/reader/tests/reader.rs) |
| [S3](../crates/s3/src/lib.rs) | Convert a pinned object into a range source. [AWS transport](../crates/s3/src/aws.rs) owns requests and [runtime](../crates/s3/src/runtime.rs) enforces deadlines. | [Fake HTTP responses](../crates/s3/src/tests.rs) and [live emulator](../crates/s3/tests/floci.rs) |
| [Mount](../crates/mount/src/fuse.rs) | Translate kernel operations into reader calls. The [native host](../crates/mount/src/fuse/native.rs) supplies target inspection, attributes, signals and session effects. | [Substitute host and opt-in kernel test](../crates/mount/src/fuse/tests.rs) |
| [Command runner](../crates/cli/src/commands.rs) | Own command execution, opener, clock and mount ports, plus output sinks. [Main](../crates/cli/src/main.rs) constructs the production values. | [Command scenarios](../crates/cli/src/tests.rs) |
| [Project domain](../crates/core/src/project.rs) | Set entry and payload budgets, validate trees and authors, compare file identities, merge edits and allocate conflict names. | [Tree and merge scenarios](../crates/core/tests/project.rs) |
| [Live identities](../crates/core/src/identity.rs) | Bind names to inodes, track references, detach replaced files and arbitrate whole-file locks. | [Lifetime and contention](../crates/core/tests/identity.rs) |
| [Live metadata](../crates/project/src/coordinated/metadata.rs) | Reuse lookup facts and [first directory pages](../crates/project/src/coordinated/directory.rs) only for the current immutable view. The [client listing](../crates/project/src/coordinated/cache/listing.rs) belongs to an open handle. | [Names](../crates/project/tests/coordinated/names.rs) and [pinned listings](../crates/project/tests/coordinated/directory.rs) |
| [Coordinator](../crates/project/src/coordinated.rs) | Own the workspace, order session operations, validate replies, track detached data and stop after uncertain journal persistence. | [Shared file scenarios](../crates/project/tests/coordinated.rs) |
| [Direct commands](../crates/cli/src/direct.rs) | Parse project-relative arguments, select a socket, bound stdin and render paths, JSON lines or raw bytes. [Agent sessions](../crates/cli/src/direct/session.rs) reuse the commands over JSON Lines. The [transport](../crates/cli/src/project/link/direct.rs) checks numbered acknowledgements, progress and terminal status. | [Command tests](../crates/cli/src/direct/tests.rs), [session cases](../crates/cli/src/direct/session/tests.rs) and [socket tests](../crates/cli/src/project/link/direct/tests.rs) |
| [Direct operations](../crates/project/src/coordinated/direct.rs) | The coordinator admits a put through its writer barrier. [Scans](../crates/project/src/coordinated/direct/scan.rs) read one view and reuse [verified content decisions](../crates/project/src/coordinated/direct/scan/cache.rs). [Byte filters](../crates/project/src/coordinated/direct/scan/summary.rs) answer single-byte queries exactly and can exclude longer terms. The [scheduler](../crates/project/src/coordinated/direct/scan/parallel.rs) keeps output ordered and respects [store locality](../crates/s3/src/project.rs). | [Search and listing](../crates/project/src/coordinated/direct/scan/tests.rs) and [write ordering](../crates/project/tests/coordinated/direct/put_tests.rs) |
| [Search reuse](../design/features/storage/sweep.md) | [Exact queries](../crates/project/src/coordinated/direct/scan/cache/hot.rs) stay in memory. [Summary persistence](../crates/project/src/coordinated/direct/scan/cache/persistence.rs) batches verified filters through the [private file adapter](../crates/journal/src/search_index.rs). The journal remains the recovery authority. | [Replay](../crates/project/src/coordinated/direct/scan/cache/persistence/tests.rs), [disk checks](../crates/journal/src/search_index/tests.rs), [parallel reads](../crates/project/src/coordinated/direct/scan/parallel/tests.rs) and [storage windows](../crates/s3/src/tests/fetch.rs) |
| [Linux page backing](../crates/cli/src/project/link/pages/linux.rs) | Bound anonymous pages and byte ranges per connection. Pages and summaries both use [byte admission](../crates/project/src/coordinated/cache/admission.rs) under pressure. The [client](../crates/project/src/coordinated/cache.rs) checks every secondary hit against a validated open under a [current grant](../crates/project/src/coordinated/cache/browse.rs) or asks the coordinator. | [Allocation and eviction](../crates/cli/src/project/link/pages/linux/tests.rs) and [delegated reuse](../crates/project/src/coordinated/cache/tests/pages/sweep.rs) with [validation](../crates/project/src/coordinated/cache/tests/pages.rs) |
| [Writable fork](../crates/s3/src/project/fork.rs) | Check the immutable base and choose the physical namespace for parent history, fork records and the write claim. [The CLI](../crates/cli/src/project.rs) selects the same namespace for journal identity. | [Adapter tests](../crates/s3/src/tests/lazy/fork.rs) and [journal and CLI tests](../crates/cli/src/project/tests/forks.rs) |
| [Coordinated reads](../crates/project/src/coordinated/cache.rs) | [Predict adjacent demand](../crates/project/src/coordinated/cache/stream.rs) and keep one byte range per connection. The [coordinator](../crates/project/src/coordinated/engine.rs) owns generations, grant deadlines and writer admission. | [Grant, expiry and writer scenarios](../crates/project/tests/coordinated/leases.rs) |
| [Workspace](../crates/project/src/workspace.rs) | Stage ordered groups and coordinate the [sparse working set](../crates/project/src/workspace/projection.rs), base, [open write handles](../crates/project/src/workspace/pins.rs), publication attempt, synchronization and recovery using injected [store and journal ports](../crates/project/src/lib.rs). | [Concurrent saves, contention and restart](../crates/project/tests/workspace.rs) |
| [Project view](../crates/project/src/view.rs) | Define the immutable index port, overlay projected paths and deletions, resolve ancestors and enumerate immediate children. | [Sparse staging, collisions and recovery](../crates/project/tests/sparse.rs) |
| [Project content](../crates/project/src/content.rs) | Construct chunk identities, validate an immutable read view and update partial pieces through the workspace. The domain owns layout and byte limits. | [Read requests, overwrite and resize](../crates/project/tests/content.rs) |
| [Records](../crates/records/src/lib.rs) | Pack changed pieces and index stored spans. Encode checkpoints and [incremental changes](../crates/records/src/delta.rs) with exact span origins. | [Codec cases](../crates/records/src/tests.rs) |
| [Paged index](../crates/records/src/pages.rs) | Group short whole files before longer payloads, split ordered paths, [splice modified leaves](../crates/records/src/pages/splice.rs), limit historical sources and verify page descriptors and decoded trees. | [Reconstruction, reuse and bounds](../crates/records/src/pages/tests.rs) and [physical layout](../crates/records/src/pages/tests/locality.rs) |
| [Journal](../crates/journal/src/lib.rs) | Own private paths, the exclusive lock, [coordinator identity](../crates/journal/src/coordinator_identity.rs), [frame ordering and replay](../crates/journal/src/log.rs), durable append and atomic compaction. | [Restart, identity and filesystem failures](../crates/journal/src/tests.rs) |
| [Project S3 adapter](../crates/s3/src/project.rs) | Enforce [write admission](../crates/s3/src/project/claim.rs), list, conditionally create and read revisions. [Resolve pinned pages](../crates/s3/src/project/index.rs), check immutable origins, [combine and fetch independent ranges](../crates/s3/src/project/fetch.rs) and cache verified pages and payloads separately. | [Batch](../crates/s3/src/tests/fetch.rs), [window](../crates/s3/src/tests/windows.rs) and [lazy HTTP fixtures](../crates/s3/src/tests/lazy.rs), [Floci](../crates/s3/tests/floci.rs) and [provider checks](../crates/s3/tests/providers.rs) |
| [Writable mount](../crates/mount/src/fuse/project.rs) | Translate kernel requests, [queue overlapping flushes](../crates/mount/src/fuse/project/flush.rs), pin open handles, invalidate a read view on draft or storage changes and run a background worker for the attached session. | [Handle scenarios](../crates/mount/src/fuse/project/tests.rs) and [two-mount smoke test](../scripts/project-smoke.py) |
| [Directory stream](../crates/mount/src/fuse/project/directory.rs) | Keep a pinned view and an offset window for each directory handle. | [Cursor, failure and binding scenarios](../crates/mount/src/fuse/project/tests/directory.rs) |
| [Published snapshot](../crates/mount/src/fuse/project/snapshot.rs) | Mount one checked [published view](../crates/project/src/workspace.rs) read-only. Reuse the project's attributes, handles and directory windows. Select kernel caching and optional Linux handleless reads here. | [Permissions, reads and handles](../crates/mount/src/fuse/project/snapshot/tests.rs) and [kernel smoke test](../scripts/project-smoke.sh) |
| [Live publication](../crates/project/src/workspace/exclusive.rs) | The [coordinator](../crates/project/src/coordinated/engine.rs) orders publication attempts. The workspace verifies recovery, captures one durable attempt, uploads it and installs the validated result under the coordinator's lock. | [Concurrent reads and writes](../crates/project/tests/coordinated/parallel.rs), [recovery](../crates/project/tests/coordinated/durability.rs) and [sparse adoption](../crates/project/tests/sparse/coordinated.rs) |
| [Coordinated mount](../crates/mount/src/fuse/coordinated.rs) | Translate kernel flags, offsets, handles, local error codes and callbacks into operations through the client port. | [Mount and kernel checks](../crates/mount/src/fuse/coordinated/tests.rs) |
| [Private connection](../crates/cli/src/project/link.rs) | Check the protocol, serialize requests and manage socket lifetime, framing, [recall and heartbeats](../crates/cli/src/project/link/recall.rs) and shutdown. Supply [elapsed clocks](../crates/cli/src/project/clock.rs) through the project port. | [Socket tests](../crates/cli/src/project/link/tests.rs) and [two mounts](../scripts/coordinated.sh) |
| [Project commands](../crates/cli/src/project.rs) | Run mount, serve, attach, log and cat through injected effects. [Native composition](../crates/cli/src/project/native.rs) selects adapters and binds recovery identity. | [CLI tests](../crates/cli/src/project/tests.rs) |
| [Swift domain](../apps/macos/Sources/NessaStorageDomain/MountState.swift) | Decide how the current phase and an event change state, and which action is required. | [Transition tests](../apps/macos/Tests/NessaStorageDomainTests) |
| [Swift application](../apps/macos/Sources/NessaStorageApplication/MountController.swift) | Coordinate one session, process handles, mount observations and cleanup using [effect protocols](../apps/macos/Sources/NessaStorageApplication/LauncherEffects.swift). | [Fake launcher tests](../apps/macos/Tests/NessaStorageTests/MountControllerTests.swift) |
| [Desktop executable](../apps/macos/Sources/NessaStorage) | Convert typed outcomes to [presentation](../apps/macos/Sources/NessaStorage/MountPresentation.swift), render SwiftUI and supply [native effects](../apps/macos/Sources/NessaStorage/MacLauncherEffects.swift). | Native SwiftPM build, package and interactive Mac checks |

## Trace a read

For a [live project](../design/features/storage/delegation.md), a client asks the server to validate the open handle, generation and range. The coordinator can release its operation lock while reading the selected view. It rechecks the session and generation before granting reuse. A Linux client with permission may answer a contained read locally until the deadline. Conflicting writers request an early return of permission. They release the operation lock while waiting and check the target again before applying changes. The [socket scenarios](../crates/cli/src/project/link/tests/recall.rs) cover callbacks crossing requests and loss of the reply. The [design notes](design.md#delegated-reads-on-a-live-checkout) describe the clock requirement. The [framing adapter](../crates/cli/src/project/link/frame.rs) combines header and body writes while preserving [separate deadlines](../crates/cli/src/project/link/frame/tests.rs). See [search and customer isolation](search-and-tenancy.md) for service boundaries that the prototype still needs.

For a single object, a request passes from the mount or command runner to a reader. The reader asks the domain for the valid byte interval. It shares pending work only inside the same reader. A cache miss calls the injected source, which can return bytes or a typed I/O failure. The application decides how to wake consumers and retain data. The adapter that initiated the read maps the outcome to the kernel or command output.

The [feature plan](../design/features/storage/reads.md) connects the decisions to named tests. The [design notes](design.md) cover tradeoffs and the [state map](state/README.md) shows how concurrent work completes.

## Trace a save

With a [coordinated project](../design/features/storage/coordination.md), the kernel sends a write through the mount and client port. The server resolves the live handle and chooses the append position under one lock. It journals a linked edit before replying. The next read on either mount resolves that same file. A background worker or explicit sync publishes through the workspace. Other sessions can read and stage edits during the upload. Adoption preserves those later edits.

The independent mount keeps the starting file and an immutable draft on each handle. The workspace reads only the pieces needed for a partial edit. The flush queue passes the starting entry and desired bytes of each participating handle to the workspace. The workspace applies ordered edits through the domain and saves the pending tree once through the journal port. Each caller receives its own result. A worker or explicit fsync drives conditional publication through the store port. A peer probes for the next revision and makes the adopted tree available to new opens. The [project plan](../design/features/storage/projects.md) links failure cases to evidence. See the [chunk and journal plan](../design/features/storage/chunks.md) for payload reuse and durable append. The [lazy traversal plan](../design/features/storage/lazy.md) covers root identity, working sets and snapshot cursors. The [page and group commit plan](../design/features/storage/pages.md) covers metadata reuse, failure and acknowledgment ordering.

## Trace a directory listing

A [live mount](../design/features/storage/metadata.md) can receive a warm first page with the open result. A cold open leaves listing work for the first read. The coordinator packs each current page with sizes and executable bits for later lookups. The session registry owns inode bindings. The [client name cache](../crates/project/src/coordinated/cache/browse.rs) can reuse session-backed names under a short directory grant. [Ordering tests](../crates/project/tests/coordinated/browse.rs) check invalidation before mutations and protection after a disconnect.

An open handle pins the workspace view. The mount converts a kernel offset into a cursor over ordered basenames. The application merges local edits with a scan of the pinned index. The S3 adapter locates the requested range, checks its origin and verifies the encoded bytes through the records codec. The [scale workflow](../scripts/project-scale.sh) uses a [batch seeder](../crates/s3/examples/seed_scale.rs) and [filesystem measurements](../scripts/project-scale.py) to check the real kernel path and a fresh remount.
