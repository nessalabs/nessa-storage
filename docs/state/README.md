---
id: storage
title: Nessa Storage
kind: system
status: implemented
summary: Clients use direct commands or filesystem mounts to access live projects, isolated forks, published snapshots and individual objects.
parent: null
sourceRevision: "dab3d9fc576f3bbe8260d63051231939b5af300e"
sources:
  - design/features/storage/launcher.md
  - design/features/storage/budget.md
  - design/features/storage/reconnect.md
  - apps/macos/Sources/NessaStorageApplication/MountController.swift
  - crates/mount/src/fuse/project/sync.rs
  - design/features/storage/addressing.md
  - crates/s3/src/tests/addressing.rs
  - crates/s3/src/aws.rs
  - crates/s3/tests/providers/destination.rs
  - design/features/storage/ranges.md
  - design/features/storage/persistence.md
  - design/features/storage/admission.md
  - crates/cli/src/project/link/pages/linux/extents.rs
  - crates/cli/src/project/link/pages/linux/tests/admission.rs
  - crates/project/src/coordinated/direct/scan/cache/exact.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence/tests/exact.rs
  - crates/s3/src/project/fetch/ranges.rs
  - crates/mount/src/fuse/coordinated/queue.rs
  - crates/project/src/coordinated/direct/scan/cache/ingestion.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence/tests/ingestion.rs
  - crates/project/src/coordinated/direct/scan/groups.rs
  - design/features/storage/groups.md
  - design/features/storage/ingestion.md
  - design/features/storage/reopen.md
  - design/features/storage/resident.md
  - design/features/storage/latency.md
  - design/features/storage/density.md
  - crates/project/src/coordinated/direct/scan.rs
  - crates/cli/src/project/link/audit.rs
  - crates/cli/src/project/scope.rs
  - crates/cli/src/project/tests/scope.rs
  - crates/project/src/coordinated/direct/scan/leaves.rs
  - crates/project/src/coordinated/direct/scan/slices.rs
  - design/features/storage/scope.md
  - crates/journal/src/search_index.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence.rs
  - crates/project/src/coordinated/direct/scan/parallel.rs
  - design/features/storage/sweep.md
  - crates/cli/src/direct/session.rs
  - crates/project/src/coordinated/cache/admission.rs
  - crates/project/src/coordinated/direct/scan/summary.rs
  - design/features/storage/indexed.md
  - crates/cli/src/direct.rs
  - crates/cli/src/project/link/direct.rs
  - crates/cli/src/project/link/pages/linux.rs
  - crates/project/src/coordinated/direct.rs
  - crates/s3/src/project/fork.rs
  - design/features/storage/direct.md
  - crates/mount/src/fuse/project/snapshot.rs
  - crates/project/src/workspace/exclusive.rs
  - design/features/storage/parallel.md
  - crates/cli/src/project/clock.rs
  - crates/cli/src/project/link.rs
  - crates/cli/src/project/link/server.rs
  - crates/project/src/coordinated/cache.rs
  - crates/project/src/coordinated/cache/browse.rs
  - crates/project/src/coordinated/cache/listing.rs
  - crates/project/src/coordinated/cache/stream.rs
  - crates/project/src/coordinated/metadata.rs
  - crates/cli/src/project/link/recall.rs
  - crates/project/src/coordinated/engine.rs
  - crates/mount/src/fuse/coordinated.rs
  - crates/s3/src/project/claim.rs
  - crates/cli/src/main.rs
  - crates/cli/src/commands.rs
  - crates/cli/src/project.rs
  - crates/project/src/workspace.rs
  - crates/project/src/view.rs
  - crates/s3/src/project/index.rs
  - crates/mount/src/fuse/project/directory.rs
  - crates/mount/src/fuse/project/flush.rs
  - crates/records/src/pages.rs
  - crates/s3/src/project.rs
  - crates/s3/src/project/fetch.rs
  - crates/mount/src/fuse/project.rs
  - crates/core/src/lib.rs
  - crates/mount/src/fuse.rs
  - crates/mount/src/fuse/native.rs
  - crates/mount/src/fuse/tests.rs
  - crates/s3/src/lib.rs
diagramLinks:
  Launcher: storage-launcher
  Reader: storage-block
  Projects: storage-projects
---

# Nessa Storage

The [S3 endpoint](../../README.md#choose-an-object-store) selects the backing store at startup. Single objects, projects and forks share the same addressing and signing rules. Changing the endpoint leaves existing data in its original store.

The command runner can handle a single operation or a sequence in an agent session. The [macOS launcher](launcher.md) observes one video or independent project mount at a time. Other applications use normal file operations.

```mermaid card=map
flowchart LR
    Launcher[macOS launcher] -->|Launch and observe| CLI[Command runner]
    Launcher -->|Optional saved project| Keychain[Mac Keychain]
    CLI --> Mount[Read-only mount]
    CLI --> Reader[Block reader]
    Mount --> Reader
    Reader --> S3[S3 range source]
    CLI -->|Independent mount| Projects[Project workspace]
    CLI -->|Snapshot| Fixed[Read-only revision]
    CLI -->|Search, list, read or put| Direct[One command or sequential session]
    Direct --> Owner
    Owner -->|Check current content| Filters[Verified summaries and decisions]
    Owner -->|Use verified write bytes| Filters
    Filters -->|Exclude complete windows| Groups[View bound groups]
    Filters -->|Narrow candidate reads| Select[Trigrams and chunk summaries]
    Select -->|Estimate costs and verify spans| Fetch[Bounded search reads]
    Filters -->|Pack or replay summaries, signatures and decisions| IndexFile[Private disposable index]
    CLI -->|Attach| Client[Live mount]
    Client -->|Same open handle| Range[Read cache]
    Client -->|Linux, optional| Pages[Anonymous pages with bounded reuse protection]
    Pages -->|Validate generation on reopen| Owner
    Range -->|Validate or request permission| Owner[Coordinator]
    Client -->|Read a pinned listing| Page[Directory window]
    Page -->|Missing rows| Owner
    Client -->|Names, attributes and validated read-only opens| Names[Directory permission]
    Names -->|Check identity and request a timed grant| Owner
    Client -->|Batch pending opens and releases| Owner
    Client -->|Edits| Owner
    Owner -->|Request early return| Client
    CLI -->|Serve| Owner
    CLI -->|Serve one tenant project| Scope[Validate scope and state]
    Scope --> Owner
    Owner -->|Redacted events on scoped servers| Trace[Operator diagnostics]
    Owner -->|Ordered calls| Projects
    Projects -->|Durable edits| Journal[Private recovery journal]
    Revisions[Immutable S3 revisions] -->|Pinned ranges| Batches[Batch and verify]
    Batches --> Fixed
    Batches --> Projects
    Projects -->|Changed bytes and index| Revisions
    Projects -->|Optional fork| Branch[Separate revisions above a pinned base]
    Branch --> Revisions
```

## Access a project

A trusted operator can [bind a project to a private coordinator](projects.md#scoped-coordinator) with its own object prefix, journal, caches and socket. Clients use the same filesystem and direct commands. All admitted clients share project access. A separate user policy service is still needed for remote sharing.

[Direct commands](projects.md#direct-commands) and live mounts share the same coordinator. An agent can inspect a directory, stream bytes, find literal matches or replace a small file without starting FUSE. Each command selects the current view. After restart the coordinator can reuse verified summaries and literal decisions against the current content. It still resolves visible paths and verifies pending local data. The optional index never determines which edits survive. A [writable fork](projects.md#writable-forks) uses its own history above an immutable base. Choose its write mode independently.

## Mount a project

A [snapshot](projects.md#read-only-snapshots) selects one published revision. It can share cached pages between opens and remember confirmed Linux misses because the root never advances. It omits live and unpublished edits. The writable modes below have different visibility guarantees.

The [project workspace](projects.md) opens a paged revision from its root and verifies leaves as requested. An open directory retains its snapshot. For independent mounts the workspace journals changes with their base identity, shares a journal sync across overlapping flushes, publishes changed chunks and index pages, and adopts peer revisions. The CLI can also list history and read a specific version without a mount. A writable Mac project keeps recovery state in Application Support. The [read budget](../../design/features/storage/budget.md) controls how much verified data the adapter retains between requests.

Live mounts share a [coordinator](projects.md#live-projects). The server owns the recovery state, orders changes before other mounts observe them and publishes revisions. The server binds each new name. Linux mounts use one FUSE worker by default and can select two or four. Each handle gets its own response even when the client combines several pending operations. A Linux client can reuse a [directory permission](projects.md#directory-permission) for repeated lookups, including a confirmed absence while its parent remains valid. The client retains a page of the directory it opened and can read ahead within a file chunk. The attached client can assemble a candidate range from up to four resident pieces and validates the result on each read. Linux clients can opt into [short read permissions](projects.md#read-permission). Writers can request early return of conflicting permissions. A disconnected client must remount. The [Linux workflow](../../scripts/coordinated.sh) checks two mounts, claim refusal and recovery.

## Mount one source

The command runner first validates the object location and display filename. The S3 adapter obtains length and a strong validator. The mount host rejects an invalid directory before starting a kernel session. This ordering means a bad directory can still incur a metadata request.

Once mounted, listing and attributes are answered locally. The mount exposes a single non-executable file. Reading it delegates to the [block reader](block.md). The mount turns source failures into filesystem errors. Exit the foreground command with Ctrl+C after closing the file. The [macOS launcher](launcher.md) can request unmount and handle a busy drive.

The [mount tests](../../crates/mount/src/fuse/tests.rs) exercise rejection, sparse reads, read-only configuration and failure mapping with substitutes. The Linux kernel test and FFmpeg smoke test check real reads. Native macOS mounting requires a machine with macFUSE approval.
