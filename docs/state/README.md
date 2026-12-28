---
id: storage
title: Nessa Storage
kind: system
status: implemented
summary: The CLI streams single objects and synchronizes versioned project directories with chunked files.
parent: null
sourceRevision: "917985fad38cb67dc4283ea8bef05abacd0a0748"
sources:
  - crates/cli/src/main.rs
  - crates/cli/src/commands.rs
  - crates/cli/src/project.rs
  - crates/project/src/workspace.rs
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

The command runner handles a single operation. The macOS launcher starts a mount command and observes it. Other applications use normal file operations.

```mermaid
flowchart LR
    Launcher[macOS launcher] --> CLI[Command runner]
    CLI --> Mount[Read-only mount]
    CLI --> Reader[Block reader]
    Mount --> Reader
    Reader --> S3[S3 range source]
    CLI --> Projects[Project workspace]
    Projects --> Journal[Private recovery journal]
    Projects --> Revisions[Immutable S3 revisions]
```

## Mount a project

The [project workspace](projects.md) journals local changes, publishes batches of changed chunks and adopts peer revisions. The CLI can also list history and read a specific version without a mount. The macOS launcher runs the single-object command.

## Mount one source

The command runner first validates the object location and display filename. The S3 adapter obtains length and a strong validator. The mount host rejects an invalid directory before starting a kernel session. This ordering means a bad directory can still incur a metadata request.

Once mounted, listing and attributes are answered locally. The mount exposes a single non-executable file. Reading it delegates to the [block reader](block.md). The mount turns source failures into filesystem errors. Exit the foreground command with Ctrl+C after closing the file. The [macOS launcher](launcher.md) can request unmount and handle a busy drive.

The [mount tests](../../crates/mount/src/fuse/tests.rs) exercise rejection, sparse reads, read-only configuration and failure mapping with substitutes. The Linux kernel test and FFmpeg smoke test check real reads. Native macOS mounting requires a machine with macFUSE approval.
