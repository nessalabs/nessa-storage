---
id: storage-projects
title: Publishing a project
kind: statechart
status: implemented
summary: The workspace journals local saves and publishes immutable revisions to a shared prefix.
parent: storage
sourceRevision: "917985fad38cb67dc4283ea8bef05abacd0a0748"
sources:
  - crates/cli/src/project.rs
  - crates/cli/src/project/native.rs
  - crates/core/src/project.rs
  - crates/project/src/lib.rs
  - crates/project/src/content.rs
  - crates/project/tests/content.rs
  - crates/project/src/workspace.rs
  - crates/project/tests/workspace.rs
  - crates/journal/src/lib.rs
  - crates/journal/src/log.rs
  - crates/journal/src/tests.rs
  - crates/records/src/lib.rs
  - crates/records/src/delta.rs
  - crates/records/src/tests.rs
  - crates/s3/src/project.rs
  - crates/s3/src/tests.rs
  - crates/s3/tests/floci.rs
  - crates/mount/src/fuse/project.rs
  - crates/mount/src/fuse/project/filesystem.rs
  - crates/mount/src/fuse/project/handles.rs
  - crates/mount/src/fuse/project/tests.rs
  - scripts/project-smoke.py
diagramLinks: {}
---

# From a local save to a shared revision

One workspace coordinates a local tree, its last published base and at most one unresolved publication attempt. A handle remembers its starting file. Its immutable read view pins a checked layout. Edits, flush acceptance and changes to stored references invalidate the view for the next read. A read already in progress can finish using its original view. A successful flush stages the edit locally. The mount polls for remote changes and publishes pending saves in the background. An explicit file fsync waits for publication.

```mermaid
stateDiagram-v2
    [*] --> Opening
    Opening --> Clean: load current head
    Opening --> Pending: recover local edits
    Opening --> Reconciling: recover an attempted revision
    Clean --> Clean: adopt a peer revision
    Clean --> Reserved: open a new regular file
    Reserved --> Pending: flush or capture the new file
    Clean --> Pending: journal local changes
    Pending --> Pending: append a delta or replace checkpoint
    Pending --> Publishing: persist candidate before PUT
    Publishing --> Clean: accepted with no further edits
    Publishing --> Pending: accepted with later edits
    Publishing --> Reconciling: occupied revision or lost reply
    Reconciling --> Reconciling: offline or incompatible structure
    Reconciling --> Clean: matching publication and no pending edits
    Reconciling --> Pending: merge and retry remaining changes
```

## Local journal

An initial save installs a checkpoint by atomic replacement. Each append links to the previous frame and records the changed entries, parts and new bytes. A successful file sync on the journal makes the append durable. A checkpoint also requires a directory sync. Acknowledging the remote revision can clear the journal only when there is no newer work.

```mermaid
stateDiagram-v2
    [*] --> Opening
    Opening --> Empty: no pending record
    Opening --> Ready: replay complete records and trim incomplete tail
    Opening --> Refused: corrupt frame or wrong project
    Empty --> Replacing: first save
    Ready --> Replacing: compact or migrate
    Ready --> Appending: delta within limits
    Appending --> Ready: data synced
    Replacing --> Ready: file and parent synced
    Appending --> Reopen: write or sync uncertain
    Replacing --> Reopen: replacement uncertain
    Ready --> Empty: published and cleared
    Ready --> Reopen: removal uncertain
    Reopen --> Opening: restart under exclusive lock
```

The workspace can retain older spans when a later draft has changed other chunks. A conflict still preserves two complete files. The [chunk scenarios](../../design/features/storage/chunks.md) cover delayed publication, interrupted appends and compaction. An unflushed handle can lose its draft on process failure.

## What survives a failure

| Event | Outcome | Evidence |
| --- | --- | --- |
| A peer publishes while a writer holds the original file | A new open sees the peer's bytes. The older writer's divergent save gets a conflict file. | [Stale handle and truncation](../../crates/mount/src/fuse/project/tests.rs), PROJECT-005 |
| Two writers choose one number | One conditional PUT succeeds. The other writer merges its edits onto the winning tree. Four consecutive collisions with pending edits return a retryable error. | [Contention scenarios](../../crates/project/tests/workspace.rs), [Floci](../../crates/s3/tests/floci.rs) |
| A successful PUT loses its reply | Read the attempted revision before retrying. Retain newer local edits even when the head has advanced. | PROJECT-003 lost-reply and overlapping-save |
| Storage is unavailable after a successful local flush | Preserve pending data. The same journal can reopen after restart. A different project identity is refused. | [Restart and wrong-project](../../crates/journal/src/tests.rs), PROJECT-006 |
| The journal changes on disk but its final directory sync fails | Reject further changes through the open journal. Reopen to inspect the surviving record. | [Uncertain save and clear](../../crates/journal/src/tests.rs) |
| The mount cannot attach | Do not start publishing recovered edits. Once attached, stop the worker on exit and try to flush remaining work. | [Failed setup](../../crates/mount/src/fuse/project/tests.rs) |
| Parent removed before a single-file flush | Preserve the edit at the root if a conflict name and capacity are available. General structural conflicts can block a batch. | [Parent removal and restart](../../crates/project/tests/workspace.rs) |

The [project plan](../../design/features/storage/projects.md) defines the required scenarios. The [two-mount test](../../scripts/project-smoke.py) checks both views through real filesystem calls. The [design notes](../design.md#shared-workspaces) describe the boundaries of recovery, rename semantics and timing measurements.
