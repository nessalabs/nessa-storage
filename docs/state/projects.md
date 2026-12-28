---
id: storage-projects
title: Publishing a project
kind: statechart
status: implemented
summary: A coordinator orders live file operations. Independent mounts exchange revisions. Both recover pending changes from private journals.
parent: storage
sourceRevision: "caa4b763fcf506c41d1b953719e4676cef9f1e56"
sources:
  - crates/cli/src/project/link.rs
  - crates/cli/src/project/link/codec.rs
  - crates/cli/src/project/link/codec/tests.rs
  - crates/cli/src/project/link/frame.rs
  - crates/cli/src/project/link/server.rs
  - crates/cli/src/project/link/socket.rs
  - crates/cli/src/project/link/tests.rs
  - crates/core/src/identity.rs
  - crates/core/tests/identity.rs
  - crates/journal/src/coordinator_identity.rs
  - crates/mount/src/fuse/coordinated.rs
  - crates/mount/src/fuse/coordinated/filesystem.rs
  - crates/mount/src/fuse/coordinated/tests.rs
  - crates/project/src/coordinated.rs
  - crates/project/src/coordinated/directory.rs
  - crates/project/src/coordinated/engine.rs
  - crates/project/src/coordinated/files.rs
  - crates/project/src/coordinated/names.rs
  - crates/project/tests/coordinated.rs
  - crates/project/tests/coordinated/directory.rs
  - crates/project/tests/coordinated/durability.rs
  - crates/project/tests/coordinated/fixture.rs
  - crates/project/tests/coordinated/locks.rs
  - crates/project/tests/coordinated/names.rs
  - crates/project/tests/coordinated/writes.rs
  - crates/s3/src/project/claim.rs
  - crates/s3/src/tests/claim.rs
  - scripts/coordinated.py
  - scripts/coordinated.sh
  - design/features/storage/coordination.md
  - crates/cli/src/project.rs
  - crates/cli/src/project/native.rs
  - crates/core/src/project.rs
  - crates/project/src/lib.rs
  - crates/project/src/content.rs
  - crates/project/tests/content.rs
  - crates/project/src/workspace.rs
  - crates/project/src/view.rs
  - crates/project/src/workspace/projection.rs
  - crates/project/src/workspace/pins.rs
  - crates/project/tests/workspace.rs
  - crates/project/tests/sparse.rs
  - crates/journal/src/lib.rs
  - crates/journal/src/log.rs
  - crates/journal/src/tests.rs
  - crates/records/src/lib.rs
  - crates/records/src/delta.rs
  - crates/records/src/pages.rs
  - crates/records/src/pages/splice.rs
  - crates/records/src/pages/tests.rs
  - crates/records/src/tests.rs
  - crates/s3/src/project.rs
  - crates/s3/src/project/index.rs
  - crates/s3/src/tests.rs
  - crates/s3/src/tests/lazy.rs
  - crates/s3/tests/floci.rs
  - crates/mount/src/fuse/project.rs
  - crates/mount/src/fuse/project/filesystem.rs
  - crates/mount/src/fuse/project/handles.rs
  - crates/mount/src/fuse/project/flush.rs
  - crates/mount/src/fuse/project/directory.rs
  - crates/mount/src/fuse/project/tests.rs
  - crates/mount/src/fuse/project/tests/directory.rs
  - scripts/project-smoke.py
diagramLinks: {}
---

# From a local save to a shared revision

Choose the write mode on first use. Both commands recover their workspace before attempting a [permanent claim](../../crates/s3/src/project/claim.rs). A read through history needs no claim. Protect the marker and every revision from replacement or deletion. Stop older writers before using these modes.

## Live projects

One server owns the [journal and private identity](../../crates/journal/src/coordinator_identity.rs). It admits sessions only after the claim matches. Each client mount opens one private connection. The server orders operations from all sessions, including the EOF decision for each append request. A successful linked edit has reached the journal. A later background publication or explicit file sync can cover edits from several clients.

```mermaid card=lifecycle title="Coordinator"
stateDiagram-v2
    [*] --> Starting
    Starting --> Refused: recovery or socket bind fails
    Starting --> Claiming: recovered and socket reserved
    Claiming --> Refused: mismatched or unconfirmed claim
    Claiming --> Serving: admitted
    Serving --> Serving: publish pending changes or retain for retry
    Serving --> Fenced: uncertain journal or competing revision
    Serving --> Closing: shutdown requested
    Closing --> Stopped: clients closed and final publication attempted
    Fenced --> [*]: stop and inspect recovery state
    Stopped --> [*]
    Refused --> [*]
    class Starting start
    class Claiming working
    class Serving working
    class Refused refused
    class Fenced uncertain
    class Stopped ended
```

A failed claim can have reached storage. Keep the original server state and restart with it. A shutdown error can leave edits awaiting publication. Never clone a server identity or start a second writer outside the protocol.

```mermaid card=lifecycle title="Client session"
stateDiagram-v2
    [*] --> Attached: private connection established
    Attached --> Pending: send one request
    Pending --> Attached: checked result or ordinary refusal
    Pending --> Unknown: lost or malformed reply
    Pending --> Unknown: synchronous write staged but publication failed
    Attached --> Disconnected: idle timeout or closed socket
    Unknown --> Disconnected: close without replay
    Disconnected --> [*]: release handles and advisory locks on server teardown
    class Attached waiting
    class Pending working
    class Unknown uncertain
    class Disconnected ended
```

A request already received can finish after a disconnect. Remount and inspect before repeating it. A lock created with exclusive file creation remains until unlinked. A Linux `flock` survives duplicate descriptor closes and ends on unlock, final close or session teardown. An open handle follows a rename. Replacement and unlink detach the previous file while references remain. Detached data lives only in memory.

The [scenarios](../../design/features/storage/coordination.md) cover admission, ordering, identity, locking and failure. The [kernel workflow](../../scripts/coordinated.sh) checks restart while publication is unavailable. See the [two-host measurements and limits](../design.md#measurements-with-two-linux-hosts) for differences from ext4, including POSIX record locks and post-append file positions. This review excludes automatic takeover and native macOS execution.

## Independent mounts

One workspace coordinates a local tree, its last published base and at most one unresolved publication attempt. A handle remembers its starting file. Its immutable read view pins a checked layout. Edits, flush acceptance and changes to stored references invalidate the view for the next read. A read already in progress can finish using its original view. A successful flush stages the edit locally. The mount polls for remote changes and publishes pending saves in the background. An explicit file fsync waits for publication.

```mermaid
stateDiagram-v2
    [*] --> Opening
    Opening --> Checking: load current head
    Checking --> Clean: validated flat index or pinned page root
    Checking --> Refused: invalid or unavailable root
    Opening --> Replay: pending journal
    Replay --> Refused: corrupt record or base check fails
    Replay --> Pending: recovered changes
    Replay --> Reconciling: recovered publication attempt
    Clean --> Clean: refresh open write pins and adopt peer revision
    Clean --> Reserved: open a new regular file
    Reserved --> Pending: flush or capture the new file
    Clean --> Pending: journal local changes or a flush group
    Pending --> Pending: append a delta or replace checkpoint
    Pending --> Publishing: persist candidate before PUT
    Publishing --> Clean: accepted with no further edits
    Publishing --> Pending: accepted with later edits
    Publishing --> Reconciling: occupied revision or lost reply
    Reconciling --> Reconciling: offline or incompatible structure
    Reconciling --> Clean: matching publication and no pending edits
    Reconciling --> Pending: merge and retry remaining changes
```

## Directory pages

The [store](../../crates/s3/src/project/index.rs) validates a flat index or pins a paged root. A lookup searches ordered ranges for each required path. On first use of a historical source the adapter proves the retained descriptors belong to that source. Ranges must match their pinned validators, bounds and digests. A failure on an untouched leaf can surface later, when that range is first needed. [Publication](../../crates/records/src/pages/splice.rs) replaces affected leaves, reuses other descriptors and can relocate old leaves to bound the number of sources. A rejected candidate cannot become a reference source.

```mermaid
stateDiagram-v2
    [*] --> Pinned: open directory
    Pinned --> Reading: request offset
    Reading --> Reading: merge next window with local entries
    Reading --> Pinned: deliver names and save cursor
    Reading --> Pinned: error leaves prior cursor intact
    Pinned --> Reading: replay earlier offset on same view
    Pinned --> Pinned: another handle changes the workspace
    Pinned --> [*]: release directory
```

The [directory handle](../../crates/mount/src/fuse/project/directory.rs) keeps a window of up to 256 children. Rewinding beyond it can require scanning earlier windows again. A newly opened stream sees the current view. The [cursor tests](../../crates/mount/src/fuse/project/tests/directory.rs) cover partial replies, errors, changes and rewinds. The [lazy traversal plan](../../design/features/storage/lazy.md) links the checks for lookup, publication and recovery.

## Overlapping flushes on independent mounts

```mermaid
stateDiagram-v2
    [*] --> Queued
    Queued --> Checking: leader selects waiting requests
    Checking --> Rejected: stale handle or invalid edit
    Checking --> Done: no pending work for this handle
    Checking --> Saving: stage accepted drafts in order
    Saving --> Accepted: journal sync succeeds
    Saving --> Failed: journal reports an error
    Accepted --> Done: return local flush success
    Accepted --> Publishing: file fsync requested
    Publishing --> Done: publication covers the edit
    Publishing --> Failed: sync fails
```

The [flush queue](../../crates/mount/src/fuse/project/flush.rs) releases its lock before the journal operation. The mount holds the participating drafts until it knows the outcome. New arrivals wait for a later group. Repeated requests for the same inode and handle share the staging result. A failed save leaves the draft unaccepted. A refused edit keeps its own error even if a different edit fails during the shared save. The [page and group plan](../../design/features/storage/pages.md) links these decisions to the required scenarios.

## Local journal

On a paged base, the checkpoint identifies the original revision and root fingerprint. It contains original and desired entries for touched paths and required ancestors, plus any outstanding publication attempt. Reopening requires access to the original revision. Flat and sparse records have distinct representations. Changing representation requires checkpoint replacement.

An initial save installs a checkpoint by atomic replacement. Each append links to the previous frame and records the changed entries, parts and new bytes. A successful file sync on the journal makes the append durable. A checkpoint also requires a directory sync. Acknowledging the remote revision can clear the journal only when there is no newer work.

```mermaid
stateDiagram-v2
    [*] --> Opening
    Opening --> Empty: no pending record
    Opening --> Ready: valid records and verified base when sparse
    Opening --> Refused: corrupt frame or wrong project or unavailable base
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

In independent mode the workspace can retain older spans when a later draft has changed other chunks. A conflict still preserves two complete files. The [chunk scenarios](../../design/features/storage/chunks.md) cover delayed publication, interrupted appends and compaction. An unflushed handle can lose its draft on process failure.

## What survives a failure on independent mounts

| Event | Outcome | Evidence |
| --- | --- | --- |
| A peer publishes while a writer holds the original file | A new open sees the peer's bytes. The older writer's divergent save gets a conflict file. | [Stale handle and truncation](../../crates/mount/src/fuse/project/tests.rs), PROJECT-005 |
| Two writers choose one number | One conditional PUT succeeds. The other writer merges its edits onto the winning tree. Four consecutive collisions with pending edits return a retryable error. | [Contention scenarios](../../crates/project/tests/workspace.rs), [Floci](../../crates/s3/tests/floci.rs) |
| A successful PUT loses its reply | Check the complete intended revision, including the paged root fingerprint, before retrying. Retain newer local edits even when the head has advanced. | PROJECT-003 lost-reply and overlapping-save |
| Storage is unavailable after a successful local flush | Preserve pending data. The sparse journal can reopen once its base is available. A different project identity is refused. | [Restart and wrong-project](../../crates/journal/src/tests.rs), PROJECT-006 |
| The journal changes on disk but its final directory sync fails | Reject further changes through the open journal. Reopen to inspect the surviving record. | [Uncertain save and clear](../../crates/journal/src/tests.rs) |
| An acknowledged group precedes a torn append | Replay the complete group and trim only the incomplete tail. Reject a corrupt complete frame. | [Recovery scenarios](../../crates/journal/src/tests.rs), GROUP-003 |
| Another request arrives while a save is in progress | Complete it only after its own group has reached the required durability boundary. | [Overlapping saves](../../crates/mount/src/fuse/project/tests.rs), GROUP-002 |
| A source revision changes during a page fetch | Refuse the read before admitting the affected page. | [Range and origin tests](../../crates/s3/src/tests.rs), PAGE-003 |
| A peer revision arrives while a writable file is open | Refresh the verified metadata for the open path and its parents before adoption. On failure keep the prior state and any outstanding attempt. | [Pin refresh tests](../../crates/project/tests/sparse.rs) |
| The sparse base fingerprint or original entries disagree | Refuse recovery and retain the journal. | [Wrong base and lost replies](../../crates/project/tests/sparse.rs), LAZY-004 |
| The mount cannot attach | Do not start publishing recovered edits. Once attached, stop the worker on exit and try to flush remaining work. | [Failed setup](../../crates/mount/src/fuse/project/tests.rs) |
| Parent removed before a single-file flush | Preserve the edit at the root if a conflict name and capacity are available. General structural conflicts can block a batch. | [Parent removal and restart](../../crates/project/tests/workspace.rs) |

The [project plan](../../design/features/storage/projects.md) defines the required scenarios. The [two-mount test](../../scripts/project-smoke.py) checks both views through real filesystem calls. The [design notes](../design.md#shared-workspaces) describe the boundaries of recovery, rename semantics and timing measurements.
