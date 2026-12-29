---
id: storage-projects
title: Publishing a project
kind: statechart
status: implemented
summary: Direct clients and mounts share a coordinator. Independent mounts exchange revisions. A writable fork starts at an immutable parent revision.
parent: storage
sourceRevision: "dab3d9fc576f3bbe8260d63051231939b5af300e"
sources:
  - design/features/storage/budget.md
  - design/features/storage/reconnect.md
  - crates/mount/src/fuse/project/sync.rs
  - crates/mount/src/fuse/native/fskit.rs
  - crates/mount/src/fuse/native/fskit/channel.rs
  - crates/mount/src/fuse/native/fskit/tests.rs
  - crates/cli/src/project/sync_events.rs
  - scripts/project-outage.py
  - design/features/storage/addressing.md
  - crates/s3/src/tests/addressing.rs
  - crates/s3/src/aws.rs
  - design/features/storage/ranges.md
  - design/features/storage/persistence.md
  - design/features/storage/admission.md
  - crates/cli/src/project/link/pages/linux/extents.rs
  - crates/cli/src/project/link/pages/linux/tests/admission.rs
  - crates/project/src/coordinated/direct/scan/cache/exact.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence/tests/exact.rs
  - crates/s3/src/project/fetch/ranges.rs
  - crates/cli/src/project/link/tests/handles.rs
  - crates/mount/src/fuse/coordinated/queue.rs
  - crates/mount/src/fuse/coordinated/queue/tests.rs
  - crates/project/src/coordinated/cache/tests/reopen.rs
  - crates/project/src/coordinated/direct/scan/cache/ingestion.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence/tests/ingestion.rs
  - crates/project/src/coordinated/direct/scan/groups.rs
  - crates/project/src/coordinated/direct/scan/groups/scenarios.rs
  - crates/project/src/coordinated/direct/scan/groups/tests.rs
  - crates/project/tests/coordinated/reopen.rs
  - design/features/storage/groups.md
  - design/features/storage/ingestion.md
  - design/features/storage/reopen.md
  - design/features/storage/resident.md
  - design/features/storage/latency.md
  - crates/project/src/coordinated/direct/scan/tests/cost.rs
  - design/features/storage/density.md
  - crates/cli/src/project/link/audit.rs
  - crates/cli/src/project/link/audit/tests.rs
  - crates/cli/src/project/link/server/tests.rs
  - crates/cli/src/project/scope.rs
  - crates/cli/src/project/tests/scope.rs
  - crates/project/src/coordinated/direct/scan/leaves.rs
  - crates/project/src/coordinated/direct/scan/leaves/tests.rs
  - crates/project/src/coordinated/direct/scan/slices.rs
  - crates/project/src/coordinated/direct/scan/slices/tests.rs
  - crates/project/src/coordinated/direct/scan/tests/selective.rs
  - design/features/storage/scope.md
  - scripts/coordinated-scope.py
  - crates/cli/src/project/link/frame/tests.rs
  - crates/journal/src/search_index.rs
  - crates/journal/src/search_index/format.rs
  - crates/journal/src/search_index/tests.rs
  - crates/project/src/coordinated/cache/tests/pages/sweep.rs
  - crates/project/src/coordinated/direct/scan/cache/hot.rs
  - crates/project/src/coordinated/direct/scan/cache/hot/tests.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence.rs
  - crates/project/src/coordinated/direct/scan/cache/persistence/tests.rs
  - crates/project/src/coordinated/direct/scan/parallel.rs
  - crates/project/src/coordinated/direct/scan/parallel/tests.rs
  - design/features/storage/sweep.md
  - crates/cli/src/direct/session.rs
  - crates/project/src/coordinated/cache/admission.rs
  - crates/project/src/coordinated/direct/scan/summary.rs
  - design/features/storage/indexed.md
  - crates/cli/src/direct/session/tests.rs
  - crates/project/src/coordinated/direct/scan/tests/index.rs
  - crates/project/src/coordinated/direct/scan/cache/tests.rs
  - crates/cli/src/direct.rs
  - crates/cli/src/direct/tests.rs
  - crates/cli/src/main.rs
  - crates/cli/src/project/link/direct.rs
  - crates/cli/src/project/link/direct/protocol.rs
  - crates/cli/src/project/link/direct/tests.rs
  - crates/cli/src/project/link/pages.rs
  - crates/cli/src/project/link/pages/linux.rs
  - crates/cli/src/project/link/pages/linux/tests.rs
  - crates/cli/src/project/tests/forks.rs
  - crates/project/src/coordinated/cache/tests/pages.rs
  - crates/project/src/coordinated/direct.rs
  - crates/project/src/coordinated/direct/scan.rs
  - crates/project/src/coordinated/direct/scan/cache.rs
  - crates/project/src/coordinated/direct/scan/matcher.rs
  - crates/project/src/coordinated/direct/scan/tests.rs
  - crates/project/tests/coordinated/direct/put_tests.rs
  - crates/s3/src/lib.rs
  - crates/s3/src/project/fork.rs
  - crates/s3/src/tests/lazy/fork.rs
  - design/features/storage/direct.md
  - crates/cli/src/project/tests.rs
  - crates/mount/src/fuse.rs
  - crates/mount/src/fuse/project/snapshot.rs
  - crates/mount/src/fuse/project/snapshot/tests.rs
  - crates/mount/src/lib.rs
  - crates/project/src/workspace/exclusive.rs
  - crates/project/tests/coordinated/parallel.rs
  - crates/project/tests/sparse/coordinated.rs
  - crates/records/src/pages/tests/locality.rs
  - design/features/storage/parallel.md
  - scripts/project-smoke.sh
  - crates/cli/src/project/clock.rs
  - crates/cli/src/project/link.rs
  - crates/cli/src/project/link/codec.rs
  - crates/cli/src/project/link/codec/tests.rs
  - crates/cli/src/project/link/frame.rs
  - crates/cli/src/project/link/server.rs
  - crates/cli/src/project/link/socket.rs
  - crates/cli/src/project/link/tests.rs
  - crates/cli/src/project/link/tests/recall.rs
  - crates/project/src/coordinated/cache/tests.rs
  - design/features/storage/metadata.md
  - design/features/storage/browse.md
  - crates/project/src/coordinated/cache/browse/tests.rs
  - crates/project/tests/coordinated/browse.rs
  - crates/s3/src/project/tests.rs
  - crates/s3/src/tests/windows.rs
  - crates/s3/src/tests/fetch.rs
  - crates/core/src/identity.rs
  - crates/core/tests/identity.rs
  - crates/journal/src/coordinator_identity.rs
  - crates/mount/src/fuse/coordinated.rs
  - crates/mount/src/fuse/coordinated/filesystem.rs
  - crates/mount/src/fuse/coordinated/tests.rs
  - crates/project/src/coordinated.rs
  - crates/project/src/coordinated/directory.rs
  - crates/project/src/coordinated/cache.rs
  - crates/project/src/coordinated/cache/browse.rs
  - crates/project/src/coordinated/cache/listing.rs
  - crates/project/src/coordinated/cache/stream.rs
  - crates/project/src/coordinated/metadata.rs
  - crates/cli/src/project/link/recall.rs
  - crates/project/src/coordinated/engine.rs
  - crates/project/src/coordinated/files.rs
  - crates/project/src/coordinated/names.rs
  - crates/project/tests/coordinated.rs
  - crates/project/tests/coordinated/directory.rs
  - crates/project/tests/coordinated/durability.rs
  - crates/project/tests/coordinated/fixture.rs
  - crates/project/tests/coordinated/leases.rs
  - crates/project/tests/coordinated/locks.rs
  - crates/project/tests/coordinated/names.rs
  - crates/project/tests/coordinated/writes.rs
  - crates/s3/src/project/claim.rs
  - crates/s3/src/tests/claim.rs
  - scripts/coordinated.py
  - scripts/coordinated.sh
  - design/features/storage/coordination.md
  - design/features/storage/delegation.md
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
  - crates/s3/src/project/fetch.rs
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

Before any claim or revision request the [S3 client](../../crates/s3/src/aws.rs) selects the signing region and bucket address. The [signed request tests](../../crates/s3/src/tests/addressing.rs) check the destination and create-only header. Refused bucket names fail before a request. A fork uses its parent’s bucket.

Choose the write mode on first use. Both commands recover their workspace before attempting a [permanent claim](../../crates/s3/src/project/claim.rs). A read through history needs no claim. Protect the marker and every revision from replacement or deletion. Stop older writers before using these modes.

## Writable forks

The [project selector](../../crates/cli/src/project.rs) treats the parent, base revision and name as one fork identity. A different base with the same name selects a separate fork. The [S3 adapter](../../crates/s3/src/project/fork.rs) checks the base even when reopening a journal. It selects the parent namespace for revisions through the base and the fork namespace above it. The fork has its own write claim and journal identity. A missing fork revision cannot fall through to a newer parent revision.

```mermaid card=lifecycle title="Fork history"
stateDiagram-v2
    [*] --> Opening: select name and base
    Opening --> Refused: invalid key, unavailable base or wrong journal
    Opening --> Inherited: verified base and no fork revisions
    Opening --> Advanced: existing fork head above the base
    Inherited --> Advanced: publish the first fork revision
    Inherited --> Inherited: parent advances
    Advanced --> Advanced: parent advances or fork publishes again
    Inherited --> [*]: close
    Advanced --> [*]: close
    Refused --> [*]
    class Opening start
    class Inherited,Advanced working
    class Refused refused
```

An inherited tree needs no eager copy. New revisions can point to immutable parent pages and chunks. Keep the parent objects available for the life of the fork. An independent mount still exchanges changes with other independent writers on that fork. To coordinate concurrent edits, serve the fork once and attach both clients. See [routing failures](../../crates/s3/src/tests/lazy/fork.rs) and [remount checks](../../scripts/project-smoke.sh).

## Read-only snapshots

`project snapshot` opens exactly one published revision through the [project layer](../../crates/project/src/workspace.rs). It needs no journal, write claim or background polling. The [mount](../../crates/mount/src/fuse/project/snapshot.rs) enforces read-only access. Cached pages, positive lookups, confirmed Linux misses and directory results refer to that same root. Another writer can publish without changing what this mount sees.

```mermaid card=lifecycle title="Published snapshot"
stateDiagram-v2
    [*] --> Selecting: request a positive revision
    Selecting --> Refused: missing or mismatched root or mount failure
    Selecting --> Mounted: root verified and mount ready
    Mounted --> Mounted: serve pinned data or reject a write
    Mounted --> Mounted: cache confirmed Linux miss for this revision
    Mounted --> Mounted: return an error on failed verification
    Mounted --> [*]: unmount
    Refused --> [*]
    class Selecting start
    class Mounted working
    class Refused refused
```

A different revision needs a separate mount. Build outputs need a writable location. The [kernel exercise](../../scripts/project-smoke.py) checks pinned content, a missing name created in the next revision and denied writes. See [concurrent reads and snapshots](../../design/features/storage/parallel.md) for the permission and failure scenarios.

## Live projects

One server owns the [journal and private identity](../../crates/journal/src/coordinator_identity.rs). It admits sessions only after the claim matches. Each client mount opens one private connection. The server orders operations from all sessions, including the EOF decision for each append request. A successful linked edit has reached the journal. A later background publication or explicit file sync can cover edits from several clients.

```mermaid card=lifecycle title="Coordinator"
stateDiagram-v2
    [*] --> Starting
    Starting --> Refused: recovery fails
    Starting --> Grace: recovered under journal lock
    Grace --> Refused: clock or wait fails
    Grace --> Checking: longest grant protection elapsed under lock
    Checking --> Refused: conflicting head, failed verification or socket bind failure
    Checking --> Claiming: recovery checked and socket reserved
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
    class Grace waiting
    class Checking working
    class Claiming working
    class Serving working
    class Refused refused
    class Fenced uncertain
    class Stopped ended
```

A failed claim can have reached storage. Keep the original server state and restart with it. A shutdown error can leave edits awaiting publication. Never clone a server identity or start a second writer outside the protocol.

```mermaid card=lifecycle title="Client session"
stateDiagram-v2
    [*] --> Greeting: private connection established
    Greeting --> Disconnected: incompatible protocol or connection failure
    Greeting --> Attached: both peers confirm protocol
    Attached --> Pending: send one request or ordered batch
    Pending --> Attached: all results checked or ordinary refusal
    Pending --> Unknown: lost or malformed reply
    Pending --> Unknown: synchronous write staged but publication failed
    Attached --> Disconnected: idle timeout or closed socket
    Unknown --> Disconnected: close without replay
    Disconnected --> [*]: release handles and advisory locks on server teardown
    class Greeting start
    class Attached waiting
    class Pending working
    class Unknown uncertain
    class Disconnected ended
```

A [Linux coordinated attach](../../design/features/storage/parallel.md) uses one FUSE worker by default. With multiple workers the [mount queue](../../crates/mount/src/fuse/coordinated/queue.rs) still dispatches idle calls immediately. With four workers, concurrent eligible read-only opens and file releases can share a [batch](../../design/features/storage/reopen.md) of at most four operations. The coordinator checks the active session and executes them in order. A bad slot, contradictory handle or lost reply fences the mount before dispatching more work. A request already received can finish after a disconnect. Remount and inspect before repeating it. A lock created with exclusive file creation remains until unlinked. A Linux `flock` survives duplicate descriptor closes and ends on unlock, final close or session teardown. An open handle follows a rename. Replacement and unlink detach the previous file while references remain. Detached data lives only in memory.

The [scenarios](../../design/features/storage/coordination.md) cover admission, ordering, identity, locking and failure. The [kernel workflow](../../scripts/coordinated.sh) checks one and four workers and restart while publication is unavailable. See the [two-host measurements and limits](../design.md#measurements-with-two-linux-hosts) for differences from ext4, including POSIX record locks and post-append file positions. This review excludes automatic takeover and native macOS execution.

## Scoped coordinator

The [operator command](../../crates/cli/src/project/scope.rs) selects the project and optional fork. It requires a private directory owned by the worker. Use a dedicated OS account and credentials limited to the resolved prefix. All clients admitted to the socket share that scope. The operator must isolate workers. This command does not authenticate remote users.

```mermaid card=lifecycle title="Serving a provisioned project"
stateDiagram-v2
    [*] --> Resolving
    Resolving --> Refused: invalid scope or unsafe state directory
    Resolving --> Opening: derive location and private paths
    Opening --> Refused: incompatible journal or failed recovery
    Opening --> Binding: workspace ready
    Binding --> Refused: socket or project claim unavailable
    Binding --> Serving: claim accepted
    Serving --> Serving: handle request in this project
    Serving --> Stopping: stop signal or service failure
    Stopping --> Failed: worker or final publication failed
    Stopping --> Closed: publication complete
    Refused --> [*]
    Failed --> [*]
    Closed --> [*]
    class Resolving start
    class Opening,Binding,Serving,Stopping working
    class Refused,Failed refused
    class Closed done
```

The [server](../../crates/cli/src/project/link/server.rs) assigns a scoped session to each admitted connection. [Request records](../../crates/cli/src/project/link/audit.rs) distinguish execution from reply delivery. Only decoded commands receive IDs. Routine successful mount reads normally skip logging. Failed reads can have a finish record alone. Queue overflow, sink failure or abrupt shutdown can lose records. A publication error at shutdown still fails the command. The [two-project check](../../scripts/coordinated-scope.py) exercises independent results, restart, redaction and refusal of a foreign state directory.

## Direct commands

A [direct client](../../crates/cli/src/direct.rs) opens a private socket for one command or a [sequence of JSON Lines requests](../../crates/cli/src/direct/session.rs). The [server](../../crates/cli/src/project/link/direct.rs) checks the peer, request type, paths and limits. A listing, search or read selects one immutable view of the coordinator's working state. An edit made during that call becomes visible to a subsequent command. Search checks current paths on every invocation. An exact answer requires matching content and query bytes. The [byte set](../../crates/project/src/coordinated/direct/scan/summary.rs) for verified content answers one-byte searches exactly. Probabilistic filters can only rule a file out. [Trigrams](../../crates/project/src/coordinated/direct/scan/slices.rs) can exclude whole files. [Chunk filters](../../crates/project/src/coordinated/direct/scan/leaves.rs) can exclude starts within a chunk when both that chunk and its right boundary still match. Verify surviving intervals including crossings. Without enough evidence, verify the whole file. [Independent reads](../../crates/project/src/coordinated/direct/scan/parallel.rs) can overlap. One owner emits answers in path order. A disconnect stops new work and waits for active helpers.

```mermaid card=lifecycle title="Direct command"
stateDiagram-v2
    [*] --> Checking: negotiate one command or a session
    Checking --> Refused: bad request or session
    Checking --> Reading: select live view
    Reading --> Selecting: search current paths
    Selecting --> Reading: complete group exclusion or proven content decision
    Selecting --> Verifying: unresolved chunks or files
    Verifying --> Verifying: combine eligible exact spans and check bytes
    Verifying --> Failed: invalid or missing bytes
    Verifying --> Reading: verified match or miss
    Reading --> Reading: send results or progress
    Reading --> Failed: read, connection or validation failure
    Reading --> Saving: new summary, signature or verified decision ready
    Saving --> Saving: check session and append bound cache batches
    Saving --> Failed: cancelled or fenced
    Saving --> Complete: healthy end even if cache write failed
    Reading --> Complete: receive final success without cache work
    Checking --> Waiting: admit whole-file put
    Waiting --> Refused: missing parent or create conflict
    Waiting --> Waiting: resolve older upload or recall permission
    Waiting --> Staged: journal accepts edit
    Staged --> Complete: publication confirmed and success received
    Staged --> Uncertain: failure or lost reply
    Failed --> [*]: discard partial results
    Refused --> [*]
    Uncertain --> [*]: inspect before retry
    Complete --> Checking: session receives next command
    Complete --> [*]: one-shot, EOF or idle expiration
    class Checking start
    class Reading,Selecting,Verifying,Staged,Saving working
    class Waiting waiting
    class Refused,Failed refused
    class Uncertain uncertain
    class Complete done
```

The caller must check the final status. On a session the first reply to each command must acknowledge its sequence number. This identifies the command and carries no durability guarantee. Any failure ends the session. The server closes it after 60 seconds idle between commands. A long scan sends progress when it reaches a checkpoint. A single blocked interval can still exceed the 60-second wait for a reply. A disconnected client cannot assume a put failed. A confirmed put changes the existing inode in place, preserves executable status and reaches the same publication barrier as a synchronous write. The [put tests](../../crates/project/tests/coordinated/direct/put_tests.rs) include a replacement while waiting for recall. The [socket tests](../../crates/cli/src/project/link/direct/tests.rs) cover interruptions and malformed results.

The [coordinator](../../crates/project/src/coordinated/engine.rs) can train the search index on [verified write bytes](../../design/features/storage/ingestion.md). The optional background flush follows publication and stops retrying after an append failure. An active search can retry. The [group table](../../design/features/storage/groups.md) excludes only complete windows in the selected immutable view. It is discarded on restart.

On startup [replay](../../crates/project/src/coordinated/direct/scan/cache/persistence.rs) accepts complete summaries, trigram signatures and [exact decision records](../../design/features/storage/persistence.md) from the bound [index file](../../crates/journal/src/search_index.rs). Bad framing, checksum or identity discards the restored cache. A miss scans current bytes. A changed file cannot use the old content identity. Each valid signature recreates postings using fresh local slots. Training can add signatures after the summary was saved. The private index can retain a verified match or miss against the literal digest and content identity. Its owner must be trusted. Slot and chunk summaries disappear on restart. Cache recovery is best effort. The current format skips old batches and restores full-width buffers. Folding small-file filters can only add candidates. [Admission and range planning](../../design/features/storage/density.md) limit optional work and the gaps between exact spans. Checks run against the current selection even when a prior result was cached. Cache writes can be lost and never acknowledge a file edit. See [recovery scenarios](../../crates/project/src/coordinated/direct/scan/cache/persistence/tests.rs) and [private file checks](../../crates/journal/src/search_index/tests.rs).

## Live reads and publication

On Linux a coordinated mount is private to its owner. Mutable attributes and names have zero kernel validity. The current file model grants the owner read and write access and tracks executability separately. Explicit access and directory changes check current attributes. Revisit this shortcut before introducing other ownership or mode semantics.

An admitted read pins the view and generation before resolving the file and fetching data. Another session can replace the file during that fetch. The earlier call may return its original bytes. A changed generation prevents a new grant for those bytes. A disconnected session or fenced server cannot finish the read successfully.

Only one publisher can run at a time. A background tick handles one attempt. A sync waits through its target generation. A synchronous overwrite resolves any older attempt before staging its own bytes. Neither waits for a publisher while holding the operation lock.

```mermaid card=lifecycle title="Live publication"
stateDiagram-v2
    [*] --> Staged: journal confirms linked edit
    Staged --> Uploading: capture durable attempt
    Uploading --> Uploading: other sessions can read or journal later edits
    Uploading --> Pending: storage outcome unknown
    Pending --> Uploading: verify and retry the same attempt
    Uploading --> Fenced: conflicting revision or uncertain journal
    Uploading --> Installing: verified publication
    Installing --> Staged: later edits still pending
    Installing --> Fenced: uncertain journal
    Installing --> [*]: all staged edits covered
    Fenced --> [*]: stop and inspect
    class Staged start
    class Uploading,Installing working
    class Pending waiting
    class Fenced uncertain
```

The [workspace](../../crates/project/src/workspace/exclusive.rs) checks an outstanding attempt against the store on restart before the coordinator admits sessions. A failed latest-head lookup during reconciliation keeps the attempt for retry. The [durability scenarios](../../crates/project/tests/coordinated/durability.rs) cover collisions and retries. The [sparse tests](../../crates/project/tests/sparse/coordinated.rs) cover later edits during verification.

### Live directory handles

A lookup reaching the coordinator checks the current [workspace view](../../crates/project/src/view.rs). The [metadata cache](../../crates/project/src/coordinated/metadata.rs) can reuse a name, its absence, or a file's size and executable bit within that view. The cursor packs the same facts with each name and populates the server cache from current pages. The registry owns live bindings and generations. A change in any part of the view invalidates the cached facts and first pages together.

```mermaid card=lifecycle title="Directory window"
stateDiagram-v2
    [*] --> Opening
    Opening --> Pinned: pin view without a cached page
    Opening --> Covered: pin same view and return a warm first page
    Opening --> Refused: invalid target or view budget exhausted
    Pinned --> Fetching: first demand
    Covered --> Covered: reuse rows or proven end on this handle
    Covered --> Fetching: offset outside window or page evicted
    Fetching --> Covered: checked rows on the pinned view
    Fetching --> Pinned: storage failure permits later retry
    Fetching --> Closed: malformed or lost reply fences the client
    Pinned --> Closed: close or disconnect
    Covered --> Closed: close or disconnect
    Closed --> [*]
    Refused --> [*]
    class Opening start
    class Pinned waiting
    class Fetching working
    class Covered done
    class Refused refused
    class Closed ended
```

An old handle can still list a name after a peer removes it. A fresh open sees the changed view. The first demand can populate the server's first page only if the handle still refers to the current snapshot. The client checks [page boundaries](../../crates/project/src/coordinated/cache/listing.rs) before treating a short reply as the end. See the [directory scenarios](../../crates/project/tests/coordinated/directory.rs) and [feature plan](../../design/features/storage/metadata.md).

### Directory permission

A lookup can reuse an existing binding when the parent and child have live support in this session. Root is permanent. A positive lookup hit adds a local reference. Forget pays off those references before releasing the server's count. The [client cache](../../crates/project/src/coordinated/cache/browse.rs) keeps that accounting even when it evicts the name. A supported name hit refreshes the linked attribute with the same child stamp. A confirmed absent child needs a live parent stamp and a timed grant for the observed epoch. The mount returns the ordinary missing error and incurs no reference credit. Local hits do not extend permission.

```mermaid card=lifecycle title="Directory permission"
stateDiagram-v2
    [*] --> Online
    Online --> Checking: send an eligible operation
    Checking --> Protected: matching grant class and epoch before deadline
    Checking --> Online: missing or late grant or ordinary refusal
    Protected --> Protected: supported name, confirmed absence or linked attribute hit
    Protected --> Protected: current read-only handle confirms metadata, EOF or resident bytes
    Protected --> Checking: surrender and send another eligible operation
    Protected --> Online: expiry or another wire operation
    Protected --> Returning: idle recall
    Returning --> Online: surrender acknowledged
    Returning --> Fenced: uncertain return
    Checking --> Fenced: lost or invalid response
    Protected --> Fenced: connection failure detected
    Fenced --> [*]: remount
    class Online start
    class Checking working
    class Protected done
    class Returning working
    class Fenced uncertain
```

The [directory window](../../design/features/storage/latency.md) starts before sending. A slow exchange can request a longer window next time. A late grant remains subject to recall even when it cannot serve a hit. Restart under the journal lock waits 1,600 ms to cover either class. Every logical mutation conflicts with directory permission. A new epoch drops saved observations. A file grant and a directory grant share one slot. A file grant cannot authorize a directory lookup. [Directory permission](../../design/features/storage/sweep.md) can also cover an open validated in the same epoch until close or loss of authority. Every mutation waits for this permission. The [client checks](../../crates/project/src/coordinated/cache/tests/pages/sweep.rs) require matching generation, size, handle, inode and range. The [session tests](../../crates/project/tests/coordinated/browse.rs) exercise orphaned identities and writer admission. The [feature plan](../../design/features/storage/browse.md) links the remaining cases.

### Reading stored ranges

The [S3 adapter](../../crates/s3/src/project/fetch.rs) groups missing immutable spans by revision and offset and joins adjacent ranges. It checks the response validator and range, verifies each demanded leaf and restores caller order. The store admits up to four concurrent payload GETs. Duplicate demand waits and checks the cache again. Same-origin windows and the last chunk batch can supply [resident portions of the demand](../../crates/s3/src/project/fetch/ranges.rs). Fetch a single missing interval when possible, or the complete range when the missing parts are separated. On digest failure, retire the contributing speculative buffers. Consecutive full chunks can grow the horizon from 256 KiB to 1 MiB. A discontinuity resets growth. A failure drains started work and returns an error. Bytes from neighboring files can serve a later read only after that span passes its own checks. The [measured transfers](../design.md#directory-delegations-and-storage-traffic) include ordinary directory search and a fragmented binary.

### Validating anonymous pages

On Linux the attached client can keep file bytes in a bounded [anonymous file](../../crates/cli/src/project/link/pages/linux.rs). Under byte or entry pressure the [admission policy](../../crates/project/src/coordinated/cache/admission.rs) throttles new insertions by size class. A replacement invalidates the old range even if insertion fails. Each open still goes through the coordinator. Up to four [resident ranges](../../design/features/storage/resident.md) can supply a candidate generation. Every piece must agree on inode, generation and size. A gap or failed read discards the candidate. A current directory grant and matching validated read-only open can confirm that candidate locally. Otherwise the coordinator must confirm the current handle, generation and size. Only a confirmed hit can earn [eviction protection](../../design/features/storage/admission.md). A changed generation or size retires the selected stale ranges on refill. A new generation returns new bytes. A failed cache read falls back to the regular read. A failed connection discards the cache. A second entry never inherits the first entry's permission. See [cache validation](../../crates/project/src/coordinated/cache/tests/pages.rs) and the [storage limits](../../crates/cli/src/project/link/pages/linux/tests.rs).

### Read permission

The [client](../../crates/project/src/coordinated/cache.rs) keeps one range in memory. Adjacent reads can grow it up to the end of the last chunk needed by the caller. A seek, a generation change or a read failure resets prediction. The [stream scenarios](../../crates/project/src/coordinated/cache/tests.rs) cover changes at EOF, chunk boundaries and failures. It checks containment on the same inode and open handle. Only a Linux mount started with `--read-delegations` can reuse the range without contacting the server. The [wire checks](../../crates/cli/src/project/link/tests.rs) cover late replies, a change in length without a change in generation, and loss of the connection.

```mermaid card=lifecycle title="Read permission"
stateDiagram-v2
    [*] --> Empty
    Empty --> Checking: request bytes
    Cached --> Checking: validate or request another range
    Checking --> Cached: receive exact bytes through EOF or confirm reuse
    Checking --> Permitted: confirmed generation and grant within deadline
    Permitted --> Permitted: contained read before deadline
    Permitted --> Checking: missed range, expiry or faulty clock
    Permitted --> Cached: surrender before another ordinary wire request
    Permitted --> Returning: idle recall or recall during heartbeat
    Returning --> Cached: server acknowledges surrender
    Returning --> Fenced: lost or invalid reply
    Cached --> Empty: close the matching handle
    Permitted --> Empty: close the matching handle
    Checking --> Fenced: lost or invalid reply
    Permitted --> Fenced: heartbeat failure
    Cached --> Fenced: heartbeat failure
    Fenced --> [*]: discard bytes and remount
    class Empty start
    class Checking working
    class Cached waiting
    class Permitted done
    class Returning working
    class Fenced uncertain
```

The client starts its deadline before sending. The server starts a longer protection interval when granting. A heartbeat never extends either deadline. The [clock requirements](../design.md#delegated-reads-on-a-live-checkout) must hold across a pause. A read that already started may overlap a later write.

```mermaid card=lifecycle title="Writer admission"
stateDiagram-v2
    [*] --> Inspect
    Inspect --> Waiting: request return of a conflicting grant or preserve orphan deadline
    Waiting --> Inspect: wake and check session, journal, live target and time again
    Waiting --> Failed: wait or clock failure
    Inspect --> Failed: session, journal or target invalid
    Inspect --> Apply: no protection remains
    Apply --> Failed: operation failed
    Apply --> Accepted: linked edit journaled or detached file updated
    Accepted --> [*]
    Failed --> [*]
    class Inspect working
    class Waiting waiting
    class Apply working
    class Accepted done
    class Failed refused
```

A [recall message](../../crates/cli/src/project/link/recall.rs) asks the holder to surrender permission. Only an ordered request after client surrender, or expiry, releases the writer. A notice can cross an ordinary request that has already surrendered the permission. A heartbeat alone never surrenders it. If a notice arrives during a heartbeat the client explicitly returns permission with its own request deadline. The [socket tests](../../crates/cli/src/project/link/tests/recall.rs) cover delayed and malformed replies.

While a writer waits, the [coordinator](../../crates/project/src/coordinated/engine.rs) releases the operation lock and suppresses new grants. Validation continues. On a disconnect, it keeps the latest outstanding deadline for each kind of grant across disconnected sessions. A directory grant protects even a replacement inode binding until that deadline. The [ordering tests](../../crates/project/tests/coordinated/leases.rs) exercise wait and recovery paths from the [delegation plan](../../design/features/storage/delegation.md). The [two-mount test](../../scripts/coordinated.py) verifies bytes through open descriptors and after restart.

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

## Independent mount connectivity

The [mount worker](../../crates/mount/src/fuse/project/sync.rs) reports changes to the last completed sync. A connected drive can still have an open draft or pending edits. The [read cache](../../design/features/storage/budget.md) can drop all entries without deleting journaled changes. Reads can fail when their bytes are missing during an outage.

```mermaid
stateDiagram-v2
    [*] --> Attaching
    Attaching --> Refused: setup failure
    Attaching --> Attached: filesystem ready
    Attached --> Connected: sync succeeds
    Attached --> Retrying: sync fails
    Connected --> Retrying: sync fails
    Retrying --> Retrying: capped backoff
    Retrying --> Connected: sync succeeds
    Attached --> Closing: detach
    Connected --> Closing: detach
    Retrying --> Closing: detach
    Closing --> Stopped: worker joined and final sync succeeded
    Closing --> Recovery: final sync failed
    Recovery --> Attaching: reopen the same journal
```

The [transport tests](../../crates/mount/src/fuse/native/fskit/tests.rs) exercise startup, message boundaries and shutdown with a substitute channel. The [mounted outage test](../../scripts/project-outage.py) observes the published head independently before and after reconnect and journal replay.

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
