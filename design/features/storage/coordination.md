# Coordinated project mounts

## Intent

Two applications on independent hosts can edit one live project with ordinary filesystem calls. The coordinator serializes the calls before returning results. The existing project mount remains a separate workflow. Treat contents as bytes. Refuse an unavailable coordinator without switching to independent writes.

## Requirements

- **COORD-001**: All clients observe a single order of FUSE writes to an open file, with append placing each request at the current end.
  Required scenarios: offsets, overwrite, append, truncate
- **COORD-002**: Rename and unlink preserve the file behind a live handle, independently of the current occupant of a name.
  Required scenarios: rename, replace, unlink, subtree
- **COORD-003**: Exclusive name creation and nonblocking Linux `flock` calls admit only compatible holders.
  Required scenarios: exclusive, contention, disconnect
- **COORD-004**: The authority acknowledges linked changes only after the recovery journal accepts them, and successful file or directory `fsync` requires publication.
  Required scenarios: failure, restart, publication
- **COORD-005**: The private stream bounds frames and fences the client on invalid or uncertain replies without resending a mutation.
  Required scenarios: roundtrip, malformed, lost
- **COORD-006**: A project cannot admit two independently initialized coordinator journals or mix new writable mount modes.
  Required scenarios: owner, competing, mixed
- **COORD-007**: The mount uses the shared operation port for file and directory calls, maps equality and refusal correctly and never trusts cached bytes across writes.
  Required scenarios: flags, errors, directory

## Plan and ordering

Use one coordinator on a persistent host per project. Place its Unix socket in an owner-only directory. Forward it privately using SSH for another machine. The client receives no bucket credentials. Only trusted users with access to that socket may connect. Project access remains the bucket owner's responsibility. This is a single authority, with no replication or automatic takeover. The same journal and private identity must survive restart. Never clone an active identity or run old/direct writers against this prefix.

| State | Input | Guard and effect | Outcome | Check |
| --- | --- | --- | --- | --- |
| Unclaimed | Writable mount starts | Recover first, reserve the server socket if needed, then conditionally claim or verify the mode | Different mode or owner refused | COORD-006 |
| Ready | Two callers create a lock file | Validate parent and test absence inside serialization, journal insertion | Only one exclusive create succeeds | COORD-003 |
| Open | Write or append | Resolve current inode bytes, patch at offset or current end and journal under one order | Next read sees accepted bytes | COORD-001 |
| Linked | Rename over a target | Validate first, atomically edit paths, then rebind identities | Source handles follow the move and replaced handles stay detached | COORD-002 |
| Unlinked | Write via a live descriptor | Keep orphan data in memory until last close | No name resurrected | COORD-002 |
| Open | Try an advisory lock | Decide compatibility per inode and open handle | Release at unlock, last close or disconnect | COORD-003 |
| Changed | File sync | Publish through the existing conditional revision and recovery path | Only confirmed persistence is success | COORD-004 |
| Writing | Publication fails after a synchronous append | Fence the writing session and release locks | Inspect before retrying, other clients can still sync | COORD-004 |
| Saving | Journal fails | Refuse acknowledgement, retain recovery evidence | No speculative new inode binding | COORD-004 |
| Connected | Lost or malformed reply | Shut down the session, discard session handles, no automatic replay | Outcome can be unknown, remount and inspect | COORD-005 |
| Mounted | Kernel call | Use zero entry and attribute timeout and direct file I/O | Fresh results from the authority | COORD-007 |

Use existing paged views, bounded directory windows, journal and chunk edits. Namespace operations and byte mutations have one serialization point. Keep transport I/O outside that critical section. Account for live session resources, bound client and frame counts, and release handles on disconnect. A live inode stays stable through rename while references remain. Directory entry numbers are hints. Reconnect requires a fresh mount. An exclusive lock file remains linked after disconnect until explicitly unlinked. A disconnected advisory lock does not.

With H live bindings and handles, P index pages, W pending paths, L leaf size, K affected chunks and B bytes, target O(H) retained bindings plus outstanding directory snapshots, detached bytes and bounded buffers. Lookups have map costs plus O(log P + L) per path component on an opened index. Edits pay for changed bytes, file chunk descriptors, O(W) working-set comparison and journal sync. A directory move can visit its bounded subtree and O(H) bindings. A sync can rewrite O(P) root metadata. No whole-tree scan per syscall. One ordered request per connection. Timeouts fence an uncertain stream. No transparent retry.

## Adversarial review and measurements

Compare ext4 with two kernel mounts on two separate Linux sandboxes. Force both opens before either writes. Exercise disjoint and overlapping writes, simultaneous appends, rename while open, replacement and unlink with name reuse, contested exclusive creation and advisory locks. Verify data through a fresh mount. Check coordinator loss, refused duplicate startup, durable journal replay and failed publication. Separate native, local coordinator and cross-host timings including the transport. Use synthetic data and loopback Floci. Keep all private paths and infrastructure details outside the repository.

### Pre-implementation review

Bind the remote claim to a durable random identity beside the locked journal. Persist and sync it and the parent directory before claiming. A same-agent label is insufficient. Recheck after uncertain creation and refuse a missing identity against an existing claim. Never mix clients that predate this protocol. Fence the authority after uncertain journal persistence until replay. Use session heartbeats and a bounded entire frame deadline so connected idle holders keep locks and silent disconnects expire. A call admitted before a disconnect may finish with unknown outcome. Do not reconnect a failed session. Negotiate remote flock on Linux explicitly without advertising POSIX byte-range locks. Test duplicate descriptor lifetime and lock transitions against the actual kernel.

### Scope

The [coordination design](../../../docs/design.md#one-order-for-live-operations) explains why a single authority is necessary and why recovery is manual. POSIX record locks, shared post-append file positions, atomicity across multiple FUSE requests and publication via `syncfs` are outside this contract.
