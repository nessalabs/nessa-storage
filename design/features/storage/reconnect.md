# Independent mount reconnection

A launcher needs to distinguish a mounted project whose last sync succeeded
from one that is waiting to retry. The mounted process keeps handling requests
through a transport outage. The workspace and its recovery journal continue to
own publication and pending edits.

- **RECONNECT-001**: An independent mount with `--sync-events` emits a redacted JSON line for the first completed background or final sync outcome and for each subsequent change in outcome.
  Required scenarios: outcomes, wire, optional
- **RECONNECT-002**: A background sync error increases the next wait up to a ceiling, and a successful sync restores the configured poll interval.
  Required scenarios: backoff
- **RECONNECT-003**: Closing an attached mount wakes its poll worker and attempts final sync after the worker stops.
  Required scenarios: stop, in-flight, journal
- **RECONNECT-004**: An unavailable status reader cannot prevent final sync.
  Required scenarios: blocked, closed
- **RECONNECT-005**: The status stream emits a redacted conflict event when workspace sync or handle staging preserves a peer conflict.
  Required scenarios: conflict, stale-handle
- **RECONNECT-006**: A mount with `--sync-events` exits with code 3 if its final sync failed after attachment.
  Required scenarios: exit
- **RECONNECT-007**: An independent mount with `--sync-events` exits with code 4 for a permanent startup refusal before attachment.
  Required scenarios: permanent, transient, legacy
- **RECONNECT-008**: An independent mount with `--sync-events` reports attachment before any sync outcome.
  Required scenarios: attached, unattached, pressure
- **RECONNECT-009**: The independent mount accepts an explicit FSKit backend request through `--fskit` on macOS.
  Required scenarios: platform

## Plan

The mount owns attachment and the sequence of background and final outcomes.
Its native callback reports attachment once after FUSE registers the mount
and before starting the poll worker. It reports typed sync events through a
callback that avoids I/O after each sync returns. The first
poll waits the configured interval. Consecutive failures double that wait up
to the greater of the configured interval and five seconds. A stop wakes even
the maximum wait immediately. A sync already in progress finishes in order
before final sync starts.

The CLI owns stdout. It emits compact newline-terminated objects with a
`sync` field whose value is `attached`, `connected`, `retrying` or `conflict`.
The FSKit attachment also carries `volume`, eight decimal bytes of the
opaque native filesystem ID. The native adapter captures the ID at mount
completion and verifies it before announcing attachment. The launcher matches
that ID to the mount table before claiming the volume, even on its first poll.
The record contains no mount path or project identifier.
Here `connected` means the last completed mount sync succeeded. Staged or open
edits can still await publication. The initial outcome comes from the first
completed sync, and explicit filesystem fsync retains its own result. Conflicts
report preservation without including paths. Ordinary CLI invocation emits no
status stream. A permanent refusal before attachment maps to exit 4 only
in status mode. Unsupported configurations, input, permission, occupancy, missing resource and invalid
data errors are permanent startup refusals. Transport, service and timeout
errors retain the usual failure status. An attached session that fails final
sync still exits with code 3. macOS project mounts request the fixed Finder volume label
`Nessa Storage` through the existing FUSE option boundary.
The macOS launcher requests FSKit on macOS 15.4 and later. The native FUSE
adapter passes the requested backend to macFUSE. FSKit can attach without
reducing boot security on Apple silicon. Earlier macOS launchers and manual
mounts without the flag use the macFUSE default. The CLI rejects the flag on
other platforms and for other subcommands before opening a journal or store.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Starting | FUSE attachment succeeds | Report attached before starting the poll worker | RECONNECT-008 attached, pressure |
| Starting | Permanent refusal | Report exit 4 in status mode without an attachment event | RECONNECT-007 permanent, legacy, RECONNECT-008 unattached |
| Starting | Transient refusal | Preserve ordinary exit status for retry | RECONNECT-007 transient |
| Attached, no recorded sync | Completed poll or final sync | Report its outcome once | RECONNECT-001 outcomes, RECONNECT-003 stop |
| Attached | Sync fails | Keep serving and wait with capped backoff | RECONNECT-001 outcomes, RECONNECT-002 backoff |
| Retrying | Sync succeeds | Report connected and restore the ordinary delay | RECONNECT-001 outcomes, RECONNECT-002 backoff |
| Any sync state | Workspace or handle staging preserves peer conflict | Report a conflict independently of connectivity after dropping locks | RECONNECT-005 conflict, stale-handle |
| Attached | Unmount during wait | Wake poll worker, then attempt final sync | RECONNECT-003 stop |
| Attached | Unmount during sync | Join the worker, then attempt final sync | RECONNECT-003 in-flight |
| Closing | Final sync fails | Return code 3 in status mode, with journaled edits retained for recovery | RECONNECT-003 journal, RECONNECT-006 exit |
| Any reporting state | Closed or stalled stdout | End output on write failure, or replace oldest events if the queue fills | RECONNECT-004 blocked, closed |

A direct write of small lines would suffice with a continuously drained pipe.
A reader can stop draining stdout while keeping it open, so a direct write
could stop retries and unmount. One writer thread takes events from a fixed
size queue using submission that never waits for I/O. A newer outcome can
replace an older queued one and pending conflict notifications can coalesce.
The attachment event stays at the head of the queue until the writer takes it.
The writer uses an owned copy of the stdout descriptor and mount
shutdown proceeds independently of it. The CLI permits only a bounded drain
after final sync so an open stalled reader cannot prolong exit indefinitely.
Failure to create the reporter prevents mounting in status mode. Delivery is best effort after backpressure. Status uses O(1) retained space and
O(1) work per completed sync or reportable conflict batch, excluding workspace
work and conflict diagnostics. Diagnostic buffering uses O(P) space for P path
bytes only during a sync or handle staging batch containing conflicts. A
regular mount prints diagnostics after releasing mount and workspace locks.
Status mode reports background outcomes and conflicts through the event sink.
Terminal exit diagnostics continue to use stderr.

## Adversarial review

Check whether a writer blocked indefinitely or exiting on a closed pipe can
interrupt a publication or the final journal path. Check whether sync outcomes
are ordered across unmount, whether errors are deduplicated by outcome rather
than by text, and whether conflict reporting writes while a workspace lock is
held. Check that mount mode is the only CLI entry point that accepts the flag.

## macOS transport

FSKit must work with the normal macOS startup security policy. The macFUSE
5.5 framework owns the extension connection. Its public channel can carry
messages without exposing a device file descriptor. The usual fuser
libfuse2 path asks for such a descriptor and can fail before INIT.
A stream socket can split or join requests, whereas fuser reads one message
per system call. A private pair of connected Unix datagram sockets preserves
the message boundaries and reuses the same Rust filesystem callbacks.
A second implementation of the filesystem through native callbacks would
duplicate handle, flush and release behavior.

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Starting | Extension unavailable or disabled | Refuse without a fallback to the kernel backend | Native refusal and process status tests |
| Starting | Handshake while the framework mounts | Serve the protocol while startup completes and announce the attachment only after confirming the captured volume ID | Native startup and RECONNECT-001 wire tests |
| First launcher poll | Mount table shows a missing or different volume ID | Wait for the child outcome and preserve any replacement volume | Launcher attachment parsing and identity tests |
| Attached | Read or write | Relay one whole message each way with bounded storage and reject oversize messages | Transport tests and native byte round trip |
| Attached | Detach or error | Release blocked receivers and join workers before final sync | Transport shutdown and final sync tests |

With a fixed number of buffers and a message bound B, bridging takes O(B)
space and O(n) work for an n-byte message. This protocol memory is separate
from the reusable S3 cache. A system extension approval belongs to the user.
Use the File System Extensions pane under By Category on macOS 26.
