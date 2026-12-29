# Delegating repeated reads

## Intent

Read hot byte ranges on an open project file without downloading the same data again. A read begun after an acknowledged conflicting write must see current bytes, including EOF. Existing handles still follow rename and survive unlink. Keep all namespace decisions, writes, locks, journal sync and publication at the coordinator. Keep independent mounts unchanged.

## Requirements

- **LEASE-001**: A conditional read validates access and the live inode generation under the same lock that orders byte changes.
  Required scenarios: unchanged, changed, handle, truncate, detached
- **LEASE-002**: Conflicting byte changes wait for all applicable read grants, including grants whose connections have disappeared.
  Required scenarios: writer, surrender, disconnect, restart, failure
- **LEASE-003**: Local reuse requires a contained range of the same open handle and a valid grant acquired before the client deadline.
  Required scenarios: range, expiry, delayed, clock, fence
- **LEASE-004**: Peers must agree on the protocol before operations. Read replies must match the exact range through EOF. Only a matching validation can omit bytes.
  Required scenarios: roundtrip, invalid, lost

## Decision and cost

A client TTL alone can return old data after a peer write. A generation check on every read needs no clock agreement and saves bandwidth, so use it by default. An opt-in short read delegation also eliminates a round trip on repeated hits. Grant only on a confirmed repeat to spare one-pass reads and alternating edits. A callback channel and a second persistent grant log would add failure modes. Bound the grant lifetime instead. [NFSv4.1 delegations](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.4), [restart grace](https://www.rfc-editor.org/rfc/rfc8881.html#section-8.4.2.1) and [Chubby §2.8](https://storage.googleapis.com/gweb-research2023-media/pubtools/4444.pdf) motivate the protection interval.

Keep one primary range per connection. Its retained bytes are at most one maximum read per attached client. [Secondary pages](direct.md) have a separate byte budget. Selection is O(1) and copying B bytes is O(B). Check at most one grant per live session, O(S) time and space for S sessions, plus one orphan deadline per grant type shared across sessions. A [directory grant](browse.md) uses the same slot. Keep direct I/O and zero metadata timeouts. No additional on-disk client cache.

## Ordering

| Current state | Input | Check and effect | Outcome | Evidence |
| --- | --- | --- | --- | --- |
| Connecting | Peer greeting | Require an exact protocol match before mount or dispatch | Reject incompatible peers | LEASE-004 |
| Empty | Read | Resolve live access and bytes with inode generation | Save only this range | LEASE-001 |
| Cached | Contained read | Validate same inode, handle and generation on server | Return current bytes on mismatch or confirm reuse | LEASE-001 |
| Validated | Linux client requests delegation | Install protection under the operation mutex before reply | Client can reuse until its earlier deadline | LEASE-002 |
| Delegated | Matching local read | Check elapsed time while holding the connection lock | Return bytes or validate remotely | LEASE-003 |
| Delegated | Next ordinary wire request | Client first discards local permission and server retires its slot in order | No waiting on own grant | LEASE-002 |
| Delegated | Heartbeat | Never renew or implicitly surrender permission | Failure fences all future reads | LEASE-003 |
| Protected | Peer writes, appends, truncates or resizes | Release the mutex during the wait, suppress new grants and recheck the live target on waking | Execute through normal journal path | LEASE-002 |
| Protected | Lost connection | Retain conservative orphan barrier even after inode retirement | No early reuse of retired identity | LEASE-002 |
| Any | Server restart | Wait a full protection interval after taking the journal lock before serving | Covers prior grants without replaying them | LEASE-002 |
| Any | Invalid or lost reply | Clear cache and close transport without retry | Remount to inspect | LEASE-004 |

## Failure assumptions and review

For a file grant the Linux client measures 80 ms from before sending with a suspend-aware clock. The server protects for 160 ms from granting. See [directory windows and restart grace](latency.md) for longer metadata protection. No synchronized wall time is needed. Opt in only where the client elapsed clock advances by at least half the server rate across pauses, migration and suspend. Arbitrary clock freezes and snapshot rollback invalidate that assumption. Use validation without local grants there. Fail closed on clock errors or regression. Do not downgrade a serving binary with live clients.

The existing connection mutex serializes grant checks, replies and fencing. Overlapping reads can linearize before a later write. Close ends the handle’s authority. A new open needs fresh validation even for [resident bytes](sweep.md). Never reuse data across a remount. Validate same-size replacement, partial ranges and EOF, stale descriptors, delayed delivery, loss of the reply, paused readers, disconnect and restart. Compare native disk, prior coordinated mounts, validation and delegated reads, one-pass scans and writer delays. Verify exact bytes after restart and repeat journal crash tests against Floci.

### Adversarial checks

Include both open and create with truncation. Re-evaluate the live target, journal health, session and barriers on waking. Suppress new conflicting grants during the wait and remove suppression on every exit. Before retiring a disconnected session, preserve the maximum unexpired grant across disconnects in any order. A path can be rebound under another inode number. Namespace changes preserve the bytes of a still-open descriptor. Use the normal ordered operations for those changes and guard every subsequent mutation of its contents.
