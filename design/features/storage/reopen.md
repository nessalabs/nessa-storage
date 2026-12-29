# Ordered read-only open and close batches

## Intent

Reduce coordinator round trips when concurrent callers open and close files. Preserve independent descriptors, handle capacity, detached files and close errors.

## Requirements

- **REOPEN-001**: Send a queued run of eligible handle operations in one ordered request without waiting for more work.
  Required scenarios: queued, boundary, panic
- **REOPEN-002**: Each member obtains the ordinary coordinator outcome for that operation in its place in the batch.
  Required scenarios: order, faults, release, default
- **REOPEN-003**: Validate the complete batch response before exposing any result.
  Required scenarios: roundtrip, invalid, lost, handles
- **REOPEN-004**: A batch authorizes cached reads only for its individually validated open handles under the returned directory grant.
  Required scenarios: warm, expiry, conflicting

## Plan

The mount's serialized call path admits one caller immediately and queues concurrent callers. On Linux, use four FUSE workers to allow two or more handle operations to wait behind an active callback. See the [worker selection plan](parallel.md). After the active call finishes, take an adjacent run of at most four queued read-only file opens and releases. Dispatch one item through the normal call. The default client dispatches a longer run through one typed handle batch. All other calls retain their individual dispatch and order. No timer delays a call to form a batch. The mount owns the queue and assigns each waiter one completion. Wake queued callers on disconnect. Queue space is O(K) for K outstanding kernel callbacks. Framing and coordinator execution take O(B) work and space for B members. Validation compares prior member outcomes in O(B²) work. The batch contains at most four members.

The coordinator executes ordinary handle operations in order. Non-fencing faults belong to their member. On disconnect, stop and fence without reporting uncertain partial success. A batch cannot mutate content or request arbitrary operations. Every successful open still allocates a normal handle. Every close retires it through the same registry and journal readiness checks. The wire reply preserves order and count. Validate every successful reply before serving the batch. Repeated opens of one inode must agree on its complete attributes because the coordinator executes the batch within one workspace state. Successful handle replies must agree with the registry's monotonic allocation and one-time close. Use one directory grant for the complete response and retain the open facts under that grant's deadline and epoch. Retire close facts as for a standalone exchange. Audit member outcomes individually.

## Ordering and evidence

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Idle or serving | Eligible requests arrive | Dispatch immediately when idle and combine adjacent waiters when busy | REOPEN-001 |
| Queued | A different request separates two eligible runs | Preserve queue order and send that request individually | REOPEN-001 |
| Executing | One close releases a slot before the next open | Apply each ordinary registry operation in order | REOPEN-002 |
| Executing | A member returns Full or BadHandle | Return that member's error and continue the batch | REOPEN-002 |
| Exchanging | Reply is lost, malformed or mismatched | Fence the connection and reject every uncertain result | REOPEN-003 |
| Granted | Two successful opens report different attributes for one inode | Fence without caching either result | REOPEN-004 |
| Granted | A member's read hits or the grant expires | Use only validated handle facts before expiry | REOPEN-004 |

## Adversarial review

A client-only pool of remote handles leaves closed files pinned after grant expiry. A later writer could exhaust detached-data capacity. Synthetic opens leave the server unable to preserve still-open descriptors through replacement after expiry. An acknowledged batch avoids these races. Check close before open at the shared handle limit, two opens followed by replacement, incorrect reply order, journal failure, recall during an exchange and a single-caller scan. Compare wire exchanges independently of per-operation audit records.
