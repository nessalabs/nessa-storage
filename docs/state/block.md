---
id: storage-block
title: Reading a block
kind: statechart
status: implemented
summary: Overlapping requests share pending data and a single result.
parent: storage
sourceRevision: "2ad2f31627ddbb5d834f4de3240af3621ec77753"
sources:
  - design/features/storage/addressing.md
  - crates/s3/src/tests/addressing.rs
  - crates/s3/src/lib.rs
  - crates/reader/src/lib.rs
  - crates/reader/tests/reader.rs
  - crates/s3/src/aws.rs
  - crates/s3/src/runtime.rs
  - crates/s3/src/tests.rs
diagramLinks: {}
---

# One block in one reader

Before a reader exists, the [S3 adapter](../../crates/s3/src/lib.rs) validates the bucket for the configured endpoint and obtains the size and strong ETag with HEAD. An invalid destination or failed HEAD stops the open. The [request tests](../../crates/s3/src/tests/addressing.rs) check the signing scope, bucket placement and range validator.

A block number has meaning within one reader pinned to one object. The reader’s mutex protects lookup, admission, completion and eviction. A single source request can cover several adjacent blocks, so those blocks can share the same pending result.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Pending: claim a batch when capacity is available
    Pending --> Pending: overlapping read joins the batch
    Pending --> Resident: valid block fits the budget
    Pending --> Absent: failure or no retention
    Resident --> Resident: cache hit refreshes recency
    Resident --> Absent: eviction
```

When all eight fetch slots are occupied, a new miss waits and checks the cache again on wake. A hit or an overlap can proceed without a free slot. The network operation runs outside the lock. Finishing a batch releases its slot and signals waiters. With no retention, a waiter can still consume the shared result.

| Event | Observed outcome | Check |
| --- | --- | --- |
| Owner succeeds or fails | Joined requests share bytes or a failure. A later call can retry. | READ-002 shared-miss and failed-retry |
| Source panics | The reader publishes an error to waiters before resuming the panic on the owner. | READ-002 source-panic |
| A block no longer fits | Drop cached ownership. Active reads can keep their own references. | READ-002 eviction and zero-budget |
| The remote version changes | Reject the new response. Previously cached blocks remain pinned to the original version. | READ-003 changed-version |
| GET headers arrive but the body stalls | End the request at the deadline. Partial bytes stay out of the cache. | READ-003 timed-out and short-body |

See the [feature plan](../../design/features/storage/reads.md) for the scenario names and the [reader tests](../../crates/reader/tests/reader.rs) for the simulated interleavings. The tests exercise specific orderings with bounded waits. Other interleavings remain possible.
