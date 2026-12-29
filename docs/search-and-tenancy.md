# Exact search and customer isolation

This is a design note for a future hosted service. Today the caller supplies an object location and credentials. The [project adapter](../crates/s3/src/project.rs) validates prefix syntax and reserves internal record names. The [journal identity](../crates/cli/src/project/native.rs) binds a local workspace to its location and backend. A private socket and the object store protect this prototype. It has no hosted tenant router, per-user revocation service or cross-host failover for the local journal.

## What a query must return

A literal search lists every matching file in one selected view, in path order. The input can be arbitrary bytes. Two paths can share content. A rename changes an answer without changing a byte of the file. The same path can have different contents in two forks. A write can finish while a slow client is consuming results. Resolve the namespace and the view first. Always enumerate the current names for that view. Reuse only verified decisions keyed by content within that authority. Check pending local data as well. A failed scan cannot claim to have returned all matches.

An ordinary application opening a file through FUSE never tells the filesystem its search expression. It may read every byte and ask for attributes several times per path. The application benefits from fewer round trips and local ranges. A direct search can also eliminate files before reading them. Keeping both paths matters for unmodified applications and agents.

## Lessons from turbopuffer

[turbopuffer’s architecture](https://turbopuffer.com/docs/architecture) separates indexing workers from query nodes. It batches namespace writes in an object-store write-ahead log, commits through a conditional update and builds indexes asynchronously. A strong query sees a committed snapshot and searches the committed tail beyond the index cursor. A warm node may already have the required data in memory or NVMe. Routing to that node is an optimization. A cold node can use range reads against the same durable state. The planner weighs extra bytes against another dependent request.

| Design decision | Trade-off for this filesystem |
| --- | --- |
| [Strong reads and a shared log](https://turbopuffer.com/docs/guarantees) | Keep one snapshot across any future index partitions. Use a complete fallback for uncovered data. A local journal can contain edits ahead of object storage, so another node cannot take over from object storage alone. |
| [Cold queries and batching](https://turbopuffer.com/docs/tradeoffs) | The vendor describes a roughly 10 ms strong-read floor, occasional cold tails of hundreds of milliseconds and higher write latency. Avoid a separate remote freshness check per pathname. Never substitute an eventually consistent result for a live read or acknowledge an uncommitted write. |
| [Tenant-specific objects and caches](https://turbopuffer.com/docs/security) | Authenticate once at ingress and carry the resolved tenant through every storage and cache operation. Avoid shared plaintext caches and cross-tenant content deduplication. |
| [Branches](https://turbopuffer.com/docs/branching) and [copies](https://turbopuffer.com/docs/backups) | A branch can share immutable bytes. A copy with separate retention and encryption can survive independent loss. Existing forks depend on pinned parent history. A fork alone is insufficient for disaster recovery. |
| [Sharded namespaces](https://turbopuffer.com/docs/sharding) | Parallel indexing can scale, but a query can fan out to many shards. Keep one commit point. Use path ranges for directory locality and partition secondary indexes only when measurements justify it. |
| [Inverted full-text indexes](https://turbopuffer.com/docs/fts) and centroid-based vector retrieval | Ranked retrieval is useful for discovery. Tokenization, top-k truncation and approximate nearest neighbors can all omit literal matches. Keep any future ranked command separate from exact search. |

### Published limits in context

The [service limits](https://turbopuffer.com/docs/limits) describe the vendor's system. They set no directory or file-count limits here. An unsharded namespace has a 1 TB size limit and a soft guideline of 500 million documents. Up to 256 shards share a log. Their shard count is fixed at creation. Other published figures include 10,000 writes/s at 32 MB/s per namespace, a 2 GB unindexed backlog threshold for write backpressure and 16 concurrent query slots per node for an unpinned namespace. A full queue can return HTTP 429 after 800 ms. These figures describe different bottlenecks and do not guarantee simultaneous throughput.

For a filesystem, charge work by verified bytes, memory, outstanding requests and unindexed bytes. Bound concurrency per tenant as well as globally. Slow background indexing first. Return explicit, retryable overload before accepting work that cannot finish. Never silently truncate results or evict acknowledged edits. Leave capacity for journal recovery and foreground commits. A million names should cause more pages of work.

## Proposed customer boundary

1. Resolve the authenticated identity to an opaque tenant ID in a trusted service. Resolve the requested project and branch against that tenant’s catalog. Only that service derives a regional storage root such as `tenants/<tenant-id>/projects/<project-id>`. Keep names, emails, user paths and credentials out of object prefixes. Never accept a caller-selected bucket or root as proof of access.
2. Authorize the operation against the resolved resource through the injected policy boundary. [Namespace membership alone does not provide per-document permissions](https://turbopuffer.com/docs/permissions). Start with projects as the sharing boundary. A sandbox gets short-lived, scoped access. Apply the same checks to mount, search, direct reads, copies, historical versions and forks. Revoke active sessions and drain outstanding grants before promising that revocation has taken effect.
3. Constrain storage credentials to the resolved prefix, including list operations. Use tenant-scoped cache ownership, project and branch identities, immutable versions and current authorization scope. A digest can identify bytes inside this boundary. Never use it alone to grant access. Keep index files, temporary files, pending journals, memory, backups and logs within the same protection and residency policy.
4. Encrypt storage, temporary disks and transport. Treat byte sets, probabilistic filters and access patterns as sensitive derived data. Consider [customer-managed keys](https://turbopuffer.com/docs/encryption) where contracts require them. Keep cross-key transfers explicit. Record principal, action, resource, result and revision without logging file contents or search text.
5. Track references from live roots, snapshots, in-flight readers, journals and forks before reclaiming immutable objects. Deletion must cover caches, indexes, versions and a documented backup retention schedule. Never reuse a deleted tenant's identifiers. Test restoration into an isolated destination.

Before accepting customer data, exercise two tenants using identical visible paths, fork names and partly identical bytes. Check denied reads, listings, negative search responses, counts, cached positives, restores, stale credentials and branch creation. A mixed-tenant request must fail before any unauthorized I/O. Test a noisy neighbor, coordinator loss before publication, replay, regional recovery and deletion with a surviving fork. A same-owner two-host test cannot establish these properties.

## Choosing an index

[Indexed regular expression search](https://swtch.com/~rsc/regexp/regexp4.html) and [Blackbird](https://github.blog/engineering/architecture-optimization/the-technology-behind-githubs-new-code-search/) illustrate how grams reduce the candidate set. [A comparative evaluation](https://arxiv.org/abs/2504.12251) measures construction, size and false positives across workloads. The [current design](../design/features/storage/sweep.md) starts with bounded summaries that can be derived during reads. It requires no index publication transaction. New search terms still walk the selected view. Saturated filters and common terms can still cause nearly complete scans.

| Measured symptom | Next controlled experiment | Reject the change if |
| --- | --- | --- |
| Sparse candidates download unrelated neighbors | Group adjacent demanded spans in each ordered page. Compare exact ranges against window reuse. [AnyBlob](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) measures the fixed cost of object requests and the bandwidth trade-off. | More requests or latency outweigh the saved bytes across sparse and dense workloads. |
| A few large files account for most downloaded bytes | Summarize candidate start positions per chunk with enough right overlap for the longest allowed literal. Include both chunk identities, verify survivors and rescan unindexed boundaries. | Boundary matches disappear, a single edit invalidates unrelated chunks or summaries cost more than the reads saved. |
| Many long literals survive saturated filters | Compare [winnowing](https://theory.stanford.edu/~aiken/publications/papers/sigmod03.pdf) at the same memory budget. A shared minimum for k-byte grams in a window of w grams is guaranteed only for matches of at least k + w − 1 bytes with identical selection rules. Keep shorter queries on the complete path. | The build cost or extra index traffic exceeds the drop in false positives. |
| Warm searches spend CPU probing scattered summaries | Compare [bit-sliced signatures](https://arxiv.org/abs/1905.09624) grouped by width with rare-gram posting lists. Preserve exact verification and scan any uncovered tail. | More update, compaction and memory work buys little end-to-end time. |

For every variant, compare complete paths with an independent byte scan. Separate time to first result from completion, fresh from repeated terms, data bytes from index bytes and cold starts from recovery. Measure request counts and payload as well as latency. A local emulator cannot predict provider latency, durability or billing.
