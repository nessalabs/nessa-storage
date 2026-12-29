# Exact search and customer isolation

An operator can now run one [coordinator per provisioned project](../README.md#run-a-coordinator-for-one-tenant). The CLI also supports direct object locations. Hosted authentication, per-user revocation and cross-host journal failover are future work.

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

## Deployed by a trusted operator

The [scoped command](../crates/cli/src/project/scope.rs) selects one root, tenant, project and optional pinned fork before opening the project. Each process owns its caches. Its private directory holds the socket, pending journal, coordinator identity and optional index. The journal binding includes the resolved location, storage backend and agent. The socket checks the OS peer. A request can name a file within that project. It cannot switch the process to another project. Use separate isolated workers, dedicated OS accounts and externally restricted storage credentials. A prefix is a naming convention. Only the storage provider can enforce the credential restriction.

The trust boundary includes processes running as the same account, administrators and anyone with equivalent privileges. Do not share an OS account across mutually untrusted tenants or let a remote client choose launch parameters. Protect the directory, logs, credentials, service host and transport. A client that controls the journal or coordinator account is inside this boundary.

Each decoded operation gets a server-generated request ID. The server combines a random 128-bit process identifier with a checked monotonic counter. A session number links calls on one connection. These fields correlate operator logs. They grant no access, provide no idempotency and do not appear on the client wire or in stored revisions. Logs omit paths, search text, file data and arbitrary error messages. Use opaque operator-supplied identifiers, including fork names. Restrict log access by tenant.

A future gateway should authenticate the caller and resolve the allowed project before connecting to its coordinator. Evaluate per-user actions through one injected [Cedar](https://docs.cedarpolicy.com/) authorizer there. Enforcement must cover the mount, direct API, historical and fork paths, including cached and long-lived access. Decide how to fence active sessions and invalidate local grants on revocation before exposing this service to untrusted users. The current CLI has no user policy engine.

## Cost of exact search

Let P count directory entries in scope, N the bytes in the names examined, C the chunk descriptors, B the bytes read or revalidated, M the literal length, and R the output bytes. A direct search still enumerates paths. A hot exact query costs expected O(P + N + C + B + M + R) plus index page lookups, with bounded cache probes and expected constant-time hash access. Pending local bytes can contribute to B on a cache hit. A new term can require reading the entire selection. A one-byte term can use verified byte sets. Reusing a file decision never bypasses the current namespace. For multiple explicit paths add the cost of sorting and resolving those scopes.

* The [trigram index](../crates/project/src/coordinated/direct/scan/slices.rs) transposes content signatures into 3,072 rows. A sparse row holds up to 64 slots before converting to a bitmap. At most 16 sampled rows are intersected, least frequent first. For S indexed slots this costs O(16 × (ceil(S / 64) + 64)) word operations plus sampling. Slot generation and index identity protect a query against eviction and reuse. Saturation or a hash collision can increase verification work. A missing slot always falls back to other evidence.
* The [chunk index](../crates/project/src/coordinated/direct/scan/leaves.rs) covers possible starts in a 64 KiB chunk plus 4,095 bytes of its successor. Both identities and lengths, or the final boundary, must match. A changed chunk invalidates its own evidence and its predecessor's overlap. Scanning the surviving intervals costs O(C + B + M) plus I/O. KMP carries partial matches through contiguous reads. Uncovered chunks remain candidates.
* The [planner](../crates/project/src/coordinated/direct/scan.rs) selects exact reads for isolated candidates, after eight decisions without a new read, or with bounded forward evidence for the leading candidate in a window. Dense verification can reuse larger windows. [Fetching](../crates/s3/src/project/fetch.rs) sorts each bounded batch of D spans in O(D log D) and verifies bytes against their pinned revisions. Merging work can reduce GETs while fetching unused bytes. Exact range requests still validate complete stored spans.
* The Linux page cache looks up an interval in O(log E + L) for E entries and L bytes copied. FIFO eviction is amortized over inserts. Live metadata still requires kernel requests. A parent established by point lookup in this exact view can save ancestor probes on later child lookups. Listing alone does not prove the parent.

| Owner | Capacity and eviction consequence |
| --- | --- |
| Coordinator | Four hot query slots, each up to 16,384 content decisions. Whole-file summaries use up to 64 MiB and 16,384 entries. A miss repeats the necessary work. |
| Coordinator, volatile | Up to 16,384 trigram signatures and 3,072 posting rows, about 12 MiB maximum raw bitmap and signature storage. Chunk summaries have separate 16 MiB retention and 16 MiB shared build budgets. Busy or full builders skip indexing. |
| Coordinator state directory | The optional whole-file index is capped at 96 MiB. Losing it can add reads after restart. Protect it like customer data. |
| Each S3 project adapter | A 32 MiB payload budget includes speculative windows. Decoded index pages have a separate 16 MiB budget. |
| Each attached Linux client | An optional anonymous cache defaults to zero and accepts up to 1,024 MiB, limited to 65,536 ranges. The ordinary read window and kernel state also use memory. |

These are separate budgets. Allocator overhead, membership maps, active requests, handles, the namespace, the journal and kernel caches also consume space. Total memory is not capped at the sum of the table. A fixed budget covers a smaller fraction of a growing project. Eviction affects performance and never limits the number of files a user can have. See the [cache and transfer measurements](design.md#selective-search-and-scoped-coordinators).

## Proposed customer boundary

1. Resolve the authenticated identity to an opaque tenant ID in a trusted service. Resolve the requested project and branch against that tenant’s catalog. Only that service derives a regional storage root such as `tenants/<tenant-id>/projects/<project-id>`. Keep names, emails, user paths and credentials out of object prefixes. Never accept a caller-selected bucket or root as proof of access.
2. Authorize the operation against the resolved resource through the injected policy boundary. [Namespace membership alone does not provide per-document permissions](https://turbopuffer.com/docs/permissions). Start with projects as the sharing boundary. A sandbox gets short-lived, scoped access. Apply the same checks to mount, search, direct reads, copies, historical versions and forks. Revoke active sessions and drain outstanding grants before promising that revocation has taken effect.
3. Constrain storage credentials to the resolved prefix, including list operations. Use tenant-scoped cache ownership, project and branch identities, immutable versions and current authorization scope. A digest can identify bytes inside this boundary. Never use it alone to grant access. Keep index files, temporary files, pending journals, memory, backups and logs within the same protection and residency policy.
4. Encrypt storage, temporary disks and transport. Treat byte sets, probabilistic filters and access patterns as sensitive derived data. Consider [customer-managed keys](https://turbopuffer.com/docs/encryption) where contracts require them. Keep cross-key transfers explicit. Record principal, action, resource, result and revision without logging file contents or search text.
5. Track references from live roots, snapshots, in-flight readers, journals and forks before reclaiming immutable objects. Deletion must cover caches, indexes, versions and a documented backup retention schedule. Never reuse a deleted tenant's identifiers. Test restoration into an isolated destination.

Before accepting customer data, exercise two tenants using identical visible paths, fork names and partly identical bytes. Check denied reads, listings, negative search responses, counts, cached positives, restores, stale credentials and branch creation. A mixed-tenant request must fail before any unauthorized I/O. Test a noisy neighbor, coordinator loss before publication, replay, regional recovery and deletion with a surviving fork. A same-owner two-host test cannot establish these properties.

## Choosing an index

[Indexed regular expression search](https://swtch.com/~rsc/regexp/regexp4.html) and [Blackbird](https://github.blog/engineering/architecture-optimization/the-technology-behind-githubs-new-code-search/) illustrate how grams reduce the candidate set. [A comparative evaluation](https://arxiv.org/abs/2504.12251) measures construction, size and false positives across workloads. The [current design](../design/features/storage/scope.md) uses bounded summaries that can be derived during reads. It requires no index publication transaction. New search terms still walk the selected view. Saturated filters and common terms can still cause nearly complete scans.

| Measured symptom | Experiment or next comparison | Reject the change if |
| --- | --- | --- |
| Sparse candidates download unrelated neighbors | The planner selects exact reads for sparse candidates. Compare adjacent range grouping against window reuse. [AnyBlob](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) measures the fixed cost of object requests and the bandwidth trade-off. | More requests or latency outweigh the saved bytes across sparse and dense workloads. |
| A few large files account for most downloaded bytes | Measure the current chunk summaries with right overlap against larger grouping sizes and mixed edits. | Boundary matches disappear, a single edit invalidates unrelated chunks or summaries cost more than the reads saved. |
| Many long literals survive saturated filters | Compare [winnowing](https://theory.stanford.edu/~aiken/publications/papers/sigmod03.pdf) at the same memory budget. A shared minimum for k-byte grams in a window of w grams is guaranteed only for matches of at least k + w − 1 bytes with identical selection rules. Keep shorter queries on the complete path. | The build cost or extra index traffic exceeds the drop in false positives. |
| Warm searches spend CPU probing scattered summaries | Compare the current [bit-sliced signatures](https://arxiv.org/abs/1905.09624) and sparse postings against variable-width signatures at equal memory. Preserve exact verification and scan any uncovered tail. | More update, compaction and memory work buys little end-to-end time. |

For every variant, compare complete paths with an independent byte scan. Separate time to first result from completion, fresh from repeated terms, data bytes from index bytes and cold starts from recovery. Measure request counts and payload as well as latency. A local emulator cannot predict provider latency, durability or billing.
