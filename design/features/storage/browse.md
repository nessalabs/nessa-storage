# Directory delegations, packed listings and range fetching

## Intent

Reduce repeated path traversal and remote reads for ordinary files independent of version control. Keep names coherent and preserve durable acknowledgment.

## Requirements

- **BROWSE-001**: Protect directory grants before any namespace, mode, size or content mutation. Suppress grants during draining and retain disconnect and restart protection.
  Required scenarios: mutations, orphan, surrender, draining, identity, clock
- **BROWSE-002**: Reuse positive lookups and linked attributes backed by live session references within a valid directory grant. Reconcile local lookup counts after expiry or eviction.
  Required scenarios: hits, ownership, forget, expiry, epoch, recall
- **BROWSE-003**: Validate one permitted metadata operation and reply inside the bounded grant protocol. Preserve heartbeat, fencing and recall ordering.
  Required scenarios: roundtrip, invalid, recall, lost
- **BROWSE-004**: Reuse a confirmed missing child only while a current directory grant and its live parent stamp protect the observation.
  Required scenarios: hits, ownership, expiry, epoch, faults, mutation, store-fault, roundtrip, connection, audit, open-reuse
- **PACK-001**: Pack names, kinds, sizes and executable bits from one listing snapshot. Populate lookup facts from current pages only. Never treat a listing hint as a lookup reference.
  Required scenarios: fields, stale, bounds
- **FETCH-001**: Fetch independent demanded stored ranges with bounded parallelism. Preserve coalescing, exact order, verification and error handling.
  Required scenarios: overlap, order, failure, mixed, concurrent, sequential
- **FETCH-002**: Interleaved small-file readers can reuse bounded neighboring bytes from the same revision. Verify each new span before exposing it and charge all retained batches to the existing budget.
  Required scenarios: alternating, boundary, eviction, reuse

## Approach

Keep zero kernel timeouts. A positive timeout can hide a rename. Follow [NFS directory delegation](https://www.rfc-editor.org/rfc/rfc8881.html#section-10.9) and [AFS callbacks](https://www.cs.cmu.edu/~satya/docdir/howard-tocs-afs-1988.pdf). Use the optional elapsed clock, existing grant slot, ordered return and restart barrier. A directory grant protects a bounded working set on one connection. Recall on every logical mutation. Tracking exact dependencies across ancestor moves adds complexity. The existing global change counter covers these edits. An unrelated writer can suppress hits.

Wrap only lookup, handle-free getattr, read-only open without truncation, directory open/read and close. Each exchange surrenders the current grant. A successful wrapped operation may renew authority with the current generation. Never nest envelopes. Start the deadline before exchange. Expiry and clock failure force validation. A new directory grant reauthorizes observations only at the same generation. A file grant never authorizes directory hits. A directory grant covers matching read-only opens only under [SWEEP-001](sweep.md). A failed optional grant cannot conceal an acquired handle or reference.

Only root and this session's successful lookups can anchor attributes, children and parents. A local positive lookup borrows a retained reference and owes one local credit. Consume credits before forwarding remaining forget counts. The [component cache](latency.md) keeps two generations of names and anchors. Attribute and open generations each retain up to 512 entries. Credits can outlive both generations while the kernel retains lookups. Give those counters a separate 512 KiB key and value budget, plus hash table overhead. Preserve outstanding credits across eviction, mutation and recall. Fall back to a normal lookup at capacity. Invalidate dependent observations before the final supporting reference can retire. Disconnect drops session references. Wait out an orphaned directory grant before binding a fresh inode, including a directory's parent pin. Otherwise a surviving reader could still have the prior binding within its unexpired grant. A lost reply fences the connection and releases resources on disconnect.

Cache an absent child only when the coordinator resolves a valid component under a live directory and the selected view explicitly returns no entry. The ordinary missing fault can also describe a backing-store failure. It has neither a namespace proof nor a grant epoch. Using a whole directory listing would require tracking completeness across pages and would add exchanges for independent name probes. Instead the ordered browse envelope can carry a dedicated absent-child outcome when the coordinator grants protection under the same lock. Protocol 7 requires both ends to understand this outcome. A denied grant returns the ordinary missing fault, and a late reply gives the caller the same fault without recording the observation. The client consumes the dedicated outcome before returning to the mount. Audit records an executed missing lookup and its normal delivery outcome.

Store absence in the same bounded generations as the names that exist, indexed by parent inode and exact component. Root is permanent. Other parents require a live lookup anchor. An absence carries the parent's existing lifetime stamp, advances no reference or credit counters and does not affect the kernel timeout. Same-epoch renewal may reuse an observation if the parent remains anchored. Across epochs, disconnect or an unusable clock, the existing grant and cache machinery prevent a hit. A lookup repeated inside a valid grant uses the existing expected O(component bytes) probe and saves one request and response. The entry shares the existing capacity and raw-name bound. Measure separately from benefits from positive names and local filesystem caching.

A paused object store can strand the periodic publisher in a remote timeout while it holds the operation lock. This races a multi-step crash test against the client deadline. For the automated journal test, reject publication immediately at a disposable loopback relay after the baseline sync and observe a refused PUT before killing the server. Verify the last published version independently before replay. A separate two-host experiment suspends the store completely. Neither experiment changes production timeouts.

[Directory attribute batching](https://www.rfc-editor.org/rfc/rfc8881.html#section-18.23) avoids repeated index reads. Pack facts into the coordinator cursor and seed lookup metadata for current pages including their parent. Keep wire rows narrow. FUSE consumes names, kinds and hints here. Speculative binding would need [additional lookup accounting](https://github.com/torvalds/linux/blob/master/fs/fuse/readdir.c). A first positive lookup still binds on the server.

Use [concurrent S3 range reads](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html) for independent spans. Coalesce contiguous demand and avoid overlapping speculation. Preserve cheap local leaves and single reads. Verify identities and complete bodies, release cache locks during I/O and drain started work on error.

Space per client is O(W) names, attributes and counters for fixed window W. Expected hash probe cost is O(name bytes), page packing and invalidation O(W) plus name bytes. Barriers inspect O(S) sessions. Reading B bytes over N chunks costs O(B + N) plus transport latency with up to four independent GETs per wave across cold batches on one store through body completion. Retain sequential growth for repeatedly adjacent reads. Store implementations can use the sequential default. S3 coalesces adjacent misses up to 1 MiB. Verified leaves survive until assembly completes, requiring O(B + N) transient memory plus partially covered end chunks. Sorting M uncached spans costs O(M log M).

A single forward-only batch is easily displaced by a second reader and misses every earlier neighbor during reverse traversal. Use eight aligned 256 KiB windows for small files with the existing per-store payload budget. Range lookup costs O(number of windows). A small demand can populate a window. A larger demand fully covered by that same revision can reuse the bytes without an extra GET. Verify the requested span's length and digest before a hit becomes visible. A larger miss fetches only its demand except for established chunk scans. Mixed scans and reverse access exercise this behavior independently of path names and file types.

## Ordering and evidence

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Granted | Create, remove, rename, chmod, truncate or write | Recall and recheck all barriers before admission | BROWSE-001 |
| Recalling | Disconnect, suspension, waiting writer | Protect through expiry, prevent renewal, observe restart grace | BROWSE-001 |
| Cached | Expiry, recall, mutation or file grant | Revalidate or fail | BROWSE-002 |
| Confirmed absent child | Repeated lookup while its parent and grant remain valid | Return the missing fault locally without a credit | BROWSE-004 |
| Confirmed absent child | Create or rename into place, parent replacement or forget followed by a fresh anchor | Require a new lookup unless the observed parent lifetime and epoch still match | BROWSE-004 |
| Missing lookup | Invalid child, storage fault, absent or late grant, recall, clock failure or disconnect | Use the ordinary outcome and perform the next required exchange | BROWSE-004 |
| Local positive lookup | Forget, eviction, disconnect | Settle references without early retirement | BROWSE-002 |
| Exchanging | Invalid nesting, bad response or loss | Reject invalid operations and fence uncertain replies | BROWSE-003 |
| Old handle | Listing after replacement | Snapshot remains private to that handle | PACK-001 |
| Fetching | Reorder, corrupt data or failure | Drain outstanding work and discard partial output | FETCH-001 |
| Interleaved scans | Switch streams, read in reverse or cross a window | Reuse only fully covered immutable bytes within budget | FETCH-002 |

## Adversarial review

Repeated name probes may span different parents and concurrent connections. The same component under a different inode or connection has no authority from the first miss. A final forget invalidates the original lifetime even if another session kept the inode binding alive and a new lookup sees the same number. Expiry or recall can prompt a new grant, but a create, recreation or rename changes the epoch before the next authorized observation. A spoofed standalone absence, absence for a different operation, or malformed reply is rejected. Inject a store-side NotFound to distinguish an inaccessible index entry from a genuinely absent child. Verify that misses never allocate a lookup reference and that delivering a confirmed miss does not record a successful lookup in the audit stream.
