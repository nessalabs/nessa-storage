# Scoped coordinators and selective search

## Intent

An operator can provision unrelated tenants with overlapping project names. Each session sees a single project. Explain which operation ran without exposing content. Search large and small files from a single live view while avoiding unnecessary object reads. Keep unmodified Git working.

## Requirements

- **SCOPE-001**: A trusted host derives one unambiguous project and fork location from validated scope and private state before serving clients.
  Required scenarios: separation, invalid, fork, private, reuse
- **TRACE-001**: The scoped coordinator assigns a unique ID to each decoded operation and reports redacted direct commands, mutations and failures through a bounded sink.
  Required scenarios: distinct, direct, mount, failure, redaction, volume
- **PLAN-001**: Selective verification validates demanded spans without speculative read-ahead and preserves dense read behavior. MERGE-001 bounds interior gaps between selected demands.
  Required scenarios: sparse, dense, cached, invalid
- **LEAVES-001**: Chunk search only excludes impossible start positions and validates every surviving range in the selected view.
  Required scenarios: interior, crossing, replacement, corruption, budget
- **SLICE-001**: A bit-sliced gram index can reject a content candidate only with complete evidence for that content and query.
  Required scenarios: sparse, dense, binary, eviction, collision
- **PARENT-001**: An exact child lookup may skip repeated ancestor checks only under a directory established in the current view.
  Required scenarios: depth, change, missing

## Plan

Reuse kernel peer credentials, a single private socket and the journal binding. A trusted operator provisions opaque tenant and project IDs, optional named fork at a pinned base, an S3 root and a private state directory. Never infer authority from a client path, request ID or cache hit. Use dedicated unprivileged OS accounts, isolated workers and externally scoped credentials. Clients cannot select another tenant on a session. Bind object prefix, fork, journal, index, socket and audit context before serving. Reject unsafe placement. Per-user authorization and revocation require a later Cedar boundary. See [tenant isolation](https://turbopuffer.com/docs/security). O(root and identifier length).

Instrument decoded direct and filesystem requests at the scoped session boundary with a server-generated random namespace plus monotonic IDs checked for exhaustion. Use replaceable source and structured sink. Include tenant, project, fork and session, operation kind, duration and outcome. Never emit raw paths, queries, payloads, keys, secrets or free-form errors. Allocate IDs even for routine mount traffic. By default omit successful routine lookups, reads, handle maintenance and read-only opens from the log. Still emit failure outcomes. Allow full mount tracing for diagnosis. Keep mutation, direct command, publication and lock events. Use best-effort delivery. Start and finish records can drop independently on overflow, sink failure or shutdown. Report losses on the next successful emission. Keep stdout and mutation semantics. A correlation ID grants no authority or idempotency. Bounded work and state per call apart from the sink.

[Object request costs](https://www.vldb.org/pvldb/vol16/p2769-durner.pdf) favor large reads at high density. An isolated tiny candidate can otherwise fetch 256 KiB. Select exact reads for a single file or after eight paths without new reads. Check up to eight successors for a leading candidate in a window. Treat density as a hint. Preserve the immutable revision, validator, integrity checks, cache lookups, cancellation and GET limits. Preserve dense streaming. O(spans log spans + demanded bytes) in a bounded batch.

Build bounded summaries over one verified chunk plus up to maximum needle length minus one bytes of right overlap. Bind both adjacent identities. Skip only starts in this chunk. Verify survivors exactly including crossings. Recheck pending bytes and layout. Keep whole-file fallback and group adjacent reads. O(chunks + verified bytes + query) plus bounded probes per chunk. No new journal writes.

Use [bit-sliced signatures](https://arxiv.org/abs/1905.09624) over byte trigrams with rare postings or sparse rows and dense bitmaps. Probe selective rows first. A collision only adds a candidate. Without a complete matching slot, use existing verification. Derive evidence while reading, never fetch solely for this index. Bound probes, slots and bytes. No stale mappings to paths. Build O(bytes), query O(bounded probes times indexed machine words + paths + candidate work). Never truncate results on overflow.

Git traverses working files. Verify a parent once under one view before probing its child. Keep dot operations, permissions, inode lifetimes and zero live TTLs. After a point lookup establishes the parent in this view, a child miss takes one index probe. Listing alone does not establish that proof. Hashing still costs O(path length).

## Ordering and evidence

| State | Event | Outcome | Check |
| --- | --- | --- | --- |
| Provisioning | Foreign or invalid scope or state | Refuse without crossing projects | SCOPE-001 |
| Scoped session | Concurrent call, failure or disconnect | Independent correlation without replay | TRACE-001 |
| Verification | Neighbor cached or bad bytes | Check span or propagate failure | PLAN-001 |
| Chunk summary | Edit, bad boundary or failed read | No stale negative or partial summary | LEAVES-001 |
| Inverted row | Eviction, alias or incomplete build | Confirm identity or verify bytes | SLICE-001 |
| Lookup | Replacement or removal | Revalidate current view | PARENT-001 |

## Adversarial review

Measure object bytes, requests and cache coverage separately. Compare complete path sets with native bytes on a real tree and multi-chunk binary data. Exercise two machines and distinct security principals with identical project names. Test misplaced journals and indexes, peer edits, delayed publication and restart. Emulator checks cannot establish live provider IAM or physical disk survival.
