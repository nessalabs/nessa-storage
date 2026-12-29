# Grouped search exclusions

## Intent

After an ordinary search has verified a range of files, a later literal can skip the range as one unit, including payload reads, entry traversal and individual filter checks.

## Requirements

- **ROLLUP-001**: A completed immutable scan window can exclude a new literal before scanning its entries.
  Required scenarios: novel, mixed, indexed
- **ROLLUP-002**: Group evidence can exclude only the exact window covered by complete retained evidence.
  Required scenarios: changes, scopes, cancellation, saturation, eviction, slot-reuse
- **ROLLUP-003** [property]: A group signature never excludes a literal present in a complete file represented by that signature.

## Plan

Use the existing ordered visible-entry scan windows as groups. A group filter sits above the existing content filters. Keep only negative decisions. Bind each filter to the exact weak identities of the immutable index, base and projection, plus the range's starting cursor and scope. Keep the next cursor or record exhaustion after the complete scan window succeeds. Test the group before scanning metadata. On a miss or possible hit, traverse the same view normally. Explicit files still use the verified content path. Multiple windows and explicit scopes keep their existing order and overlap handling.

A scan can capture membership from the existing bit-sliced trigram index after ordinary path and content validation. Retain a sparse bitmap of occupied slot positions and the oldest and newest member generations. A query uses one frozen index bitmap for the whole search. It can exclude a group only if the query captured the same index, contains the entire membership generation interval, and shares no candidates with that group. FIFO reuse makes the generation interval sufficient to reject a stale or torn membership. A complete membership built from ingestion or restored signatures needs no body reads.

On a cold scan, build a Bloom filter of five-byte grams while reading verified bytes. Roll the gram across reads of one file and reset at file boundaries. A missing gram proves exclusion. Use the same gram hash as the per-file Bloom filter. Choose a power-of-two filter between 2 KiB and 256 KiB based on the window's stated payload size. Size-dependent per-file summaries cannot be combined directly. Publish the Bloom filter only after every file is fully represented and the scan window completes. Whole-file reads can contribute regardless of the training query's matches. Repeated content can share the original verified bytes. Short needles can still use group membership if they have trigrams. A short needle without trigrams uses the ordinary scan.

Train at most one group at a time per coordinator. Groups contain eight or more files in a window of at most 256 visible entries. Stop training the Bloom filter at 8 MiB of admitted file sizes or 50 percent occupied bits. Retain up to 128 groups in FIFO order for one weak view. For B bytes and W filter words, Bloom training adds O(B + W) time and O(W) space. Membership construction takes O(F + S) time for F files and S fixed-capacity slot bitmap words. It uses O(F + S) temporary memory. After one query bitmap is prepared by the existing trigram index, a lookup takes expected O(cursor bytes + K + M) time for K sampled five-byte grams and M retained membership words. The Bloom filter can resolve a window with zero per-file probes and without preparing a query bitmap. Total retained filter payload is at most 32 MiB plus up to 512 KiB of sparse membership entries on a 64-bit host, bounded cursor and scope strings, and cache container overhead. These bounds are independent of project size. Cache replacement does not retain the snapshot's trees.

## Ordering and checks

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Retained group | New literal with a missing gram | Advance past the group without scanning entries | ROLLUP-001 |
| Retained group | Positive or uncertain evidence | Continue to ordinary content verification | ROLLUP-001 |
| View changes | Edit, replacement or different scope | Use only evidence bound to the requested view and range | ROLLUP-002 |
| Training | Cancel, fail, saturate or omit complete bytes | Leave the group absent | ROLLUP-002 |
| Group replaced | Cache eviction | Revisit the affected range normally | ROLLUP-002 |
| Slot membership retained | Query follows slot eviction or predates the recorded membership | Fall back to ordinary inspection unless an independent Bloom filter excludes the range. Refresh a membership after observing eviction | ROLLUP-002 |
| File streamed | Split gram at a read boundary or combine several files | Every present literal remains possible | ROLLUP-003 |

## Adversarial review

Compare complete ordered match lists with ordinary traversal over warm negative and mixed windows. Count lower-layer work separately from payload reads. Exercise shorter literals, range boundaries, an overlapping scope, an edit and a request cancelled after partial verification. Enumerate every split and every valid substring in three fixtures of 5 to 12 bytes and compare the signature to direct byte matching.
