# Movie representation identity

A mounted source exposes one pinned representation. Its file name, size, range
URL, and expected ETag all come from the same catalog selection. A new mount
can load a new catalog. Opening or reading the mounted file keeps the existing
selection.

| Catalog or response | Required outcome | Check |
| --- | --- | --- |
| A legacy catalog omits `selectedID`, or a catalog selects `stream.mp4` | Use the unique canonical original. | `catalogAndRangeValidation` |
| A catalog selects `proxy.mp4` or `proxy-small.mp4` | Use the unique canonical selected proxy with its own positive size and lowercase 64-digit SHA-256. Its SHA must differ from the original and its `sourceSha` must equal the original's SHA. | `representationSelection` |
| The original is missing, ambiguous, or invalid, or an explicit selection is unknown, malformed, ambiguous, or has the wrong lineage | Fail the catalog request. | `representationSelection` |
| A proxy range response has a stale ETag or corrupt bytes | Reject the range. Existing byte-range, length, and digest checks apply to both representations. | `representationSelection`, `catalogAndRangeValidation`, retry checks |
| A caller constructs an original movie directly using the existing initializer | Only the canonical original ID and name may drive a read. | `representationSelection`, retry checks |
| A selected proxy includes a positive, finite `durationSeconds` and one 1 MiB pair represents at least two seconds at the average file rate | Opted-in playback skips the startup reservoir and limits speculative lead, including when probing the opening or seeking. Round three seconds of average bytes up to whole pairs, with a floor of one pair and the existing lead ceiling. Demanded bytes keep the same scheduling and validation. | `proxySpeculationPolicy`, `proxySpeculationEgress` |
| A proxy estimate is absent, invalid, or faster than the cutoff, or the original is selected | Keep the existing read policy. | `proxySpeculationPolicy`, `representationSelection` |

An item has the canonical identity when both its `id` and `name` equal the
same value from `stream.mp4`, `proxy.mp4`, or `proxy-small.mp4`. A second item
claiming the selected identity through either field makes that selection ambiguous. Every
catalog requires a unique original with positive size and lowercase 64-digit
SHA-256. A legacy catalog may include a proxy without a lineage field because
its selection is the original.

Run `just eval fskit reads` and `just eval fskit retry`.
