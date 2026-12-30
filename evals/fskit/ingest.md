# Fixed media ingestion

Run `just ingest fskit SOURCE RECEIPT OUTPUT` before starting the regional
server. From the lab directory, the equivalent command is
`python3 -B ingest.py --source native --receipt lineage.json --output ingest-data`.
The encoder must supply the decoded comparison receipt when generating
the fixtures. Ingestion rejects duplicate fields in receipts and published
metadata. It binds the receipt to the digests of all tracks in its profile,
checks all reported comparison scores and sample counts, runs ffprobe
once per copied track with a 120-second timeout and makes one sequential pass over each input for
its whole-file and range fingerprints. It requires Python 3.9 or later and ffprobe.

## Inputs

Supply a read-only source directory with exactly the MP4s required by the
trusted encoder receipt's `profile` field.

| Profile | Required tracks |
| --- | --- |
| `preview` | `stream.mp4` (1280 × 720, 24-frame GOP) and `proxy-small.mp4` (640 × 360, six-frame GOP) |
| `comparison` | The preview tracks and `proxy.mp4` (960 × 540, 24-frame GOP) |

Use `preview` for editing and playback. Use `comparison` explicitly for the
three-track fixture. Missing and extra MP4s and unknown profiles fail
ingestion. The output directory must be separate from the inputs. Create its
parent first. Run with a private umask. Allow scratch space for one copy of
the largest track.

The receipt's `original` is the lowercase SHA-256 of the source. Its
`proxies` object has one entry for each proxy filename, containing `sha`
(the proxy's own digest) and `ssim`.
The latter contains `frames` (2304), `minimum` and `mean` comparing each
decoded frame with its resized parent. The fixed fixture requires
`0.85 ≤ minimum ≤ mean ≤ 1`. Reject stale receipts. A receipt from an
untrusted caller cannot establish lineage. This offline step neither transcodes
media nor contacts an object store.

## Publication and recovery

| Event | State and check |
| --- | --- |
| Prepare a generation | Copy and fingerprint each fixture in a private scratch directory, giving ffprobe the same bytes. Check the copied file sizes against the probe and validate dimensions, frame count, time base, 24 fps PTS grid, expected keyframe cadence and ordered packet extents. The packet, malformed-probe and fixture tests exercise these checks. |
| Validate receipt and build catalog | Match original and derivative digests and require valid decoded comparison results for every proxy in the profile. Store each proxy's parent digest, the existing pause schedule and keyframe coordinates for each representation. Tests exercise both profiles, missing and extra tracks, mixed catalogs, malformed receipts, duplicate digests and stale lineage. |
| Complete a generation | Flush the JSON files and the generation directory, then flush their parent directory before publishing. A failure or interruption in this phase removes the attempted generation and retains the preceding pointer. The missing-proxy, failed-probe and interrupted-probe tests check cleanup. |
| Publish | Atomically replace `current.json` with a pointer to the complete generation, then flush the parent directory. A reader loads that pointer once. Rename consumes this writer's private pointer. If a failure or interruption occurs during publication, cleanup removes the generation only if that private pointer still exists. Successful generations remain available to readers that opened the prior pointer. The failed replacement and interruption tests exercise both sides of the rename. |

Each generation contains `media-plan.json`, `lineage.json`, and one `<filename>.hashes` JSON
record per track. Hash ranges use 512 KiB single blocks and contiguous pairs,
including the final short block. Index coordinates use absolute byte offsets
and zero-based presentation frame numbers. Ingestion leaves media in the
supplied source directory and removes each temporary copy after probing.
The output directory is a trusted local cache. Readers check the exact track list, representation and parent identities
against the generation receipt and use the range
fingerprints from that generation. Keep the output directory writable by
the lab operator only. The remote service receives no write access to it.

An ingestion failure before pointer replacement leaves prior output usable.
If the final directory sync fails, the new pointer is already visible and
durability is unconfirmed. The generation remains in place. Ctrl-C exits
with status 130. Probe errors, timeouts and invalid input exit with status 1.
Run `python3 -B -m unittest test_ingest` for isolated tests using fake probes.


After an interruption, reread `current.json` before retrying. When publication
is unconfirmed, keep both generations until the directory sync and the
identity checks succeed. A forced termination may leave an unreferenced
stage. Retire old directories only after all writers and readers have stopped
and the active generation has been checked. The lab does not run a background
collector.
