# Reading one immutable object

## User intent

An application can seek in a cloud object without making a local copy. Contributors can exercise the same workflow with deterministic substitutes, through a local S3 emulator, or through the real filesystem. One command should identify uncovered requirements.

## Requirements

- **READ-001** [property]: Clipping a read to the object length preserves exactly the available prefix, including empty ranges and overflow.
- **READ-002**: One reader reuses a block for overlapping reads and respects the retained payload budget.
  Required scenarios: shared-miss, eviction, failed-retry, disjoint-progress, zero-budget, source-panic
- **READ-003**: The S3 adapter rejects a changed object or a response inconsistent with the requested range and reports a timeout for a stalled request.
  Required scenarios: changed-version, malformed-range, timed-out, short-body
- **READ-004**: A caller can run the command workflow with a substitute source, clock, output and mount driver.
  Required scenarios: read-output, probe-reuse, mount-request, open-failure
- **READ-005**: A mount exposes a single read-only file and rejects invalid mount targets before creating a session.
  Required scenarios: target-rejected, sparse-seek, upstream-failure, read-only
- **READ-006**: Object naming and mount filenames have a single validation owner.
  Required scenarios: literal-key, unsafe-name, unicode-limit

## Plan

Keep the CLI contract and the range cache. Move range arithmetic and object identity into an I/O-free domain. Put the concurrent reader and its source port in the application layer. Inject the AWS transport, filesystem effects, clock, mount lifecycle and output at their owners. The macOS controller takes a platform effects interface and delegates object validation to Rust. Add an offline spec run that consumes fresh test evidence and a separate live adapter suite. Require the same commands in CI. Real devices and services are integration checks.

The clipping property enumerates 0 through 32 and the last 33 representable values of size, offset and length against a wider integer reference. Range clipping is O(1) time and space. Reading n bytes across b blocks costs O(n + b + evictions) expected time with indexed lookups. Output uses O(n) space in addition to retained and in-flight payloads. Name validation takes O(key length) time and space.

| State | Event | Result | Evidence |
| --- | --- | --- | --- |
| Absent | First read | Claim missing blocks and fetch outside the cache lock | READ-002 shared-miss |
| Pending | Overlapping read | Wait for the same result | READ-002 shared-miss |
| Pending | Failure | Wake waiters with the error and allow a later retry | READ-002 failed-retry |
| Pending | Source panics | Signal failure to waiters before resuming the panic on the leader | READ-002 source-panic |
| Resident | Budget pressure | Release the least recently used block | READ-002 eviction |
| Open | Version changes | Reject the next mismatched fetch | READ-003 changed-version |
| Opening | Invalid target | Refuse the session | READ-005 target-rejected |

## Verification workflow

- Run `just test spec` with fresh Nextest output in an empty evidence directory and the pinned spec-test verifier. Reject missing, skipped, stale, failing or duplicated scenario evidence. Run a negative control against a required scenario. Unit and spec suites use substitutes and require neither credentials nor running services after dependency setup.
- Use `just up`, `just down` and `just test integration` for a loopback-only Floci lifecycle. Check readiness, cleanup, duplicate startup and unrelated containers. Keep development storage separate. Each integration test owns its disposable instance. Use a pinned image and fake credentials. Reuse the existing kernel and media tests. Run the same recipes in CI. Keep the contributor entry point and the standards it links consistent with the recipes.
- On macOS run the launcher with fake process, filesystem, mount observation, clock, timer, Finder and quit effects. Exercise startup failure, unavailable mount observations, mount success and busy unmount. Keep actual mounting a separate platform check.

## Adversarial review

With a zero budget, in-flight data may serve concurrent waiters while resident bytes remain zero. Check that a blocked fetch allows disjoint work when another source slot is available. Require sources to finish and test the S3 deadline with a body stalled after GET headers arrive. Check HTTP 412, changed validators, status 200, inconsistent ranges and short bodies without a live endpoint. Reject missing, non-directory, nonempty and symlink targets before starting a session. Keep literal keys separate from mount-only filename restrictions. Count a live kernel test separately from offline substitutes.
