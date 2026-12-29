# FUSE kernel request profiling

Developers comparing Nessa Storage and local filesystems need the elapsed time and
operation mix of the requests that reach the Linux FUSE driver. Summarize a
saved trace without privileges, production instrumentation or request-level
output.

| Rule | Required offline scenario |
| --- | --- |
| FUSE-PROFILE-001. Each complete request contributes once to its numeric opcode, using the connection and unique ID together. | Interleaved connections reuse a unique ID. Check counts, exact totals, errors and elapsed bucket ranks. |
| FUSE-PROFILE-002. A capture with lost, malformed, repeated or incomplete events yields no JSON. | Check overwritten or truncated traces, duplicate events before and after completion, orphaned halves, and backward timestamps. |
| FUSE-PROFILE-003. Parsing uses bounded memory and reports only opcode aggregates. | Enforce the request limit and input record length. Check that neither report nor diagnostics expose trace text. |

Run the scenarios with `just test fuse-profile`. The release spec runner checks
Rust product behavior. This developer tool has an independent offline recipe and
changes no product state.

## Plan

Use only the FUSE send and end events in one raw tracefs snapshot. Require the
snapshot's entry counts to agree with the events parsed. The kernel clock must
be synchronized across CPUs. A capture starts with the connection idle and
ends after the sampled workload drains its requests.

| Event | Parser state and outcome |
| --- | --- |
| Send | Reserve the request key and remember the opcode and timestamp. |
| End after send | Check the interval and add one sample. Keep the key reserved through EOF. |
| Duplicate, end without send or backward interval | Abort the capture without publishing JSON. |
| EOF | Publish only after validating the snapshot counters and all pairs. |

Discarding completed keys would lower memory use but would count a duplicated
pair twice. Keep a fixed maximum number of request keys per capture and fail on
capacity exhaustion. Bound line length and the number of opcode histograms as
well. For `n` trace records, parsing takes expected O(n) time and uses O(k + 64o)
space for at most the fixed request limit `k` and opcode limit `o`. Track
timestamps and totals in integer nanoseconds and use 64 fixed buckets for
percentile upper bounds.

The review checked the parser plan against the captured Linux event fields and
the largest measured case of 270,929 paired requests. The request ceiling leaves
room for that workload. A duplicate after completion and a trace whose buffer
overwrote events are explicit negative cases.
