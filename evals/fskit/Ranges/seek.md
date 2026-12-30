# Seek handoff

| Rule | Check |
| --- | --- |
| A distant movie read takes the reserved demand slot when available. When all six logical slots are occupied, it can take the next free slot ahead of the queue, even if a nearby read arrives while it waits. A FIFO demand gets the next dispatch before another seek can bypass it. | seekPriority, queuedMovieSeek |
| Replace the old speculation window when the seek arrives. Continue pipelining within the new read while old flights drain. Old flights keep their reservations and serve any live callers. | seekPriority, queuedMovieSeek |
| A new demand group covers up to two adjacent uncached blocks requested by live callers at its first block. The opening plan may authorize the second block for its live caller. | queuedMovieSeek, movieOpening, movieFailedScan |
| A canceled seek detaches without releasing an old flight or taking priority for a canceled demand. Verified blocks and independently verified prefixes follow the same version and cache rules throughout handoff. | canceledWaiters, canceledSpeculation, movieOpeningJoinAndCancellation |
| Continuous movie reads retain verified blocks through the long lead. Draining scheduled work reaches idle without repeating a speculative fetch. | longMovieLead |

The seek check uses gated transfers so slot release order is observable. The long-lead fixture rejects repeated fetches so an unexpected retry fails the check without looping. A scheduling pass considers the bounded lead and six started logical blocks, plus the live waiters for each demand it dispatches.

## Startup reservoir

| Rule | Check |
| --- | --- |
| An opted-in opening continuation can defer a successful read until its contiguous reservoir is fully verified and all its blocks are out of flight. The same scheduler fills the reservoir within the usual cache, range and flight limits. | startupReservoir |
| The deadline includes time spent fetching demanded bytes. Expiry releases a successful read while active transfers keep their reservations. | startupDeadline |
| A failed reservoir transfer or later input releases the optional wait. A demanded error still reaches its caller. | startupFailures, startupSuperseded |
| Canceling during the optional wait detaches the read promptly. It clears the timer and leaves the transfer slots owned by their flights. | startupCancellation |

In the slower pilot the full startup reservoir protected playback but cost about one extra second, even when a faster transfer path had recovered. Permit early release only when the first contiguous 3 MiB of the startup window are complete and verified within 750 ms of the triggering read. This may include the opening pair and does not imply a sustained bandwidth guarantee. Slow, late or incomplete batches retain the larger target or the deadline. Exercise both sides of the boundary with startupReadiness. The existing speculative window can keep filling until new progress supersedes it. This is an experimental media policy, independent of the sparse reader.

Some consumers display frame zero as soon as they extend the initial header probe. If the opted-in player reader has evidence of slow service, a growing read at the beginning can start its single wait there. An unchanged probe, sparse jump or fast startup leaves that path inactive. Check openingProbe. Coalescing should serve a close outstanding gap before delaying it for a second missing block. Shared eligibility applies in the virtual replay and actor.

## Long opening and post-seek probes

| Rule | Check |
| --- | --- |
| On an expanded opening after at least 1.5 seconds of service, allow up to 20 seconds to fill the existing 9 MiB reservoir. No added waiting once the normal readiness test passes. A later demand, cancellation, close, failure or deadline still ends the wait. | slowOpening, startupDeadline, startupCancellation, finalClose |
| For an opted-in movie that has already progressed through 2 MiB of consecutive reads, a distant read of at least 64 KiB can initiate up to one five-block window starting with demand. The old flights still hold their slots. An isolated jump, a tiny probe or a second unrelated jump gets no additional speculative window. | seekRunway, queuedMovieSeek |

The slow-link experiment trades a bounded extra wait before presenting the first frame for more continuous playback. Repeated probes must never extend the deadline. The seek experiment overlaps forward reads the decoder often requests serially. It never issues backward guesses. Compare time to a full smooth second and total payload with the earlier policy.

## Failure and close boundaries

A speculative pair in a fresh seek window is part of the new plan. If it fails while another new pair is held, its failure stays suppressed for that prediction. Draining the second pair cannot redispatch the first. An explicit demand can retry. Check seekFailureSuppression. After the last reader closes, discard the stream's access pattern while retaining verified content and in-flight reservations. A reopened reader issuing an isolated 64 KiB jump gets no speculative seek window. Check reopenAfterPlayback.

The bounded opening is a trade-off for this single-video lab. An injected sequence of simultaneous multi-second holds left the next required range outstanding at both five and ten seconds. A twenty-second maximum applies only after very slow initial service. It still ends on verified coverage and is not a general filesystem read timeout. The user can see that wait. Report time to first frame separately from interruptions. A persistent link below the media bitrate requires a lower-rate representation or more time to buffer than this policy promises.
