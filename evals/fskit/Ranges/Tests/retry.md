# Pinned range retry

A movie block can make at most two requests. Each request has a 40-second
inactivity timeout and a 45-second resource timeout. A single cancellable
250-millisecond delay separates attempts. A retry uses the same request,
including its byte range, SHA, and authentication, and starts with an empty
response buffer.

| Event | Outcome | Mock check |
| --- | --- | --- |
| An eligible transport error interrupts a partial reply | Discard the incomplete bytes and retry the entire pinned range | replaysPinnedRange |
| HTTP 502, 503, or 504 | Retry once and return the second outcome | retriesGatewayFailures, exhaustsAttempts |
| Other HTTP status, wrong version, missing or invalid checksum, complete short body, or oversized body | Return the original error immediately | rejectsInvalidResponses |
| Transient failure when fetching the catalog | Return the error after one attempt | doesNotRetryCatalog |
| The caller cancels before the request, during it, or during backoff | Stop the URLSession task if active and prevent a new attempt | cancelsBeforeTransfer, cancelsActiveTransfer, cancelsBackoff |
| A two-block reply has matching full and first-block digests | Deliver the exact first block once while the tail is held, then return the complete verified range | deliversVerifiedPrefixBeforeTail |
| A transient loss follows delivery of a verified prefix | Retry the pinned range and verify the new response. Deliver the prefix once for the read, with delivery available again on the next read | deliversVerifiedPrefixOnceAcrossRetry |
| The first block matches its digest but the tail is corrupt | Deliver the verified first block and reject the complete range | rejectsCorruptTailAfterPrefix |
| A prefix digest mismatches or is malformed, the ETag is stale, or the full digest is malformed or missing | Withhold the prefix | withholdsUnverifiedPrefix |
| A reply omits the optional first-block digest | Verify the complete range without invoking the prefix callback | verifiesFullRangeWithoutPrefixDigest |

Transient transport errors are the URL loading system's timeout, lost
connection, inability to connect to the host, and lack of an internet
connection. Retry holds its logical slots through both attempts and can transfer the entire pair twice. A successful block still requires the expected status,
range, ETag, encoding, declared length, and actual length. After those checks,
the lowercase SHA-256 in the 206 response's `X-Lab-SHA256` header must match
the exact bytes received. When present on a two-block reply,
`X-Lab-Prefix-SHA256` covers the first `RangeModel.blockSize` bytes of the
requested range. The full digest remains mandatory.

Run `just eval fskit retry` from the repository root or standalone lab.
