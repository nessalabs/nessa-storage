# S3 endpoint addressing

## User intent

A mount or writable project uses the S3 credentials and endpoint supplied at startup. The same destination settings drive the provider probe.

## Requirements

- **ADDR-001**: At the normalized Railway origin `https://t3.storageapi.dev/`, SDK requests place the bucket in the HTTPS host and sign with `auto` when no region was configured.
  Required scenarios: railway
- **ADDR-002**: A Railway bucket that cannot form a single DNS-compatible S3 host label fails locally before any request.
  Required scenarios: invalid-bucket
- **ADDR-003**: At official R2 account origins, SDK requests place the bucket in the path and sign with `auto` when no region was configured.
  Required scenarios: r2
- **ADDR-004**: Other endpoint overrides use path-style addressing and retain `us-east-1` as the default signing region.
  Required scenarios: custom
- **ADDR-005**: Native AWS endpoint resolution and explicit signing regions remain configurable by `AWS_REGION`.
  Required scenarios: aws, explicit-region
- **ADDR-006**: Endpoint overrides refuse the SDK's S3 Express bucket and access-point suffixes before sending a request.
  Required scenarios: s3-express

## Plan

Select addressing from the validated, normalized endpoint when building the SDK client. Recognize the exact Railway HTTPS origin and bare R2 account origins, including the EU and FedRAMP jurisdiction endpoints. The provider probe shares this origin classification and checks the stricter raw origin format it requires. Existing custom URLs may specify endpoint prefixes and continue to use those prefixes. Keep endpoint validation and the persisted journal namespace based on the same normalized URL.

Keep provider-probe consent and destination restrictions in the probe and reuse the adapter's client configuration for the actual requests. Offline SDK connector fixtures check signed HEAD and range GET requests for mounted objects, plus LIST and conditional write-claim PUT requests for projects.

| State | Event | Outcome | Evidence |
| --- | --- | --- | --- |
| Configured | Open an object, project or fork on Railway with an incompatible name | Reject before constructing the transport | ADDR-002 invalid-bucket |
| Configured | Open an endpoint override with an S3 Express name | Reject the unsupported signing mode before constructing the transport | ADDR-006 s3-express |
| Configured | Open an object, list a project or claim its write namespace with a valid bucket | Sign for the selected provider and send to the configured destination | ADDR-001 railway, ADDR-003 r2, ADDR-004 custom, ADDR-005 aws and explicit-region |

URL parsing takes O(E) time and O(E) retained space for an endpoint of E bytes. Railway bucket validation takes O(B) time and O(1) auxiliary space for a bucket of B bytes, with B bounded at 63 before any scan. Construction makes no network requests. Existing retry behavior applies to each operation.

## Adversarial review

Enabling virtual-hosted addressing alone can silently produce a path-style request when the SDK encounters a bucket it cannot place in the host. Check the Railway bucket before opening the transport. Check noncanonical Railway hosts and endpoints with path prefixes, malformed R2 account hosts and a dotted bucket on R2. Canonical aliases resolve the same way so the URL used for routing stays aligned with journal identity.

The SDK selects S3 Express signing and endpoint rules for names ending in `--x-s3` or `--xa-s3`, including when a custom endpoint is configured. Refuse those names when an endpoint override is set. Native AWS retains its SDK rules.
