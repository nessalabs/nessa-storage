# Working in Nessa Storage

[CODING_STANDARDS.md](CODING_STANDARDS.md) owns the engineering rules. This page points contributors to the applicable sections and commands.

## Before changing a feature

1. Read [change size and gates](CODING_STANDARDS.md#change-size-and-gates) and [ownership](CODING_STANDARDS.md#ownership-and-dependencies).
2. Find the affected layer in the [module map](docs/ARCHITECTURE.md) and the existing rule in [design/features](design/features). Follow the [single-object read](design/features/storage/reads.md), [writable project](design/features/storage/projects.md), [chunk and journal](design/features/storage/chunks.md), [paged index and group commit](design/features/storage/pages.md), [lazy traversal and sparse recovery](design/features/storage/lazy.md), [coordination](design/features/storage/coordination.md), [read delegation](design/features/storage/delegation.md), [metadata, read-ahead and recall](design/features/storage/metadata.md), [directory delegations and range fetching](design/features/storage/browse.md), [concurrent reads and snapshots](design/features/storage/parallel.md), [direct access, forks and page caching](design/features/storage/direct.md), [indexed search, sessions and storage checks](design/features/storage/indexed.md), [live reads and reusable search indexes](design/features/storage/sweep.md), [scoped coordinators and selective search](design/features/storage/scope.md), [metadata validation and search costs](design/features/storage/density.md), [metadata latency and search planning](design/features/storage/latency.md), [resident pages](design/features/storage/resident.md), [ordered handles](design/features/storage/reopen.md), [search groups](design/features/storage/groups.md), [ingestion](design/features/storage/ingestion.md), [range reuse](design/features/storage/ranges.md), [page admission](design/features/storage/admission.md), [persistent search decisions](design/features/storage/persistence.md), [S3 endpoint addressing](design/features/storage/addressing.md) or [Finder launcher](design/features/storage/launcher.md) plan.
3. For a full change, follow [rules and evidence](CODING_STANDARDS.md#rules-and-evidence) and [ordering and failure](CODING_STANDARDS.md#ordering-and-failure) before implementing it. Review [external effects](CODING_STANDARDS.md#external-effects) when adding an adapter.
4. For a dependency, support tool or CI change, read [dependency review](CODING_STANDARDS.md#dependency-review) and [public repository hygiene](CODING_STANDARDS.md#public-repository-hygiene).

## Run the work

Follow the [setup and command reference](README.md#development). Use `just test plan` to inspect the rules, `just test unit` while editing and `just test spec` for clean-revision evidence. The [justfile](justfile) is the command entry point. The [macOS instructions](apps/macos/README.md) cover the desktop build.

## Before handoff

Follow [review and completion](CODING_STANDARDS.md#review-and-completion). Include the revision checked, the scenarios exercised, any real services or devices used, and any remaining gaps. Reconcile the [module map](docs/ARCHITECTURE.md), the [storage design](docs/design.md) and affected [state pages](docs/state/README.md).

## FSKit streaming lab

See the [evaluation plan](design/features/storage/fskit-eval.md) and [suite guide](evals/fskit/README.md). Run `just eval fskit` on an Apple silicon Mac, `just eval fskit portable` on Linux, `just eval fskit jitter` for deterministic deadline checks on the Mac and `just eval fskit replay` for a timed local HTTP profile. Keep live sessions and provisioning data outside the checkout.
