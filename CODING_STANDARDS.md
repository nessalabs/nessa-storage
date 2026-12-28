# Coding standards

## Change size and gates

A small change corrects behavior in one owner without changing a contract, dependency, transition, failure path, limit, test infrastructure or security boundary. Name the cause, add a regression check and get fresh review. Treat other changes and uncertain cases as full changes.

For a full change, identify affected entry points, rules, transitions, costs and failure cases before coding. Write the feature plan and have a fresh reviewer challenge it against user intent. Resolve counterexamples before implementation.

For a design decision, start with the simplest approach that might work. Check it against prior work, the required behavior and a concrete failure or measurement. If extra machinery is necessary, record the simpler option, the case it cannot handle and why the chosen design handles it. A few sentences in the owning feature plan are enough. Ask a fresh reviewer to look for parts that can be removed without weakening the guarantee.

## Ownership and dependencies

Organize by capability, then responsibility. Extend the owner in the [module map](docs/ARCHITECTURE.md). Each decision has one implementation. For example, the launcher forwards a key to Rust and cannot define a second filename grammar.

- The domain owns immutable values, range arithmetic and validation. Keep fields private. Use validated constructors. Changes yield new values. Exclude filesystem, network, serialization, OS, environment, clocks and runtime code.
- Application code coordinates work through narrow caller-owned ports. It owns concurrency and cancellation. Types describe storage operations independently of an SDK.
- Infrastructure converts provider and OS values at the boundary. Adapters may call inward. They may not reach sideways into another adapter. Composition selects implementations.
- Keep the domain dependency-free. Update the [layer check](scripts/check-architecture.py), module map and tests together for graph changes. The guard detects declared edges and common forbidden imports. Review indirect effect paths too.
- State expected time, working space and retained space for nontrivial algorithms in the feature plan. Use explicit units. Distinguish cache payload from active buffers and OS caching.

## Swift boundaries

The desktop app coordinates a mount. Rust owns object identity, range and filename rules. Keep presentation out of both the mount domain and the use cases.

| Swift target | Owns | Dependencies |
| --- | --- | --- |
| `NessaStorageDomain` | Values, typed events, state transitions and decisions | Swift standard library |
| `NessaStorageApplication` | Session orchestration and effect protocols | Domain and platform-neutral Foundation types |
| `NessaStorage` | Composition, platform adapters, presentation and SwiftUI | The inner targets and system frameworks |

Use typed outcomes in the inner targets. Translate them to text, colors, icons and control visibility in presentation. A view forwards intent and renders state. It must not decide whether a mounted process can be retired or a quit request may complete. Keep process launch, mount observation, filesystem changes, timers and Finder calls in adapters.

Test the domain directly, then the use cases through fake effects, including refusal and interrupted cleanup. Run `just test swift` for the import and package checks plus the native test suite. Linux provides a platform-independent check of the inner targets. Verify packaging and UI integration on macOS.

## External effects

Use typed constructor or factory injection. Each caller takes only the capabilities it needs. Put the SDK, filesystem, mount driver, time, process control, OS state, Finder and UI lifecycle effects behind replaceable boundaries. Startup arguments and environment configuration belong at the process boundary. Avoid mutable global clients, service locators and hidden test modes.

Run real use cases against substitutes that record calls and can fail. Include a refusal path that proves the next effect did not run. Offline checks must work without credentials, network access, a mounted filesystem or a launched app after dependency setup. Test real adapters separately. Fixtures live beside their owner and clean up only what they create.

## Ordering and failure

Describe races, retries, cancellation, cleanup and lost replies in a state/event/outcome table. Link each meaningful row to a test. Record who owns pending work, what releases waiters, what survives cancellation and how a later request recovers. Release the cache lock before storage I/O. Bound remote operations through the end of the response body.

Branch on typed outcomes and error kinds. Preserve causes without logging secrets. Keep data on stdout, diagnostics on stderr and a failing exit status on error. Validate status, identity, range and byte count before accepting remote data. Treat validators as opaque. Include source version and authorization scope in cache identity if a cache is ever shared across readers.

This prototype relies on the object store for access control. A future service that decides who may perform an action must use an injected Cedar policy boundary with tests for denial and revocation. Keep protocol validation separate from authorization.

## Rules and evidence

A feature starts in `design/features/<area>/<feature>.md`. Give it user intent, requirements, a plan and adversarial review. Keep stable IDs. Write a single falsifiable claim per rule and list required scenarios on the following line. Follow the [read example](design/features/storage/reads.md).

| Claim | Evidence |
| --- | --- |
| Caller-visible behavior | `Required scenarios: busy, retry` for a rule such as `OPEN-001` maps to `spec_open_001_busy` and `spec_open_001_retry` |
| A property of pure computation or parsing | A `[property]` rule maps to a `prop_open_002` test over enumerated or generated values. Document the bounds. |
| Ordering across multiple participants | Exercise transitions and adverse orderings. For a formal `[model]` rule, bind a state invariant and a negative control, then exercise the implementation. |
| An inductive safety claim | Use a `[provable]` rule only with a Kani harness, branch reachability checks and verified proof receipts. |

Current automated evidence covers Rust behavior and property tests. Extend the evidence runner and CI before introducing model or proof tags. Keep kernel, emulator, media decoder and native launcher checks distinct from mock evidence.

Run `just test unit` while editing. Generate release evidence from a clean revision with `just test spec`. Use fresh receipts bound to that revision. Missing, skipped, failed or retried cases cannot satisfy a rule. Keep a negative control showing that removing a required scenario fails verification. Run the same recipes in CI that contributors run locally.

## Source conventions

Use product vocabulary. Group imports by module at the top of the file. Use short type names and let rustfmt wrap imports. Keep documentation required by public APIs or tools, directives and attribution. Put design rationale with the feature. Avoid new prose comments in code and tests. Keep one current contract across code, examples and fixtures. Avoid compatibility aliases and unrelated version changes.

## Dependency review

Prefer existing primitives and standard libraries. Require evidence that new dependencies have active maintainers, a published release history, established users and a way to report security issues. Review the owner, license, features, platform support, release provenance, transitive graph and advisories. A download count or a clean scan alone is insufficient.

Commit Cargo.lock and build with `--locked`. Inspect `cargo tree` on both target platforms. Run `cargo audit --deny warnings` against a fresh RustSec database. Resolve findings at their source. Track upstream ownership changes, including packages looking for a maintainer. Pin CI actions to commits, images to digests and fetched tooling to verified checksums or exact revisions. Keep development tooling outside the runtime.

## Public repository hygiene

Use synthetic examples and disposable local test credentials. Keep emulator ports on loopback. Inspect staged paths, modes and content before publishing. Exclude tokens, real object keys, private paths, user media, service state, build output, caches, internal links and unrelated source. Treat CI logs as public. Give workflows the least privilege required.

## Review and completion

Review ownership first. Ask who already owns each decision, limit, effect and lifecycle. Remove duplicated answers. Then review the exact diff for typed failures, resource cleanup, concurrency, input validation, accessibility, credentials and test coverage. For UI changes check actual interactions on the intended platform and record missing device coverage. Repeat affected checks after fixes.

Update the module map, example commands, tests, spec scenarios and affected state diagrams together. Record the full source commit reviewed in each affected state page’s `sourceRevision`. Leave unrelated pages untouched. If a page needs no change, explain why in the handoff. Report the commands run, actual outcomes, remaining risks and any proposed behavior still outside the implementation.
