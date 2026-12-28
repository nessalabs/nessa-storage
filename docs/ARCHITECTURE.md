# Storage module map

The CLI composes the read path. The desktop launcher starts that CLI with an object URI and an empty directory. The arrows point from consumers to code they depend on.

```mermaid
flowchart LR
    App[macOS launcher] -->|subprocess| CLI[CLI composition]
    CLI --> Cmd[Command runner]
    CLI --> S3[AWS adapter]
    CLI --> FUSE[Mount adapter]
    Cmd --> Reader[Reader and source port]
    S3 -->|implements RangeSource| Reader
    FUSE --> Reader
    Reader --> Core[Object and range domain]
    Cmd --> Core
    FUSE --> Core
```

## Where a change belongs

| Owner | Responsibility | Evidence |
| --- | --- | --- |
| [Domain](../crates/core/src/lib.rs) | Literal bucket and key, filename validity, block layout, clipping and boundary arithmetic. No infrastructure dependencies. | [Finite enumeration and name cases](../crates/core/tests/domain.rs) |
| [Reader](../crates/reader/src/lib.rs) | One object per reader, aligned batches, miss sharing, payload budget and statistics. The caller supplies a `RangeSource`. | [Concurrent readers and injected failures](../crates/reader/tests/reader.rs) |
| [S3](../crates/s3/src/lib.rs) | Convert a pinned object into a range source. [AWS transport](../crates/s3/src/aws.rs) owns requests and [runtime](../crates/s3/src/runtime.rs) enforces deadlines. | [Fake HTTP responses](../crates/s3/src/tests.rs) and [live emulator](../crates/s3/tests/floci.rs) |
| [Mount](../crates/mount/src/fuse.rs) | Translate kernel operations into reader calls. The [native host](../crates/mount/src/fuse/native.rs) supplies target inspection, attributes, signals and session effects. | [Substitute host and opt-in kernel test](../crates/mount/src/fuse/tests.rs) |
| [Command runner](../crates/cli/src/commands.rs) | Own command execution, opener, clock and mount ports, plus output sinks. [Main](../crates/cli/src/main.rs) constructs the production values. | [Command scenarios](../crates/cli/src/tests.rs) |
| [Swift domain](../apps/macos/Sources/NessaStorageDomain/MountState.swift) | Decide how the current phase and an event change state, and which action is required. | [Transition tests](../apps/macos/Tests/NessaStorageDomainTests) |
| [Swift application](../apps/macos/Sources/NessaStorageApplication/MountController.swift) | Coordinate one session, process handles, mount observations and cleanup using [effect protocols](../apps/macos/Sources/NessaStorageApplication/LauncherEffects.swift). | [Fake launcher tests](../apps/macos/Tests/NessaStorageTests/MountControllerTests.swift) |
| [Desktop executable](../apps/macos/Sources/NessaStorage) | Convert typed outcomes to [presentation](../apps/macos/Sources/NessaStorage/MountPresentation.swift), render SwiftUI and supply [native effects](../apps/macos/Sources/NessaStorage/MacLauncherEffects.swift). | Native SwiftPM build, package and interactive Mac checks |

## Trace a read

A request passes from the mount or command runner to a reader. The reader asks the domain for the valid byte interval. It shares pending work only inside the same reader. A cache miss calls the injected source, which can return bytes or a typed I/O failure. The application decides how to wake consumers and retain data. The adapter that initiated the read maps the outcome to the kernel or command output.

The [feature plan](../design/features/storage/reads.md) connects the decisions to named tests. The [design notes](design.md) cover tradeoffs and the [state map](state/README.md) shows how concurrent work completes.
