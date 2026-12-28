---
id: storage-launcher
title: Mounting and quitting
kind: statechart
status: implemented
summary: The controller observes a mount before exposing it to Finder and coordinates shutdown.
parent: storage
sourceRevision: "ef0ff427ad9dc6985cb8fc9a9b53ac80373a690d"
sources:
  - apps/macos/Sources/NessaStorageDomain/MountState.swift
  - apps/macos/Sources/NessaStorageApplication/MountController.swift
  - apps/macos/Sources/NessaStorageApplication/LauncherEffects.swift
  - apps/macos/Sources/NessaStorage/MacLauncherEffects.swift
  - apps/macos/Tests/NessaStorageTests/MountControllerTests.swift
diagramLinks: {}
---

# One desktop session

The domain decides how to react to observations. The controller supplies them through the launcher ports and performs the requested effects. The presentation layer maps typed outcomes to text, icons and controls.

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Mounting: subprocess launched
    Idle --> Failed: invalid process argument or startup failure
    Failed --> Mounting: retry launched
    Mounting --> Mounted: mount observed
    Mounting --> Failed: process exited without mount
    Mounting --> Unmounting: cancellation
    Mounted --> Unmounting: unmount or detach
    Mounted --> Failed: failed process and lost mount
    Unmounting --> Mounted: drive still busy
    Unmounting --> Idle: drive gone and process exited
```

## Failure and cleanup

| Observation | Decision |
| --- | --- |
| The input contains an embedded null byte | Reject it before creating a directory. A process argument cannot carry that byte. |
| The mount table cannot be read | Keep the session and wait for the next observation. Unknown state does not imply unmount. |
| A user asks to open Finder | Check that the drive is still present before asking the platform to open it. |
| An unmount attempt leaves the drive mounted | Keep the drive available and decline the pending quit. A later attempt can succeed. |
| A quit request reaches its deadline | Decline the pending quit. Continue observing the live session. |
| The drive is gone while the process is running | Ask it to terminate once. Wait for exit before removing the temporary directory. |

[Domain tests](../../apps/macos/Tests/NessaStorageDomainTests) exercise decisions directly. [Controller tests](../../apps/macos/Tests/NessaStorageTests/MountControllerTests.swift) drive the ports with substitutes. A native mount and a Finder session require macOS.
