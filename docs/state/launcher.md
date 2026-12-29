---
id: storage-launcher
title: Mounting and quitting
kind: statechart
status: implemented
summary: The controller manages one project or video, observes attachment before opening Finder and reconnects eligible projects.
parent: storage
sourceRevision: "dab3d9fc576f3bbe8260d63051231939b5af300e"
sources:
  - design/features/storage/launcher.md
  - apps/macos/Sources/NessaStorageDomain/ProjectProfile.swift
  - apps/macos/Sources/NessaStorageApplication/ProjectSyncParser.swift
  - apps/macos/Sources/NessaStorage/ProjectPaths.swift
  - apps/macos/Sources/NessaStorage/ProjectMountProcess.swift
  - apps/macos/Sources/NessaStorage/ProjectKeychain.swift
  - apps/macos/Sources/NessaStorage/ProjectMountView.swift
  - apps/macos/Tests/NessaStorageTests/ProjectSyncParserTests.swift
  - apps/macos/Tests/NessaStorageMacTests/ProjectPathsTests.swift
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
    Idle --> Mounting: user launches or restores profile
    Idle --> Failed: invalid process argument or startup failure
    Failed --> Mounting: retry launched
    Mounting --> Mounted: verified attachment
    Mounted --> Mounted: sync status or conflict changes
    Failed --> Reconnecting: retryable project exit and directory detached
    Reconnecting --> Mounting: delay elapsed or retry now
    Reconnecting --> Idle: disconnect or quit
    Mounting --> Failed: process exited without mount
    Mounting --> Unmounting: cancellation
    Mounted --> Unmounting: unmount or detach
    Mounted --> Failed: failed process and lost mount
    Unmounting --> Mounted: drive still busy
    Unmounting --> Idle: clean exit and detached
    Unmounting --> Failed: final sync failed or exit uncertain
```

A project uses a persistent directory and a separate recovery journal. The [launcher plan](../../design/features/storage/launcher.md) covers identity, opt-in Keychain storage and test cases. The [sync worker](projects.md#independent-mount-connectivity) owns cloud retries. A running mount can serve available data while that worker retries.

## Failure and cleanup

| Observation | Decision |
| --- | --- |
| The input contains an embedded null byte | Reject it before creating a directory. A process argument cannot carry that byte. |
| The mount table cannot be read | Keep the session and wait for the next observation. Unknown state does not imply unmount. |
| A user asks to open Finder | Check that the drive is still present before asking the platform to open it. |
| An unmount attempt leaves the drive mounted | Keep the drive available and decline the pending quit. A later attempt can succeed. |
| A quit request reaches its deadline | Decline the pending quit. Continue observing the live session. |
| The drive disappears during shutdown | Wait for final sync and exit. Only a temporary video directory can be removed. |
| The FSKit volume identifier differs or the mount table is ambiguous | Withhold Finder access and unmount. Preserve any replacement. |
| A project process fails and its path is detached | Retry eligible failures after 1, 2, 4, 8 and then 16 seconds. Stop on a permanent refusal or intentional disconnect. |
| Final sync fails | Decline a pending quit and retain the journal. Remount the same project to recover. |
| A user disconnects a remembered project | Remove the Keychain profile and cancel reconnect. A normal quit preserves the profile. |

[Domain tests](../../apps/macos/Tests/NessaStorageDomainTests) exercise decisions directly. [Controller tests](../../apps/macos/Tests/NessaStorageTests/MountControllerTests.swift) drive the ports with substitutes. A native mount and a Finder session require macOS.
