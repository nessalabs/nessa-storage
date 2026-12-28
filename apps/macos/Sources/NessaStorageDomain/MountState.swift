package enum MountPhase: Equatable {
    case idle, mounting, mounted, unmounting, failed
}

package enum MountStatus: Equatable {
    case ready, mounting, mounted, unmounting, unmounted, detached
    case argumentUnrepresentable, directoryUnavailable, executableMissing, launchFailed, mountFailed
    case disconnected, processExited, unmountBusy, finderFailed, quitTimedOut
}

package enum LauncherProcessState: Equatable {
    case running
    case exited(success: Bool)
}

package enum MountEvent {
    case argumentUnrepresentable, directoryUnavailable, executableMissing, launchFailed, launched
    case unmountRequested, unmountBusy, finderFailed, quitTimedOut
    case observed(mounted: Bool, process: LauncherProcessState)
}

package enum MountAction: Equatable {
    case startUnmount, stopMountProcess, releaseSession
}

package struct MountTransition {
    package let state: MountState
    package let action: MountAction?

    fileprivate init(state: MountState, action: MountAction? = nil) {
        self.state = state
        self.action = action
    }
}

package struct MountState: Equatable {
    package let phase: MountPhase
    package let status: MountStatus

    package init() {
        self.init(phase: .idle, status: .ready)
    }

    private init(phase: MountPhase, status: MountStatus) {
        self.phase = phase
        self.status = status
    }

    package func applying(_ event: MountEvent) -> MountTransition {
        switch (phase, event) {
        case (.idle, .argumentUnrepresentable), (.failed, .argumentUnrepresentable):
            transition(to: .failed, status: .argumentUnrepresentable)
        case (.idle, .directoryUnavailable), (.failed, .directoryUnavailable):
            transition(to: .failed, status: .directoryUnavailable)
        case (.idle, .executableMissing), (.failed, .executableMissing):
            transition(to: .failed, status: .executableMissing)
        case (.idle, .launchFailed), (.failed, .launchFailed):
            transition(to: .failed, status: .launchFailed)
        case (.idle, .launched), (.failed, .launched):
            transition(to: .mounting, status: .mounting)
        case (.mounting, .unmountRequested), (.mounted, .unmountRequested):
            transition(to: .unmounting, status: .unmounting)
        case (.unmounting, .unmountBusy):
            transition(to: .mounted, status: .unmountBusy)
        case (.mounted, .finderFailed):
            transition(to: .mounted, status: .finderFailed)
        case (.unmounting, .quitTimedOut):
            transition(to: .unmounting, status: .quitTimedOut)
        case (_, .observed(let mounted, let process)):
            observe(mounted: mounted, process: process)
        default:
            MountTransition(state: self)
        }
    }

    private func observe(mounted: Bool, process: LauncherProcessState) -> MountTransition {
        switch (phase, mounted, process) {
        case (.mounting, true, _):
            transition(to: .mounted, status: .mounted)
        case (.mounting, false, .exited):
            transition(to: .failed, status: .mountFailed, action: .releaseSession)
        case (.mounted, false, .exited(success: false)):
            transition(to: .failed, status: .disconnected, action: .releaseSession)
        case (.mounted, false, _):
            transition(to: .unmounting, status: .detached, action: .stopMountProcess)
        case (.mounted, true, .exited):
            transition(to: .mounted, status: .processExited)
        case (.unmounting, true, _):
            MountTransition(state: self, action: .startUnmount)
        case (.unmounting, false, .running):
            MountTransition(state: self, action: .stopMountProcess)
        case (.unmounting, false, .exited):
            transition(to: .idle, status: .unmounted, action: .releaseSession)
        default:
            MountTransition(state: self)
        }
    }

    private func transition(to phase: MountPhase, status: MountStatus, action: MountAction? = nil) -> MountTransition {
        MountTransition(state: MountState(phase: phase, status: status), action: action)
    }
}
