package enum MountPhase: Equatable {
    case idle, mounting, mounted, unmounting, reconnecting, failed
}

package enum MountStatus: Equatable {
    case ready, mounting, mounted, unmounting, unmounted, detached
    case argumentUnrepresentable, directoryUnavailable, executableMissing, launchFailed, mountFailed
    case disconnected, processExited, unmountBusy, finderFailed, quitTimedOut
    case invalidProject(ProjectProfileError), journalUnavailable, mountDirectoryOccupied
    case reconnecting, finalSyncFailed, projectExitUncertain
}

package enum ProjectSyncStatus: Equatable {
    case connected, retrying
}

package enum ProfilePersistenceStatus: Equatable {
    case loadFailed, saveFailed, removeFailed
}

package enum LauncherProcessState: Equatable {
    case running
    case exited(success: Bool)
}

package enum MountEvent {
    case selection(ProjectSummary?)
    case launchRefused(MountStatus), launched
    case reconnectScheduled, reconnectCancelled
    case unmountRequested, unmountBusy, finderFailed, finderOpened, quitTimedOut, processExitedWithoutObservation
    case observed(mounted: Bool, process: LauncherProcessState, finalSyncFailed: Bool = false)
    case syncReported(ProjectSyncStatus?)
    case projectConflictReported
    case projectPathOccupied(finalSyncFailed: Bool)
    case profilePersistence(hasRememberedProject: Bool, failure: ProfilePersistenceStatus?)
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
    package private(set) var phase: MountPhase = .idle
    package private(set) var status: MountStatus = .ready
    package private(set) var project: ProjectSummary?
    package private(set) var projectSyncStatus: ProjectSyncStatus?
    package private(set) var projectConflictDetected = false
    package private(set) var hasRememberedProject = false
    package private(set) var profilePersistenceStatus: ProfilePersistenceStatus?

    package var isProject: Bool { project != nil }

    package init() {}

    package func applying(_ event: MountEvent) -> MountTransition {
        switch (phase, event) {
        case (.idle, .selection(let project)), (.failed, .selection(let project)):
            var next = self
            next.project = project
            next.projectConflictDetected = false
            return MountTransition(state: next)
        case (.idle, .launchRefused(let status)), (.failed, .launchRefused(let status)),
             (.reconnecting, .launchRefused(let status)):
            return transition(to: .failed, status: status)
        case (.idle, .launched), (.failed, .launched), (.reconnecting, .launched):
            var next = self
            next.projectConflictDetected = false
            return next.transition(to: .mounting, status: .mounting)
        case (.failed, .reconnectScheduled):
            return transition(to: .reconnecting, status: .reconnecting)
        case (.reconnecting, .reconnectCancelled):
            return transition(to: .idle, status: .unmounted)
        case (.mounting, .unmountRequested), (.mounted, .unmountRequested):
            return transition(to: .unmounting, status: .unmounting)
        case (.unmounting, .unmountBusy):
            return transition(to: .mounted, status: .unmountBusy)
        case (.mounted, .finderFailed):
            return transition(to: .mounted, status: .finderFailed)
        case (.mounted, .finderOpened) where status == .finderFailed:
            return transition(to: .mounted, status: .mounted)
        case (.unmounting, .quitTimedOut):
            return transition(to: .unmounting, status: .quitTimedOut)
        case (_, .projectPathOccupied(let finalSyncFailed)) where isProject:
            return transition(to: .failed, status: finalSyncFailed ? .finalSyncFailed : .mountDirectoryOccupied)
        case (.mounting, .processExitedWithoutObservation), (.mounted, .processExitedWithoutObservation),
             (.unmounting, .processExitedWithoutObservation):
            return observedExit(retaining: phase)
        case (_, .observed(let mounted, let process, let finalSyncFailed)):
            return observe(mounted: mounted, process: process, finalSyncFailed: finalSyncFailed)
        case (.mounted, .syncReported(let status)) where isProject:
            var next = self
            next.projectSyncStatus = status
            return MountTransition(state: next)
        case (_, .projectConflictReported) where isProject:
            var next = self
            next.projectConflictDetected = true
            return MountTransition(state: next)
        case (_, .profilePersistence(let remembered, let failure)):
            var next = self
            next.hasRememberedProject = remembered
            next.profilePersistenceStatus = failure
            return MountTransition(state: next)
        default:
            return MountTransition(state: self)
        }
    }

    private func observe(mounted: Bool, process: LauncherProcessState, finalSyncFailed: Bool) -> MountTransition {
        if isProject, !mounted, finalSyncFailed, case .exited = process {
            return transition(to: .failed, status: .finalSyncFailed, action: .releaseSession)
        }

        switch (phase, mounted, process) {
        case (.mounting, true, .running):
            return transition(to: .mounted, status: .mounted)
        case (.mounting, true, .exited), (.mounted, true, .exited):
            return observedExit(retaining: .mounted)
        case (.mounting, false, .exited):
            return transition(to: .failed, status: .mountFailed, action: .releaseSession)
        case (.mounted, false, .exited(success: false)):
            return transition(to: .failed, status: .disconnected, action: .releaseSession)
        case (.mounted, false, .exited(success: true)):
            return transition(to: .idle, status: .unmounted, action: .releaseSession)
        case (.mounted, false, .running):
            return transition(to: .unmounting, status: .detached, action: isProject ? nil : .stopMountProcess)
        case (.unmounting, true, _):
            return MountTransition(state: self, action: .startUnmount)
        case (.unmounting, false, .running):
            return MountTransition(state: self, action: .stopMountProcess)
        case (.unmounting, false, .exited(success: false)) where isProject:
            return transition(to: .failed, status: .projectExitUncertain, action: .releaseSession)
        case (.unmounting, false, .exited):
            return transition(to: .idle, status: .unmounted, action: .releaseSession)
        default:
            return MountTransition(state: self)
        }
    }

    private func observedExit(retaining phase: MountPhase) -> MountTransition {
        var next = self
        next.phase = phase
        next.status = .processExited
        next.projectSyncStatus = nil
        return MountTransition(state: next)
    }

    private func transition(to phase: MountPhase, status: MountStatus, action: MountAction? = nil) -> MountTransition {
        var next = self
        next.phase = phase
        next.status = status
        if phase != .mounted {
            next.projectSyncStatus = nil
        }
        return MountTransition(state: next, action: action)
    }
}
