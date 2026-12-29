import Foundation
import NessaStorageDomain

@MainActor
package final class MountController {
    package enum QuitDisposition: Equatable {
        case now, afterUnmount
    }

    @MainActor
    private final class Session {
        let launch: MountLaunch
        let directory: URL
        let mountProcess: any LauncherProcess
        var unmountProcess: (any LauncherProcess)?
        var hasMounted = false
        var mayReconnect = true
        var backoff: Int
        private var sentTermination = false

        init(launch: MountLaunch, directory: URL, process: any LauncherProcess, backoff: Int) {
            self.launch = launch
            self.directory = directory
            mountProcess = process
            self.backoff = backoff
        }

        func stopOpeningMount() {
            guard !sentTermination, mountProcess.state == .running else { return }
            if launch.project != nil {
                guard !hasMounted, !mountProcess.projectAttached, mountProcess.projectSyncStatus == nil,
                      !mountProcess.projectConflictDetected else { return }
            }
            sentTermination = true
            mountProcess.terminate()
        }
    }

    private struct Reconnect {
        let launch: MountLaunch
        let due: TimeInterval
        let backoff: Int
    }

    package private(set) var state = MountState()
    package var onStateChange: (@MainActor (MountState) -> Void)?

    private let effects: any LauncherEffects
    private var session: Session?
    private var reconnect: Reconnect?
    private var poll: (any MountPoll)?
    private var pollGeneration: UInt64 = 0
    private var quitDeadline: TimeInterval?
    private var checkedRememberedProject = false
    private var isStarting = false

    package init(effects: any LauncherEffects) {
        self.effects = effects
    }

    package func start(object: String) {
        guard canStart, !object.isEmpty else { return }
        isStarting = true
        defer { isStarting = false }
        apply(.selection(nil))
        guard !object.utf8.contains(0) else {
            apply(.launchRefused(.argumentUnrepresentable))
            return
        }
        launch(.video(object: object))
    }

    @discardableResult
    package func startProject(
        provider: ProjectProvider,
        bucket: String,
        prefix: String,
        cacheMiB: String,
        accessKeyID: String,
        secretAccessKey: String,
        reconnectOnLaunch: Bool
    ) -> Bool {
        guard canStart else { return false }
        isStarting = true
        defer { isStarting = false }
        let profile: ProjectProfile
        do {
            profile = try ProjectProfile(
                provider: provider, bucket: bucket, prefix: prefix, cacheMiB: cacheMiB,
                accessKeyID: accessKeyID, secretAccessKey: secretAccessKey
            )
        } catch let error as ProjectProfileError {
            apply(.launchRefused(.invalidProject(error)))
            return false
        } catch {
            apply(.launchRefused(.launchFailed))
            return false
        }

        checkedRememberedProject = true
        if reconnectOnLaunch {
            do {
                try effects.storeRememberedProject(profile)
                apply(.profilePersistence(hasRememberedProject: true, failure: nil))
            } catch {
                apply(.profilePersistence(hasRememberedProject: state.hasRememberedProject, failure: .saveFailed))
            }
        } else {
            removeRememberedProject()
        }
        startProject(profile)
        return true
    }

    package func restoreRememberedProject() {
        guard canStart, !checkedRememberedProject else { return }
        isStarting = true
        defer { isStarting = false }
        checkedRememberedProject = true
        do {
            let profile = try effects.loadRememberedProject()
            apply(.profilePersistence(hasRememberedProject: profile != nil, failure: nil))
            if let profile { startProject(profile) }
        } catch {
            apply(.profilePersistence(hasRememberedProject: false, failure: .loadFailed))
        }
    }

    package func forgetRememberedProject() {
        guard canStart else { return }
        checkedRememberedProject = true
        removeRememberedProject()
    }

    package func retryNow() {
        guard !isStarting, session == nil, let reconnect else { return }
        isStarting = true
        defer { isStarting = false }
        self.reconnect = nil
        launch(reconnect.launch, backoff: reconnect.backoff)
    }

    package func openInFinder() {
        guard state.phase == .mounted, let session, session.mountProcess.state == .running,
              effects.isMounted(session.directory) == true else {
            refresh()
            return
        }
        apply(effects.openInFinder(session.directory) ? .finderOpened : .finderFailed)
    }

    package func unmount() {
        if state.isProject, session != nil || reconnect != nil {
            removeRememberedProject()
        }
        if reconnect != nil { cancelReconnect() }
        session?.mayReconnect = false
        apply(.unmountRequested)
        if state.phase == .unmounting { refresh() }
    }

    package func prepareToQuit() -> QuitDisposition {
        if reconnect != nil { cancelReconnect() }
        guard session != nil else { return .now }
        if quitDeadline == nil {
            quitDeadline = effects.uptime + 12
            apply(.unmountRequested)
        }
        return .afterUnmount
    }

    private var canStart: Bool { !isStarting && session == nil && reconnect == nil }

    private func startProject(_ profile: ProjectProfile) {
        apply(.selection(profile.summary))
        do {
            let journal = try effects.projectJournal(for: profile)
            launch(.project(profile: profile, journal: journal))
        } catch {
            apply(.launchRefused(.journalUnavailable))
        }
    }

    private func removeRememberedProject() {
        do {
            try effects.removeRememberedProject()
            apply(.profilePersistence(hasRememberedProject: false, failure: nil))
        } catch {
            apply(.profilePersistence(hasRememberedProject: state.hasRememberedProject, failure: .removeFailed))
        }
    }

    private func launch(_ launch: MountLaunch, backoff: Int = 0) {
        let directory: URL
        do {
            directory = try effects.makeMountDirectory(for: launch)
        } catch {
            stopPolling()
            apply(.launchRefused(error is MountDirectoryOccupied ? .mountDirectoryOccupied : .directoryUnavailable))
            return
        }

        let process: any LauncherProcess
        do {
            process = try effects.startMount(launch, at: directory)
        } catch {
            effects.releaseMountDirectory(directory)
            stopPolling()
            apply(.launchRefused(error is MissingMountExecutable ? .executableMissing : .launchFailed))
            return
        }

        session = Session(launch: launch, directory: directory, process: process, backoff: backoff)
        startPolling()
        apply(.launched)
    }

    private func refresh() {
        defer {
            if let deadline = quitDeadline, effects.uptime >= deadline {
                apply(.quitTimedOut)
                replyToQuit(allowed: false)
            }
        }

        if let reconnect, effects.uptime >= reconnect.due {
            retryNow()
        }

        guard let session else { return }
        let process = session.mountProcess.state
        if session.mountProcess.projectConflictDetected { apply(.projectConflictReported) }
        if session.launch.project != nil, case .exited = process,
           effects.projectMountOccupied(at: session.directory) {
            effects.releaseMountDirectory(session.directory)
            self.session = nil
            stopPolling()
            apply(.projectPathOccupied(finalSyncFailed: session.mountProcess.projectFinalSyncFailed))
            replyToQuit(allowed: false)
            return
        }
        guard let mounted = effects.isMounted(session.directory) else {
            if case .exited = process { apply(.processExitedWithoutObservation) }
            return
        }
        if mounted { session.hasMounted = true }

        if let command = session.unmountProcess {
            guard command.state != .running else { return }
            session.unmountProcess = nil
            if mounted {
                unmountFailed()
                return
            }
        }

        let action = apply(.observed(
            mounted: mounted, process: process,
            finalSyncFailed: session.mountProcess.projectFinalSyncFailed
        ))
        if state.status == .detached { session.mayReconnect = false }
        if mounted, process == .running {
            let sync = session.mountProcess.projectSyncStatus
            apply(.syncReported(sync))
            if sync == .connected { session.backoff = 0 }
        }

        switch action {
        case .startUnmount:
            startUnmount(session)
        case .stopMountProcess:
            session.stopOpeningMount()
        case .releaseSession:
            releaseSession(session, process: process)
        case nil:
            break
        }
    }

    private func releaseSession(_ session: Session, process: LauncherProcessState) {
        effects.releaseMountDirectory(session.directory)
        self.session = nil
        if session.launch.project != nil, session.mayReconnect, process == .exited(success: false),
           !session.mountProcess.projectStartupRefused,
           state.status == .disconnected || state.status == .mountFailed {
            let delay = TimeInterval(1 << session.backoff)
            reconnect = Reconnect(
                launch: session.launch, due: effects.uptime + delay, backoff: min(4, session.backoff + 1)
            )
            apply(.reconnectScheduled)
        } else {
            stopPolling()
        }
        let cleanProjectExit = state.status != .finalSyncFailed && state.status != .projectExitUncertain
        replyToQuit(allowed: cleanProjectExit)
    }

    private func cancelReconnect() {
        reconnect = nil
        stopPolling()
        apply(.reconnectCancelled)
    }

    private func startPolling() {
        guard poll == nil else { return }
        let generation = pollGeneration
        poll = effects.schedulePoll { [weak self] in
            guard let self, self.pollGeneration == generation else { return }
            self.refresh()
        }
    }

    private func stopPolling() {
        pollGeneration &+= 1
        poll?.invalidate()
        poll = nil
    }

    @discardableResult
    private func apply(_ event: MountEvent) -> MountAction? {
        let transition = state.applying(event)
        if transition.state != state {
            state = transition.state
            onStateChange?(state)
        }
        return transition.action
    }

    private func startUnmount(_ session: Session) {
        do {
            session.unmountProcess = try effects.startUnmount(at: session.directory)
        } catch {
            unmountFailed()
        }
    }

    private func unmountFailed() {
        apply(.unmountBusy)
        replyToQuit(allowed: false)
    }

    private func replyToQuit(allowed: Bool) {
        guard quitDeadline != nil else { return }
        quitDeadline = nil
        effects.replyToQuit(allowed: allowed)
    }
}
