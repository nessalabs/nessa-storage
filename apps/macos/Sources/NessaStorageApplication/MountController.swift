import Foundation
import NessaStorageDomain

@MainActor
package final class MountController {
    package enum QuitDisposition: Equatable {
        case now, afterUnmount
    }

    @MainActor
    private final class Session {
        let directory: URL
        let mountProcess: any LauncherProcess
        var unmountProcess: (any LauncherProcess)?
        var sentTermination = false

        init(directory: URL, mountProcess: any LauncherProcess) {
            self.directory = directory
            self.mountProcess = mountProcess
        }

        func stopMountProcess() {
            guard mountProcess.state == .running, !sentTermination else { return }
            sentTermination = true
            mountProcess.terminate()
        }
    }

    package private(set) var state = MountState()
    package var onStateChange: (@MainActor (MountState) -> Void)?

    private let effects: any LauncherEffects
    private var session: Session?
    private var poll: (any MountPoll)?
    private var quitDeadline: TimeInterval?

    package init(effects: any LauncherEffects) {
        self.effects = effects
    }

    package func start(object: String) {
        guard session == nil, !object.isEmpty else { return }
        guard !object.utf8.contains(0) else {
            apply(.argumentUnrepresentable)
            return
        }

        let directory: URL
        do {
            directory = try effects.makeMountDirectory()
        } catch {
            apply(.directoryUnavailable)
            return
        }

        let process: any LauncherProcess
        do {
            process = try effects.startMount(object: object, at: directory)
        } catch {
            effects.removeEmptyDirectory(directory)
            apply(error is MissingMountExecutable ? .executableMissing : .launchFailed)
            return
        }

        session = Session(directory: directory, mountProcess: process)
        apply(.launched)
        poll = effects.schedulePoll { [weak self] in self?.refresh() }
    }

    package func openInFinder() {
        guard state.phase == .mounted, let session, effects.isMounted(session.directory) == true else {
            refresh()
            return
        }
        if !effects.openInFinder(session.directory) {
            apply(.finderFailed)
        }
    }

    package func unmount() {
        apply(.unmountRequested)
        if state.phase == .unmounting { refresh() }
    }

    package func prepareToQuit() -> QuitDisposition {
        guard session != nil else { return .now }
        if quitDeadline == nil {
            quitDeadline = effects.uptime + 12
            apply(.unmountRequested)
        }
        return .afterUnmount
    }

    private func refresh() {
        defer {
            if let deadline = quitDeadline, effects.uptime >= deadline {
                apply(.quitTimedOut)
                replyToQuit(allowed: false)
            }
        }

        guard let session, let mounted = effects.isMounted(session.directory) else { return }

        if let command = session.unmountProcess {
            guard command.state != .running else { return }
            session.unmountProcess = nil
            if mounted {
                unmountFailed()
                return
            }
        }

        switch apply(.observed(mounted: mounted, process: session.mountProcess.state)) {
        case .startUnmount:
            startUnmount(session)
        case .stopMountProcess:
            session.stopMountProcess()
        case .releaseSession:
            effects.removeEmptyDirectory(session.directory)
            self.session = nil
            poll?.invalidate()
            poll = nil
            replyToQuit(allowed: true)
        case nil:
            break
        }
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
