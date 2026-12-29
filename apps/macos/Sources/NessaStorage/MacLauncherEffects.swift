import AppKit
import Darwin
import Foundation
import NessaStorageApplication
import NessaStorageDomain

extension Process: LauncherProcess {
    package var state: LauncherProcessState {
        if isRunning { return .running }
        return .exited(success: terminationReason == .exit && terminationStatus == 0)
    }
}

extension Timer: MountPoll {}

@MainActor
final class MacLauncherEffects: LauncherEffects {
    private enum Observation {
        case unavailable
        case detached
        case ambiguous
        case mounted(Data)
    }

    private final class ActiveProjectMount {
        let reservation: ProjectMountReservation
        var process: ProjectMountProcess?
        var filesystemID: Data?

        init(_ reservation: ProjectMountReservation) {
            self.reservation = reservation
        }
    }

    private let keychain = ProjectKeychain()
    private var activeProject: ActiveProjectMount?

    var uptime: TimeInterval {
        ProcessInfo.processInfo.systemUptime
    }

    func makeMountDirectory(for launch: MountLaunch) throws -> URL {
        switch launch {
        case .video:
            let directory = FileManager.default.temporaryDirectory.resolvingSymlinksInPath()
                .appendingPathComponent("nessa-storage-\(UUID().uuidString)", isDirectory: true)
            try FileManager.default.createDirectory(
                at: directory,
                withIntermediateDirectories: false,
                attributes: [.posixPermissions: 0o700]
            )
            return directory
        case let .project(profile, _):
            guard activeProject == nil else { throw MountDirectoryOccupied() }
            let paths = try ProjectPaths(profile)
            let reservation = try paths.reserve {
                if case .detached = observe(paths.mount) { return true }
                return false
            }
            activeProject = ActiveProjectMount(reservation)
            return reservation.directory
        }
    }

    func releaseMountDirectory(_ directory: URL) {
        if activeProject?.reservation.directory == directory {
            activeProject = nil
            return
        }
        guard case .detached = observe(directory) else { return }
        directory.withUnsafeFileSystemRepresentation { path in
            if let path {
                _ = Darwin.rmdir(path)
            }
        }
    }

    func projectJournal(for profile: ProjectProfile) throws -> URL {
        try ProjectPaths(profile).journal
    }

    func loadRememberedProject() throws -> ProjectProfile? {
        try keychain.load()
    }

    func storeRememberedProject(_ profile: ProjectProfile) throws {
        try keychain.store(profile)
    }

    func removeRememberedProject() throws {
        try keychain.remove()
    }

    func startMount(_ launch: MountLaunch, at directory: URL) throws -> any LauncherProcess {
        guard let cli = Bundle.main.url(forAuxiliaryExecutable: "nessa-storage") else {
            throw MissingMountExecutable()
        }
        switch launch {
        case let .video(object):
            return try launchProcess(cli, arguments: ["mount", object, directory.path])
        case let .project(profile, journal):
            guard let activeProject, activeProject.reservation.directory == directory,
                  activeProject.process == nil, case .detached = observe(directory) else {
                throw MountDirectoryOccupied()
            }
            let paths = try ProjectPaths(profile)
            guard paths.mount == directory, paths.journal == journal else { throw ProjectPathFailure() }
            let agent = try paths.agentName()
            try activeProject.reservation.validateDirectory()
            let command = ProjectMountCommand(profile: profile, journal: journal, directory: directory, agent: agent)
            let process = try ProjectMountProcess(executable: cli, command: command)
            activeProject.process = process
            return process
        }
    }

    func startUnmount(at directory: URL) throws -> any LauncherProcess {
        guard isMounted(directory) == true else { throw MountDirectoryOccupied() }
        return try launchProcess(URL(fileURLWithPath: "/sbin/umount"), arguments: [directory.path])
    }

    private func launchProcess(_ executable: URL, arguments: [String]) throws -> Process {
        let process = Process()
        process.executableURL = executable
        process.arguments = arguments
        process.standardInput = FileHandle.nullDevice
        try process.run()
        return process
    }

    func isMounted(_ directory: URL) -> Bool? {
        switch observe(directory) {
        case .unavailable, .ambiguous:
            return nil
        case .detached:
            return false
        case let .mounted(filesystemID):
            guard let activeProject, activeProject.reservation.directory == directory else { return true }
            if let expected = activeProject.filesystemID { return expected == filesystemID ? true : nil }
            guard activeProject.process?.canIdentifyMountedFilesystem(filesystemID) == true else { return nil }
            activeProject.filesystemID = filesystemID
            return true
        }
    }

    func projectMountOccupied(at directory: URL) -> Bool {
        guard let activeProject, activeProject.reservation.directory == directory,
              case .exited = activeProject.process?.state else { return false }
        switch observe(directory) {
        case .ambiguous:
            return true
        case let .mounted(filesystemID):
            return activeProject.filesystemID != filesystemID
        case .unavailable, .detached:
            return false
        }
    }

    private func observe(_ directory: URL) -> Observation {
        var mounts: UnsafeMutablePointer<statfs>?
        let count = getmntinfo(&mounts, Int32(MNT_NOWAIT))
        guard count > 0, let mounts else { return .unavailable }

        var identity: Data?
        for index in 0..<Int(count) {
            var name = mounts[index].f_mntonname
            let path = withUnsafeBytes(of: &name) { bytes in
                String(decoding: bytes.prefix(while: { $0 != 0 }), as: UTF8.self)
            }
            if path == directory.path {
                guard identity == nil else { return .ambiguous }
                var filesystemID = mounts[index].f_fsid
                identity = withUnsafeBytes(of: &filesystemID) { Data($0) }
            }
        }
        return identity.map(Observation.mounted) ?? .detached
    }

    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll {
        let timer = Timer(timeInterval: 0.25, repeats: true) { _ in
            Task { @MainActor in action() }
        }
        RunLoop.main.add(timer, forMode: .common)
        return timer
    }

    func openInFinder(_ directory: URL) -> Bool {
        isMounted(directory) == true && NSWorkspace.shared.open(directory)
    }

    func replyToQuit(allowed: Bool) {
        NSApp.reply(toApplicationShouldTerminate: allowed)
    }
}
