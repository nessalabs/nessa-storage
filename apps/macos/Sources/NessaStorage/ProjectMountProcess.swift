import Darwin
import Dispatch
import Foundation
import NessaStorageApplication
import NessaStorageDomain

struct ProjectMountCommand {
    let arguments: [String]
    let environment: [String: String]
    let useFSKit: Bool

    private static var supportsFSKit: Bool {
        if #available(macOS 15.4, *) { return true }
        return false
    }

    init(
        profile: ProjectProfile,
        journal: URL,
        directory: URL,
        agent: String,
        home: URL = FileManager.default.homeDirectoryForCurrentUser,
        temporaryDirectory: URL = FileManager.default.temporaryDirectory,
        useFSKit: Bool = ProjectMountCommand.supportsFSKit
    ) {
        var arguments = [
            "project", "mount", profile.projectURI, directory.path,
            "--agent", agent, "--journal", journal.path,
            "--cache-mib", String(profile.cacheMiB), "--sync-events", "--poll-ms", "2000",
        ]
        if useFSKit { arguments.append("--fskit") }
        self.arguments = arguments
        self.useFSKit = useFSKit
        environment = [
            "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            "HOME": home.path,
            "TMPDIR": temporaryDirectory.path,
            "AWS_ENDPOINT_URL": profile.provider.endpoint,
            "AWS_REGION": profile.provider.region,
            "AWS_ACCESS_KEY_ID": profile.credentials.accessKeyID,
            "AWS_SECRET_ACCESS_KEY": profile.credentials.secretAccessKey,
        ]
    }
}

@MainActor
final class ProjectMountProcess: LauncherProcess {
    private let process: Process
    private let output: ProjectSyncOutput
    private let requiresVolume: Bool

    init(executable: URL, command: ProjectMountCommand) throws {
        requiresVolume = command.useFSKit
        let pipe = Pipe()
        output = try ProjectSyncOutput(pipe.fileHandleForReading)
        process = Process()
        process.executableURL = executable
        process.arguments = command.arguments
        process.environment = command.environment
        process.standardInput = FileHandle.nullDevice
        process.standardOutput = pipe
        process.standardError = FileHandle.nullDevice
        process.terminationHandler = { [output] _ in output.finish() }
        try process.run()
    }

    var state: LauncherProcessState {
        output.isFinished ? process.state : .running
    }

    var projectAttached: Bool {
        let snapshot = output.snapshot
        return snapshot.attached && (!requiresVolume || snapshot.attachmentVolume != nil)
    }
    var projectSyncStatus: ProjectSyncStatus? { output.snapshot.status }
    var projectConflictDetected: Bool { output.snapshot.conflictDetected }
    var projectFinalSyncFailed: Bool { exited(with: 3) }
    var projectStartupRefused: Bool { exited(with: 4) }

    func canIdentifyMountedFilesystem(_ observedVolume: Data) -> Bool {
        process.isRunning && output.snapshot.matchesAttachment(observedVolume, requiresVolume: requiresVolume)
    }

    private func exited(with code: Int32) -> Bool {
        !process.isRunning && process.terminationReason == .exit && process.terminationStatus == code
    }

    func terminate() {
        if process.isRunning { process.terminate() }
    }
}

private struct ProjectSyncPipeFailure: Error {}

final class ProjectSyncOutput: @unchecked Sendable {
    private static let readSize = 4096
    private static let finalDrainByteLimit = 1024 * 1024

    private let lock = NSLock()
    private let queue = DispatchQueue(label: "project-sync")
    private let source: DispatchSourceRead
    private let descriptor: Int32
    private var parser = ProjectSyncParser()
    private var finished = false

    init(_ handle: FileHandle) throws {
        let fd = handle.fileDescriptor
        let flags = Darwin.fcntl(fd, F_GETFL)
        guard flags >= 0 && Darwin.fcntl(fd, F_SETFL, flags | O_NONBLOCK) >= 0 else {
            throw ProjectSyncPipeFailure()
        }
        descriptor = fd
        source = DispatchSource.makeReadSource(fileDescriptor: fd, queue: queue)
        source.setCancelHandler { try? handle.close() }
        source.setEventHandler { [weak self] in _ = self?.read(upTo: Self.readSize) }
        source.activate()
    }

    deinit {
        source.cancel()
    }

    var snapshot: ProjectSyncParser {
        lock.lock()
        defer { lock.unlock() }
        return parser
    }

    var isFinished: Bool {
        lock.lock()
        defer { lock.unlock() }
        return finished
    }

    func finish() {
        queue.async { [self] in
            var remaining = Self.finalDrainByteLimit
            while !source.isCancelled && remaining > 0 {
                let count = read(upTo: min(remaining, Self.readSize))
                guard count > 0 else { break }
                remaining -= count
            }
            source.cancel()

            lock.lock()
            finished = true
            lock.unlock()
        }
    }

    private func read(upTo size: Int) -> Int {
        var buffer = [UInt8](repeating: 0, count: size)
        let count = buffer.withUnsafeMutableBytes { Darwin.read(descriptor, $0.baseAddress, $0.count) }
        if count <= 0 {
            if count == 0 || (errno != EAGAIN && errno != EINTR) { source.cancel() }
            return 0
        }

        lock.lock()
        defer { lock.unlock() }
        parser.append(Data(buffer.prefix(count)))
        return count
    }
}
