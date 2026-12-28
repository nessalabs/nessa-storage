import AppKit
import Combine
import Darwin
import Foundation

@MainActor
final class MountController: ObservableObject {
    enum Phase: Equatable {
        case idle, mounting, mounted, unmounting, failed

        var isActive: Bool {
            self == .mounting || self == .mounted || self == .unmounting
        }

        var isPending: Bool {
            self == .mounting || self == .unmounting
        }

        var symbol: String {
            switch self {
            case .mounted: "checkmark.circle.fill"
            case .failed: "exclamationmark.triangle.fill"
            default: "info.circle"
            }
        }
    }

    private final class Session {
        let directory: URL
        let mountProcess: Process
        var unmountProcess: Process?
        var sentTermination = false

        init(directory: URL, mountProcess: Process) {
            self.directory = directory
            self.mountProcess = mountProcess
        }

        func stopMountProcess() {
            guard mountProcess.isRunning, !sentTermination else { return }
            sentTermination = true
            mountProcess.terminate()
        }
    }

    @Published private(set) var phase: Phase = .idle
    @Published private(set) var status = "Launch from Terminal with your AWS settings to connect."

    private var session: Session?
    private var timer: Timer?
    private var quitDeadline: TimeInterval?

    // Match the mount command's UTF-8 key and filename limits.
    static func isObjectURL(_ object: String) -> Bool {
        let bytes = object.utf8
        let scheme = "s3://".utf8
        guard bytes.starts(with: scheme), !bytes.contains(0) else { return false }
        let parts = bytes.dropFirst(scheme.count)
            .split(separator: 47, maxSplits: 1, omittingEmptySubsequences: false)
        guard parts.count == 2, !parts[0].isEmpty, (1...1024).contains(parts[1].count) else { return false }
        let name = parts[1].reversed().prefix(while: { $0 != 47 })
        guard (1...255).contains(name.count), !name.elementsEqual([46]), !name.elementsEqual([46, 46]) else {
            return false
        }
        return parts[0].allSatisfy { byte in
            (65...90).contains(byte) || (97...122).contains(byte) || (48...57).contains(byte)
                || byte == 45 || byte == 46
        }
    }

    func start(object: String) {
        guard session == nil, Self.isObjectURL(object) else { return }
        guard let cli = Bundle.main.url(forAuxiliaryExecutable: "nessa-storage") else {
            setPhase(.failed, "The bundled command-line tool is missing. Rebuild the app from the packaging script.")
            return
        }

        let directory = FileManager.default.temporaryDirectory.resolvingSymlinksInPath()
            .appendingPathComponent("nessa-storage-\(UUID().uuidString)", isDirectory: true)

        do {
            try FileManager.default.createDirectory(
                at: directory,
                withIntermediateDirectories: false,
                attributes: [.posixPermissions: 0o700]
            )
        } catch {
            setPhase(.failed, "Could not create a private folder for the mount.")
            return
        }

        let process = Process()
        process.executableURL = cli
        process.arguments = ["mount", object, directory.path]
        process.standardInput = FileHandle.nullDevice

        do {
            try process.run()
        } catch {
            removeEmptyDirectory(directory)
            setPhase(.failed, "Could not start the bundled command-line tool.")
            return
        }

        session = Session(directory: directory, mountProcess: process)
        setPhase(.mounting, "Waiting for the drive to become available.")
        let timer = Timer(timeInterval: 0.25, repeats: true) { [weak self] _ in
            Task { @MainActor in self?.refresh() }
        }
        self.timer = timer
        RunLoop.main.add(timer, forMode: .common)
    }

    func openInFinder() {
        guard phase == .mounted, let session, isMounted(session.directory) == true else {
            refresh()
            return
        }
        if !NSWorkspace.shared.open(session.directory) {
            status = "Finder could not open the mounted folder."
        }
    }

    func unmount() {
        guard session != nil, phase != .unmounting else { return }
        setPhase(.unmounting, "Waiting for the drive to unmount.")
        refresh()
    }

    func prepareToQuit() -> NSApplication.TerminateReply {
        guard session != nil else { return .terminateNow }
        if quitDeadline == nil {
            quitDeadline = ProcessInfo.processInfo.systemUptime + 12
            Task { @MainActor in self.unmount() }
        }
        return .terminateLater
    }

    private func refresh() {
        defer {
            if let deadline = quitDeadline, ProcessInfo.processInfo.systemUptime >= deadline {
                status = "The drive is still busy. Close the video and any Finder preview, then try quitting again."
                replyToQuit(allowed: false)
            }
        }

        guard let session, let mounted = isMounted(session.directory) else { return }

        if let command = session.unmountProcess {
            guard !command.isRunning else { return }
            session.unmountProcess = nil
            if mounted {
                unmountFailed()
                return
            }
        }

        switch phase {
        case .mounting:
            if mounted {
                setPhase(.mounted, "The read-only drive is ready. Open the video in Finder.")
            } else if !session.mountProcess.isRunning {
                finish(.failed, "The drive did not mount. Check macFUSE and the AWS environment variables. See Terminal for details.")
            }
        case .mounted:
            if !mounted {
                if !session.mountProcess.isRunning && session.mountProcess.terminationStatus != 0 {
                    finish(.failed, "The drive disconnected. Check the command output in Terminal.")
                } else {
                    setPhase(.unmounting, "The drive was detached. Waiting for the process to exit.")
                    session.stopMountProcess()
                }
            } else if !session.mountProcess.isRunning {
                status = "The mount process exited. Unmount the drive to clear it."
            }
        case .unmounting:
            if mounted {
                startUnmount(session)
            } else if session.mountProcess.isRunning {
                session.stopMountProcess()
            } else {
                finish(.idle, "The drive is unmounted.")
            }
        case .idle, .failed:
            break
        }
    }

    private func startUnmount(_ session: Session) {
        let command = Process()
        command.executableURL = URL(fileURLWithPath: "/sbin/umount")
        command.arguments = [session.directory.path]
        command.standardInput = FileHandle.nullDevice
        do {
            try command.run()
            session.unmountProcess = command
        } catch {
            unmountFailed()
        }
    }

    private func unmountFailed() {
        setPhase(.mounted, "The drive is still mounted. Close the video and any Finder preview, then try unmounting again.")
        replyToQuit(allowed: false)
    }

    private func isMounted(_ directory: URL) -> Bool? {
        var mounts: UnsafeMutablePointer<statfs>?
        let count = getmntinfo(&mounts, Int32(MNT_NOWAIT))
        guard count > 0, let mounts else { return nil }

        return (0..<Int(count)).contains { index in
            var name = mounts[index].f_mntonname
            let path = withUnsafeBytes(of: &name) { bytes in
                String(decoding: bytes.prefix(while: { $0 != 0 }), as: UTF8.self)
            }
            return path == directory.path
        }
    }

    private func finish(_ phase: Phase, _ status: String) {
        if let session {
            removeEmptyDirectory(session.directory)
        }
        session = nil
        timer?.invalidate()
        timer = nil
        setPhase(phase, status)
        replyToQuit(allowed: true)
    }

    private func removeEmptyDirectory(_ directory: URL) {
        directory.withUnsafeFileSystemRepresentation { path in
            if let path {
                _ = Darwin.rmdir(path)
            }
        }
    }

    private func replyToQuit(allowed: Bool) {
        guard quitDeadline != nil else { return }
        quitDeadline = nil
        NSApp.reply(toApplicationShouldTerminate: allowed)
    }

    private func setPhase(_ phase: Phase, _ status: String) {
        self.phase = phase
        self.status = status
    }
}
