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
struct MacLauncherEffects: LauncherEffects {
    var uptime: TimeInterval {
        ProcessInfo.processInfo.systemUptime
    }

    func makeMountDirectory() throws -> URL {
        let directory = FileManager.default.temporaryDirectory.resolvingSymlinksInPath()
            .appendingPathComponent("nessa-storage-\(UUID().uuidString)", isDirectory: true)
        try FileManager.default.createDirectory(
            at: directory,
            withIntermediateDirectories: false,
            attributes: [.posixPermissions: 0o700]
        )
        return directory
    }

    func removeEmptyDirectory(_ directory: URL) {
        directory.withUnsafeFileSystemRepresentation { path in
            if let path {
                _ = Darwin.rmdir(path)
            }
        }
    }

    func startMount(object: String, at directory: URL) throws -> any LauncherProcess {
        guard let cli = Bundle.main.url(forAuxiliaryExecutable: "nessa-storage") else {
            throw MissingMountExecutable()
        }
        return try launch(cli, arguments: ["mount", object, directory.path])
    }

    func startUnmount(at directory: URL) throws -> any LauncherProcess {
        try launch(URL(fileURLWithPath: "/sbin/umount"), arguments: [directory.path])
    }

    private func launch(_ executable: URL, arguments: [String]) throws -> Process {
        let process = Process()
        process.executableURL = executable
        process.arguments = arguments
        process.standardInput = FileHandle.nullDevice
        try process.run()
        return process
    }

    func isMounted(_ directory: URL) -> Bool? {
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

    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll {
        let timer = Timer(timeInterval: 0.25, repeats: true) { _ in
            Task { @MainActor in action() }
        }
        RunLoop.main.add(timer, forMode: .common)
        return timer
    }

    func openInFinder(_ directory: URL) -> Bool {
        NSWorkspace.shared.open(directory)
    }

    func replyToQuit(allowed: Bool) {
        NSApp.reply(toApplicationShouldTerminate: allowed)
    }
}
