import CryptoKit
import Darwin
import Foundation
import NessaStorageApplication
import NessaStorageDomain

struct ProjectPathFailure: Error {}

struct ProjectPaths {
    let journal: URL
    let mount: URL
    private let directory: URL
    private let appDirectory: URL
    private let device: dev_t

    init(
        _ profile: ProjectProfile,
        home: URL = FileManager.default.homeDirectoryForCurrentUser.resolvingSymlinksInPath()
    ) throws {
        let homeInfo = try Self.directoryInfo(at: home, privateMode: false)
        let library = home.appendingPathComponent("Library", isDirectory: true)
        let support = library.appendingPathComponent("Application Support", isDirectory: true)
        _ = try Self.directoryInfo(at: library, privateMode: false, device: homeInfo.st_dev)
        let supportInfo = try Self.directoryInfo(at: support, privateMode: false, device: homeInfo.st_dev)
        device = supportInfo.st_dev

        appDirectory = support.appendingPathComponent("Nessa Storage", isDirectory: true)
        try Self.ensurePrivateDirectory(at: appDirectory, device: device)
        let projects = appDirectory.appendingPathComponent("Projects", isDirectory: true)
        try Self.ensurePrivateDirectory(at: projects, device: device)
        directory = projects.appendingPathComponent(Self.identifier(profile), isDirectory: true)
        try Self.ensurePrivateDirectory(at: directory, device: device)
        journal = directory.appendingPathComponent("project.pending", isDirectory: false)
        mount = directory.appendingPathComponent(Self.finderName(profile), isDirectory: true)
    }

    func reserve(mountAvailable: () -> Bool) throws -> ProjectMountReservation {
        let lock = directory.appendingPathComponent(".launcher-lock", isDirectory: false)
        let descriptor = try privateFile(at: lock)

        do {
            guard flock(descriptor, LOCK_EX | LOCK_NB) == 0,
                  mountAvailable() else {
                throw MountDirectoryOccupied()
            }

            try Self.ensurePrivateDirectory(at: mount, device: device)
            let identity = try Self.directoryInfo(at: mount, privateMode: true, device: device)
            try ProjectMountReservation.validateDirectory(at: mount, matching: identity)
            return ProjectMountReservation(directory: mount, identity: identity, lock: descriptor)
        } catch {
            _ = Darwin.close(descriptor)
            throw error
        }
    }

    func agentName() throws -> String {
        let file = appDirectory.appendingPathComponent(".installation", isDirectory: false)
        var info = stat()
        if Darwin.lstat(file.path, &info) != 0 {
            guard errno == ENOENT else { throw ProjectPathFailure() }
            try publishAgentIdentity(at: file)
        }

        let descriptor = try privateFile(at: file, flags: O_RDONLY)
        defer { _ = Darwin.close(descriptor) }
        var existing = [UInt8](repeating: 0, count: 37)
        let count = existing.withUnsafeMutableBytes { Darwin.read(descriptor, $0.baseAddress, $0.count) }
        guard count == 36, let identity = UUID(uuidString: String(decoding: existing.prefix(count), as: UTF8.self)) else {
            throw ProjectPathFailure()
        }

        let parent = Darwin.open(appDirectory.path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)
        guard parent >= 0 else { throw ProjectPathFailure() }
        defer { _ = Darwin.close(parent) }
        guard Darwin.fsync(parent) == 0 else { throw ProjectPathFailure() }
        return identity.uuidString.lowercased().replacingOccurrences(of: "-", with: "")
    }

    private func publishAgentIdentity(at file: URL) throws {
        let identity = UUID().uuidString.lowercased()
        let scratch = appDirectory.appendingPathComponent(".installation-\(identity)", isDirectory: false)
        let descriptor = try privateFile(at: scratch, flags: O_CREAT | O_EXCL | O_WRONLY)
        defer {
            _ = Darwin.close(descriptor)
            _ = Darwin.unlink(scratch.path)
        }

        let bytes = Array(identity.utf8)
        let written = bytes.withUnsafeBytes { Darwin.write(descriptor, $0.baseAddress, $0.count) }
        guard written == bytes.count, Darwin.fsync(descriptor) == 0 else { throw ProjectPathFailure() }
        guard Darwin.renamex_np(scratch.path, file.path, UInt32(RENAME_EXCL)) == 0 || errno == EEXIST else {
            throw ProjectPathFailure()
        }
    }

    private func privateFile(at url: URL, flags: Int32 = O_CREAT | O_RDWR) throws -> Int32 {
        let descriptor = Darwin.open(url.path, flags | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0o600)
        guard descriptor >= 0 else { throw ProjectPathFailure() }
        var info = stat()
        guard Darwin.fstat(descriptor, &info) == 0,
              info.st_uid == geteuid(),
              info.st_dev == device,
              info.st_nlink == 1,
              info.st_mode == mode_t(S_IFREG) | 0o600 else {
            _ = Darwin.close(descriptor)
            throw ProjectPathFailure()
        }
        return descriptor
    }

    private static func identifier(_ profile: ProjectProfile) -> String {
        var digest = SHA256()
        for value in [profile.provider.endpoint, profile.bucket, profile.prefix] {
            let bytes = Data(value.utf8)
            var size = UInt64(bytes.count).bigEndian
            withUnsafeBytes(of: &size) { digest.update(bufferPointer: $0) }
            digest.update(data: bytes)
        }
        return digest.finalize().map { String(format: "%02x", $0) }.joined()
    }

    private static func finderName(_ profile: ProjectProfile) -> String {
        let name = profile.prefix.split(separator: "/").last.map(String.init) ?? profile.bucket
        let readable = name.unicodeScalars.prefix(60).map { scalar in
            CharacterSet.alphanumerics.contains(scalar) || scalar == "-" || scalar == "_" ? String(scalar) : " "
        }.joined()
        let compact = readable.split(separator: " ").joined(separator: " ")
        return "Project - \(compact.isEmpty ? "Workspace" : compact)"
    }

    private static func ensurePrivateDirectory(at url: URL, device: dev_t) throws {
        if Darwin.mkdir(url.path, 0o700) != 0 && errno != EEXIST {
            throw ProjectPathFailure()
        }
        _ = try directoryInfo(at: url, privateMode: true, device: device)
    }

    private static func directoryInfo(at url: URL, privateMode: Bool, device: dev_t? = nil) throws -> stat {
        var info = stat()
        guard Darwin.lstat(url.path, &info) == 0,
              info.st_uid == geteuid(),
              info.st_mode & mode_t(S_IFMT) == mode_t(S_IFDIR),
              device == nil || info.st_dev == device else {
            throw ProjectPathFailure()
        }
        let permissions = info.st_mode & 0o7777
        guard privateMode ? permissions == 0o700 : permissions & 0o022 == 0 else {
            throw ProjectPathFailure()
        }
        return info
    }
}

final class ProjectMountReservation {
    let directory: URL
    private let identity: stat
    private var lock: Int32?

    init(directory: URL, identity: stat, lock: Int32) {
        self.directory = directory
        self.identity = identity
        self.lock = lock
    }

    deinit {
        release()
    }

    func release() {
        if let lock {
            self.lock = nil
            _ = Darwin.close(lock)
        }
    }

    func validateDirectory() throws {
        try Self.validateDirectory(at: directory, matching: identity)
    }

    fileprivate static func validateDirectory(at directory: URL, matching identity: stat) throws {
        let descriptor = Darwin.open(directory.path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)
        guard descriptor >= 0 else { throw ProjectPathFailure() }

        var info = stat()
        guard Darwin.fstat(descriptor, &info) == 0,
              info.st_dev == identity.st_dev,
              info.st_ino == identity.st_ino,
              info.st_uid == geteuid(),
              info.st_mode == mode_t(S_IFDIR) | 0o700,
              let entries = Darwin.fdopendir(descriptor) else {
            _ = Darwin.close(descriptor)
            throw ProjectPathFailure()
        }
        defer { _ = Darwin.closedir(entries) }

        errno = 0
        while let entry = Darwin.readdir(entries) {
            var name = entry.pointee.d_name
            let isDot = withUnsafeBytes(of: &name) { bytes in
                bytes.starts(with: [0x2e, 0]) || bytes.starts(with: [0x2e, 0x2e, 0])
            }
            guard isDot else { throw MountDirectoryOccupied() }
            errno = 0
        }
        guard errno == 0 else { throw ProjectPathFailure() }
    }
}
