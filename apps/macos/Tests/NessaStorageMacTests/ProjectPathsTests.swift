import Foundation
import XCTest
@testable import NessaStorage
import NessaStorageDomain

final class ProjectPathsTests: XCTestCase {
    func testProjectPathsArePrivateStableAndIsolatedByRemoteIdentity() throws {
        let home = try makeProjectTestHome()
        let profile = try makeProjectProfile()
        let paths = try ProjectPaths(profile, home: home)
        let reservation = try paths.reserve { true }
        defer { reservation.release() }

        let projectDirectory = paths.journal.deletingLastPathComponent()
        let projectsDirectory = projectDirectory.deletingLastPathComponent()
        let appDirectory = projectsDirectory.deletingLastPathComponent()
        for directory in [appDirectory, projectsDirectory, projectDirectory, paths.mount] {
            let attributes = try FileManager.default.attributesOfItem(atPath: directory.path)
            XCTAssertEqual(attributes[.type] as? FileAttributeType, .typeDirectory)
            XCTAssertEqual((attributes[.posixPermissions] as? NSNumber)?.intValue, 0o700)
        }

        let reopened = try ProjectPaths(profile, home: home)
        XCTAssertEqual(reopened.journal, paths.journal)
        XCTAssertEqual(reopened.mount, paths.mount)

        let distinctProfiles = try [
            makeProjectProfile(provider: .r2(accountID: String(repeating: "0", count: 32), jurisdiction: .eu)),
            makeProjectProfile(bucket: "other-bucket"),
            makeProjectProfile(prefix: "other/cut"),
        ]
        let otherJournals = try distinctProfiles.map { try ProjectPaths($0, home: home).journal }
        XCTAssertEqual(Set(otherJournals + [paths.journal]).count, distinctProfiles.count + 1)
    }

    func testInstallationAgentPersistsAndFitsTheRustAuthorContract() throws {
        let home = try makeProjectTestHome()
        let initial = try ProjectPaths(makeProjectProfile(), home: home)
        let agent = try initial.agentName()
        let reopened = try ProjectPaths(makeProjectProfile(prefix: "other/cut"), home: home)
        let otherInstallation = try ProjectPaths(makeProjectProfile(), home: makeProjectTestHome())

        let allowed = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-".utf8
        XCTAssertTrue((1...32).contains(agent.utf8.count))
        XCTAssertTrue(agent.utf8.allSatisfy { allowed.contains($0) })
        XCTAssertNotEqual(agent, ".")
        XCTAssertNotEqual(agent, "..")
        XCTAssertEqual(try reopened.agentName(), agent)
        XCTAssertNotEqual(try otherInstallation.agentName(), agent)
    }

    func testApplicationSupportSymlinkIsRefused() throws {
        let home = try makeProjectTestHome()
        let library = home.appendingPathComponent("Library", isDirectory: true)
        let support = library.appendingPathComponent("Application Support", isDirectory: false)
        let destination = try makeProjectTestHome()
        let files = FileManager.default
        try files.removeItem(at: support)
        try files.createSymbolicLink(atPath: support.path, withDestinationPath: destination.path)

        XCTAssertThrowsError(try ProjectPaths(makeProjectProfile(), home: home)) { error in
            XCTAssertTrue(error is ProjectPathFailure)
        }
        XCTAssertEqual(try files.destinationOfSymbolicLink(atPath: support.path), destination.path)
        XCTAssertEqual(try files.contentsOfDirectory(atPath: destination.path), ["Library"])
    }

    func testUnsafeMountEntriesAreRefusedAndPreserved() throws {
        let home = try makeProjectTestHome()
        let paths = try ProjectPaths(makeProjectProfile(), home: home)
        let files = FileManager.default
        let destination = try makeProjectTestHome()
        let entry = URL(fileURLWithPath: paths.mount.path, isDirectory: false)
        try files.createSymbolicLink(atPath: entry.path, withDestinationPath: destination.path)

        XCTAssertThrowsError(try paths.reserve { true }) { error in
            XCTAssertTrue(error is ProjectPathFailure)
        }
        XCTAssertEqual(try files.destinationOfSymbolicLink(atPath: paths.mount.path), destination.path)
        XCTAssertEqual(try files.contentsOfDirectory(atPath: destination.path), ["Library"])
        try files.removeItem(at: entry)

        let fixture = Data("fixture".utf8)
        try fixture.write(to: entry)
        XCTAssertThrowsError(try paths.reserve { true }) { error in
            XCTAssertTrue(error is ProjectPathFailure)
        }
        XCTAssertEqual(try Data(contentsOf: entry), fixture)
        try files.removeItem(at: entry)

        try files.createDirectory(
            at: paths.mount,
            withIntermediateDirectories: false,
            attributes: [.posixPermissions: 0o700]
        )
        try files.setAttributes([.posixPermissions: 0o750], ofItemAtPath: paths.mount.path)
        XCTAssertThrowsError(try paths.reserve { true }) { error in
            XCTAssertTrue(error is ProjectPathFailure)
        }
        try files.setAttributes([.posixPermissions: 0o700], ofItemAtPath: paths.mount.path)

        let occupant = paths.mount.appendingPathComponent("existing.txt")
        try fixture.write(to: occupant)
        XCTAssertThrowsError(try paths.reserve { true })
        XCTAssertEqual(try Data(contentsOf: occupant), fixture)
    }

    func testReservationRefusesAnUnavailableMountAndConcurrentReservation() throws {
        let paths = try ProjectPaths(makeProjectProfile(), home: makeProjectTestHome())
        XCTAssertThrowsError(try paths.reserve { false })
        XCTAssertFalse(FileManager.default.fileExists(atPath: paths.mount.path))

        let reservation = try paths.reserve { true }
        XCTAssertEqual(reservation.directory, paths.mount)
        XCTAssertThrowsError(try paths.reserve {
            XCTFail("A contended reservation reached mount observation")
            return true
        })
        reservation.release()

        let next = try paths.reserve { true }
        defer { next.release() }
        XCTAssertEqual(next.directory, paths.mount)
    }
}

extension XCTestCase {
    func makeProjectTestHome() throws -> URL {
        let files = FileManager.default
        let home = files.temporaryDirectory.resolvingSymlinksInPath()
            .appendingPathComponent("nessa-storage-native-\(UUID().uuidString)", isDirectory: true)
        let library = home.appendingPathComponent("Library", isDirectory: true)
        let support = library.appendingPathComponent("Application Support", isDirectory: true)

        try files.createDirectory(at: home, withIntermediateDirectories: false, attributes: [.posixPermissions: 0o700])
        addTeardownBlock { try FileManager.default.removeItem(at: home) }

        for directory in [library, support] {
            try files.createDirectory(
                at: directory,
                withIntermediateDirectories: false,
                attributes: [.posixPermissions: 0o700]
            )
        }
        return home
    }
}

func makeProjectProfile(
    provider: ProjectProvider = .railway,
    bucket: String = "fixture-bucket",
    prefix: String = "drafts/cut",
    cacheMiB: String = "48",
    accessKeyID: String = "fixture-key",
    secretAccessKey: String = "fixture-secret"
) throws -> ProjectProfile {
    try ProjectProfile(
        provider: provider,
        bucket: bucket,
        prefix: prefix,
        cacheMiB: cacheMiB,
        accessKeyID: accessKeyID,
        secretAccessKey: secretAccessKey
    )
}
