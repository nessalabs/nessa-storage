import Foundation
import XCTest
@testable import NessaStorage
import NessaStorageDomain

final class ProjectMountCommandTests: XCTestCase {
    func testRotatingCredentialsAndChangingCacheKeepJournalAndScopeChildInputs() throws {
        let home = try makeProjectTestHome()
        let temporaryDirectory = home.appendingPathComponent("scratch", isDirectory: true)
        let accountID = "0123456789abcdef0123456789abcdef"
        let prefix = "drafts/cut 1"
        let original = try makeProjectProfile(
            provider: .r2(accountID: accountID, jurisdiction: .eu),
            prefix: prefix
        )
        let rotated = try makeProjectProfile(
            provider: .r2(accountID: accountID, jurisdiction: .eu),
            prefix: prefix,
            cacheMiB: "96",
            accessKeyID: "rotated-key",
            secretAccessKey: "rotated-secret"
        )

        let paths = try ProjectPaths(original, home: home)
        let agent = try paths.agentName()
        let pending = Data("pending fixture".utf8)
        XCTAssertTrue(FileManager.default.createFile(
            atPath: paths.journal.path,
            contents: pending,
            attributes: [.posixPermissions: 0o600]
        ))
        let reopened = try ProjectPaths(rotated, home: home)
        XCTAssertEqual(reopened.journal, paths.journal)
        XCTAssertEqual(reopened.mount, paths.mount)
        XCTAssertEqual(try Data(contentsOf: reopened.journal), pending)

        let first = ProjectMountCommand(
            profile: original,
            journal: paths.journal,
            directory: paths.mount,
            agent: agent,
            home: home,
            temporaryDirectory: temporaryDirectory
        )
        let second = ProjectMountCommand(
            profile: rotated,
            journal: reopened.journal,
            directory: reopened.mount,
            agent: try reopened.agentName(),
            home: home,
            temporaryDirectory: temporaryDirectory
        )

        func expectedArguments(cacheMiB: String) -> [String] {
            var arguments = [
                "project", "mount", "s3://fixture-bucket/drafts/cut 1", paths.mount.path,
                "--agent", agent, "--journal", paths.journal.path,
                "--cache-mib", cacheMiB, "--sync-events", "--poll-ms", "2000",
            ]
            if #available(macOS 15.4, *) { arguments.append("--fskit") }
            return arguments
        }

        func expectedEnvironment(key: String, secret: String) -> [String: String] {
            [
                "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
                "HOME": home.path,
                "TMPDIR": temporaryDirectory.path,
                "AWS_ENDPOINT_URL": "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com",
                "AWS_REGION": "auto",
                "AWS_ACCESS_KEY_ID": key,
                "AWS_SECRET_ACCESS_KEY": secret,
            ]
        }

        XCTAssertEqual(first.arguments, expectedArguments(cacheMiB: "48"))
        XCTAssertEqual(second.arguments, expectedArguments(cacheMiB: "96"))
        XCTAssertEqual(first.environment, expectedEnvironment(key: "fixture-key", secret: "fixture-secret"))
        XCTAssertEqual(second.environment, expectedEnvironment(key: "rotated-key", secret: "rotated-secret"))
    }

    func testRailwayUsesItsOwnEndpointAndAcceptsZeroCache() throws {
        let home = try makeProjectTestHome()
        let profile = try makeProjectProfile(cacheMiB: "0")
        let paths = try ProjectPaths(profile, home: home)

        let command = ProjectMountCommand(
            profile: profile,
            journal: paths.journal,
            directory: paths.mount,
            agent: "fixture-agent",
            home: home,
            temporaryDirectory: home,
            useFSKit: false
        )

        XCTAssertEqual(command.environment["AWS_ENDPOINT_URL"], "https://t3.storageapi.dev")
        XCTAssertEqual(command.environment["AWS_REGION"], "auto")
        XCTAssertEqual(command.arguments.suffix(5), ["--cache-mib", "0", "--sync-events", "--poll-ms", "2000"])

        let fskit = ProjectMountCommand(
            profile: profile,
            journal: paths.journal,
            directory: paths.mount,
            agent: "fixture-agent",
            home: home,
            temporaryDirectory: home,
            useFSKit: true
        )
        XCTAssertEqual(fskit.arguments, command.arguments + ["--fskit"])
    }
}
