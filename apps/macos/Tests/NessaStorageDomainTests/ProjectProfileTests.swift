import NessaStorageDomain
import XCTest

final class ProjectProfileTests: XCTestCase {
    func testEndpointsAndCacheBudget() throws {
        let accountID = "0123456789ABCDEF0123456789ABCDEF"
        for (jurisdiction, suffix) in [(R2Jurisdiction.standard, ""), (.eu, ".eu"), (.fedramp, ".fedramp")] {
            let profile = try self.profile(provider: .r2(accountID: accountID, jurisdiction: jurisdiction))
            XCTAssertEqual(profile.provider.endpoint, "https://\(accountID.lowercased())\(suffix).r2.cloudflarestorage.com")
            XCTAssertEqual(profile.provider.region, "auto")
            XCTAssertEqual(profile.cacheMiB, 48)
        }
        XCTAssertEqual(try profile(cache: "0").cacheMiB, 0)
        XCTAssertEqual(try profile(cache: "1024").cacheMiB, 1024)
        XCTAssertEqual(try profile().provider.endpoint, "https://t3.storageapi.dev")
    }

    func testProfileRejectsMissingOrUnrepresentableInput() throws {
        for cache in ["-1", "+1", "1.0", " 1", "1025", "99999999999999999999999999"] {
            XCTAssertThrowsError(try profile(cache: cache)) { XCTAssertEqual($0 as? ProjectProfileError, .cacheMiB) }
        }
        XCTAssertThrowsError(try profile(provider: .r2(accountID: "not-a-hex-account", jurisdiction: .eu))) {
            XCTAssertEqual($0 as? ProjectProfileError, .accountID)
        }
        XCTAssertThrowsError(try profile(bucket: "bucket/\u{301}path")) {
            XCTAssertEqual($0 as? ProjectProfileError, .bucket)
        }
        XCTAssertThrowsError(try profile(prefix: "")) { XCTAssertEqual($0 as? ProjectProfileError, .prefix) }
        XCTAssertThrowsError(try profile(key: " ")) { XCTAssertEqual($0 as? ProjectProfileError, .accessKeyID) }
        XCTAssertThrowsError(try profile(secret: "abc\u{0}def")) {
            XCTAssertEqual($0 as? ProjectProfileError, .secretAccessKey)
        }
    }

    func testProjectPrefixReachesRustWithoutURLOrUnicodeNormalization() throws {
        let prefix = "project/cafe\u{301}/映像/%2e"
        let profile = try self.profile(prefix: prefix)
        XCTAssertEqual(Array(profile.projectURI.utf8), Array("s3://bucket/\(prefix)".utf8))
        let composed = try self.profile(prefix: "project/caf\u{e9}/映像/%2e")
        XCTAssertNotEqual(composed.summary, profile.summary)
    }

    private func profile(
        provider: ProjectProvider = .railway,
        bucket: String = "bucket",
        prefix: String = "project",
        cache: String = "",
        key: String = "example-key",
        secret: String = "example-secret"
    ) throws -> ProjectProfile {
        try ProjectProfile(
            provider: provider, bucket: bucket, prefix: prefix, cacheMiB: cache,
            accessKeyID: key, secretAccessKey: secret
        )
    }
}
