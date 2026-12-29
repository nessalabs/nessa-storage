package enum R2Jurisdiction: String, CaseIterable, Hashable {
    case standard, eu, fedramp
}

package enum ProjectProvider: Equatable {
    case r2(accountID: String, jurisdiction: R2Jurisdiction)
    case railway

    package var endpoint: String {
        switch self {
        case let .r2(accountID, jurisdiction):
            let suffix = jurisdiction == .standard ? "" : ".\(jurisdiction.rawValue)"
            return "https://\(accountID)\(suffix).r2.cloudflarestorage.com"
        case .railway:
            return "https://t3.storageapi.dev"
        }
    }

    package var region: String { "auto" }

    fileprivate func validated() throws -> ProjectProvider {
        guard case let .r2(accountID, jurisdiction) = self else { return self }
        guard accountID.utf8.count == 32, accountID.utf8.allSatisfy(Self.isHex) else {
            throw ProjectProfileError.accountID
        }
        return .r2(accountID: accountID.lowercased(), jurisdiction: jurisdiction)
    }

    private static func isHex(_ byte: UInt8) -> Bool {
        (48...57).contains(byte) || (65...70).contains(byte) || (97...102).contains(byte)
    }
}

package enum ProjectProfileError: Error, Equatable {
    case accountID, bucket, prefix, cacheMiB, accessKeyID, secretAccessKey
}

package struct ProjectSummary: Equatable {
    package let provider: ProjectProvider
    package let bucket: String
    package let prefix: String
    package let cacheMiB: Int

    package static func == (lhs: ProjectSummary, rhs: ProjectSummary) -> Bool {
        lhs.provider == rhs.provider && lhs.cacheMiB == rhs.cacheMiB
            && lhs.bucket.utf8.elementsEqual(rhs.bucket.utf8)
            && lhs.prefix.utf8.elementsEqual(rhs.prefix.utf8)
    }
}

package struct ProjectCredentials {
    package let accessKeyID: String
    package let secretAccessKey: String
}

package struct ProjectProfile {
    package static let defaultCacheMiB = 48
    package static let cacheMiBRange = 0...1024

    package let summary: ProjectSummary
    package let credentials: ProjectCredentials

    package var provider: ProjectProvider { summary.provider }
    package var bucket: String { summary.bucket }
    package var prefix: String { summary.prefix }
    package var cacheMiB: Int { summary.cacheMiB }
    package var projectURI: String { "s3://\(bucket)/\(prefix)" }

    package init(
        provider: ProjectProvider,
        bucket: String,
        prefix: String,
        cacheMiB: String,
        accessKeyID: String,
        secretAccessKey: String
    ) throws {
        let provider = try provider.validated()
        guard Self.present(bucket), !bucket.utf8.contains(47) else { throw ProjectProfileError.bucket }
        guard !prefix.isEmpty, !prefix.utf8.contains(0) else { throw ProjectProfileError.prefix }
        guard Self.present(accessKeyID) else { throw ProjectProfileError.accessKeyID }
        guard Self.present(secretAccessKey) else { throw ProjectProfileError.secretAccessKey }

        let cache = cacheMiB.isEmpty ? Self.defaultCacheMiB : Int(cacheMiB)
        guard let cache,
              cacheMiB.utf8.allSatisfy({ (48...57).contains($0) }),
              Self.cacheMiBRange.contains(cache) else {
            throw ProjectProfileError.cacheMiB
        }

        summary = ProjectSummary(provider: provider, bucket: bucket, prefix: prefix, cacheMiB: cache)
        credentials = ProjectCredentials(accessKeyID: accessKeyID, secretAccessKey: secretAccessKey)
    }

    private static func present(_ value: String) -> Bool {
        !value.utf8.contains(0) && value.contains { !$0.isWhitespace }
    }
}
