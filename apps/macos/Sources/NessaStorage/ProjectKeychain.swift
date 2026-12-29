import CoreFoundation
import Foundation
import NessaStorageDomain
import Security

struct ProjectKeychainFailure: Error {}

struct ProjectKeychain {
    private struct StoredProfile: Codable {
        private enum Provider: Codable {
            case r2(accountID: String, jurisdiction: String)
            case railway
        }

        private let provider: Provider
        private let bucket: String
        private let prefix: String
        private let cacheMiB: String
        private let accessKeyID: String
        private let secretAccessKey: String

        init(_ profile: ProjectProfile) {
            switch profile.provider {
            case let .r2(accountID, jurisdiction):
                provider = .r2(accountID: accountID, jurisdiction: jurisdiction.rawValue)
            case .railway:
                provider = .railway
            }
            bucket = profile.bucket
            prefix = profile.prefix
            cacheMiB = String(profile.cacheMiB)
            accessKeyID = profile.credentials.accessKeyID
            secretAccessKey = profile.credentials.secretAccessKey
        }

        func profile() throws -> ProjectProfile {
            let resolvedProvider: ProjectProvider
            switch provider {
            case let .r2(accountID, rawJurisdiction):
                guard let jurisdiction = R2Jurisdiction(rawValue: rawJurisdiction) else {
                    throw ProjectKeychainFailure()
                }
                resolvedProvider = .r2(accountID: accountID, jurisdiction: jurisdiction)
            case .railway:
                resolvedProvider = .railway
            }
            return try ProjectProfile(
                provider: resolvedProvider,
                bucket: bucket,
                prefix: prefix,
                cacheMiB: cacheMiB,
                accessKeyID: accessKeyID,
                secretAccessKey: secretAccessKey
            )
        }
    }

    private let item: [String: Any] = [
        kSecClass as String: kSecClassGenericPassword,
        kSecAttrService as String: "com.nessalabs.nessa-storage",
        kSecAttrAccount as String: "remembered-project",
        kSecAttrSynchronizable as String: false,
    ]

    func load() throws -> ProjectProfile? {
        var query = item
        query[kSecMatchLimit as String] = kSecMatchLimitOne
        query[kSecReturnData as String] = true
        var result: CFTypeRef?
        let status = SecItemCopyMatching(query as CFDictionary, &result)
        if status == errSecItemNotFound { return nil }
        guard status == errSecSuccess, let data = result as? Data else {
            throw ProjectKeychainFailure()
        }
        do {
            return try JSONDecoder().decode(StoredProfile.self, from: data).profile()
        } catch {
            throw ProjectKeychainFailure()
        }
    }

    func store(_ profile: ProjectProfile) throws {
        let data: Data
        do {
            data = try JSONEncoder().encode(StoredProfile(profile))
        } catch {
            throw ProjectKeychainFailure()
        }

        let update = [kSecValueData as String: data] as CFDictionary
        var status = SecItemUpdate(item as CFDictionary, update)
        if status == errSecItemNotFound {
            var attributes = item
            attributes[kSecValueData as String] = data
            status = SecItemAdd(attributes as CFDictionary, nil)
            if status == errSecDuplicateItem {
                status = SecItemUpdate(item as CFDictionary, update)
            }
        }
        guard status == errSecSuccess else { throw ProjectKeychainFailure() }
    }

    func remove() throws {
        let status = SecItemDelete(item as CFDictionary)
        guard status == errSecSuccess || status == errSecItemNotFound else {
            throw ProjectKeychainFailure()
        }
    }
}
