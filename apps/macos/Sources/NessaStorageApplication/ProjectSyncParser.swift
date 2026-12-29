import Foundation
import NessaStorageDomain

package struct ProjectSyncParser: Sendable {
    private struct Record: Decodable {
        let sync: String
        let volume: [UInt8]?
    }

    private static let maximumLineBytes = 1024
    private var line: [UInt8] = []
    private var droppingLine = false
    package private(set) var attached = false
    package private(set) var attachmentVolume: Data?
    package private(set) var status: ProjectSyncStatus?
    package private(set) var conflictDetected = false

    package init() {}

    package mutating func append(_ bytes: Data) {
        for byte in bytes {
            if byte == 0x0a {
                if !droppingLine { updateStatus() }
                line.removeAll(keepingCapacity: true)
                droppingLine = false
            } else if !droppingLine {
                if line.count == Self.maximumLineBytes {
                    line.removeAll(keepingCapacity: true)
                    droppingLine = true
                } else {
                    line.append(byte)
                }
            }
        }
    }

    package func matchesAttachment(_ observedVolume: Data, requiresVolume: Bool) -> Bool {
        guard attached else { return false }
        if let attachmentVolume { return attachmentVolume == observedVolume }
        return !requiresVolume
    }

    private mutating func updateStatus() {
        guard let record = try? JSONDecoder().decode(Record.self, from: Data(line)) else { return }
        switch record.sync {
        case "attached" where !attached:
            if let volume = record.volume {
                guard volume.count == 8 else { return }
                attachmentVolume = Data(volume)
            }
            attached = true
        case "connected": status = .connected
        case "retrying": status = .retrying
        case "conflict": conflictDetected = true
        default: break
        }
    }
}
