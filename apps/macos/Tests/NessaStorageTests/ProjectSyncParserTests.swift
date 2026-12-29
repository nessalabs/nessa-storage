import Foundation
import XCTest
import NessaStorageApplication

final class ProjectSyncParserTests: XCTestCase {
    func testWaitsForCompleteRecords() {
        var parser = ProjectSyncParser()
        parser.append(Data("{\"sync\":\"conne".utf8))
        XCTAssertNil(parser.status)

        parser.append(Data("cted\"}\n".utf8))
        XCTAssertEqual(parser.status, .connected)

        parser.append(Data("{\"sync\":\"retrying\"}\n".utf8))
        XCTAssertEqual(parser.status, .retrying)
    }

    func testAttachmentIsIndependentOfConnectivity() {
        var parser = ProjectSyncParser()
        parser.append(Data("{\"sync\":\"attached\"}\n".utf8))
        XCTAssertTrue(parser.attached)
        XCTAssertNil(parser.status)

        parser.append(Data("{\"sync\":\"retrying\"}\n".utf8))
        XCTAssertTrue(parser.attached)
        XCTAssertEqual(parser.status, .retrying)
    }

    func testFSKitAttachmentRequiresTheReportedNativeIdentity() {
        var parser = ProjectSyncParser()
        let expected = Data([0, 1, 2, 3, 4, 5, 128, 255])
        let replacement = Data([0, 1, 2, 3, 4, 5, 128, 254])
        parser.append(Data("{\"sync\":\"attached\",\"volume\":[0,1,2,3,4,5,128,255]".utf8))
        XCTAssertFalse(parser.matchesAttachment(expected, requiresVolume: true))

        parser.append(Data("}\n".utf8))
        XCTAssertEqual(parser.attachmentVolume, expected)
        XCTAssertTrue(parser.matchesAttachment(expected, requiresVolume: true))
        XCTAssertFalse(parser.matchesAttachment(replacement, requiresVolume: true))

        parser.append(Data("{\"sync\":\"attached\",\"volume\":[0,1,2,3,4,5,128,254]}\n".utf8))
        XCTAssertFalse(parser.matchesAttachment(replacement, requiresVolume: true))
    }

    func testFSKitRejectsMissingOrInvalidIdentityWhileOrdinaryAttachmentStillWorks() {
        var parser = ProjectSyncParser()
        let observed = Data(repeating: 0, count: 8)
        parser.append(Data("{\"sync\":\"attached\",\"volume\":[0,0,0,0,0,0,0]}\n".utf8))
        parser.append(Data("{\"sync\":\"attached\",\"volume\":[0,0,0,0,0,0,0,256]}\n".utf8))
        XCTAssertFalse(parser.attached)

        parser.append(Data("{\"sync\":\"attached\"}\n".utf8))
        XCTAssertTrue(parser.matchesAttachment(observed, requiresVolume: false))
        XCTAssertFalse(parser.matchesAttachment(observed, requiresVolume: true))
    }

    func testPreservesConflictAcrossCoalescedRecords() {
        var parser = ProjectSyncParser()
        parser.append(Data("{\"sync\":\"conflict\"}\n{\"sync\":\"connected\"}\n".utf8))
        XCTAssertEqual(parser.status, .connected)
        XCTAssertTrue(parser.conflictDetected)
    }

    func testIgnoresMalformedAndOverlongRecords() {
        var parser = ProjectSyncParser()
        parser.append(Data("{\"sync\":\"other\"}\nmalformed\n".utf8))
        parser.append(Data(String(repeating: " ", count: 2048).utf8))
        parser.append(Data("{\"sync\":\"conflict\"}\n{\"sync\":\"retrying\"}\n".utf8))
        XCTAssertEqual(parser.status, .retrying)
        XCTAssertFalse(parser.conflictDetected)
    }
}
