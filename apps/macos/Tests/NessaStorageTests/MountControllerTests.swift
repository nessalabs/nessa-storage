import Foundation
import XCTest
import NessaStorageApplication
import NessaStorageDomain

final class MountControllerTests: XCTestCase {
    func testFailedLaunchRemovesDirectoryAndLeavesQuitAvailable() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            effects.failMountLaunch = true
            let controller = MountController(effects: effects)

            controller.start(object: "s3://bucket/video.mov")

            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertEqual(effects.removedDirectories, [effects.directory])
            XCTAssertNil(effects.poll)
            XCTAssertEqual(controller.prepareToQuit(), .now)
        }
    }

    func testUnrepresentableArgumentHasNoEffectsAndAllowsUnicodeRetry() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)

            controller.start(object: "s3://bucket/video.mov\u{0}suffix")

            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertEqual(controller.state.status, .argumentUnrepresentable)
            XCTAssertEqual(effects.createdDirectoryCount, 0)
            XCTAssertTrue(effects.mountRequests.isEmpty)
            XCTAssertTrue(effects.removedDirectories.isEmpty)
            XCTAssertNil(effects.poll)

            let object = "s3://bucket/cafe\u{301}/映像🎞.mov"
            controller.start(object: object)

            XCTAssertEqual(controller.state.phase, .mounting)
            XCTAssertEqual(effects.createdDirectoryCount, 1)
            XCTAssertEqual(effects.mountRequests.map { Array($0.object.utf8) }, [Array(object.utf8)])
        }
    }

    func testNonemptyObjectReachesCLIAndExitBeforeMountFails() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            let object = "s3://bucket/prefix/.."
            var statuses: [MountStatus] = []
            controller.onStateChange = { statuses.append($0.status) }

            controller.start(object: "")
            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertTrue(effects.mountRequests.isEmpty)

            controller.start(object: object)
            XCTAssertEqual(effects.mountRequests.map { $0.object }, [object])
            XCTAssertEqual(effects.mountRequests.map { $0.directory }, [effects.directory])
            XCTAssertEqual(controller.state.phase, .mounting)

            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()

            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertEqual(effects.removedDirectories, [effects.directory])
            XCTAssertEqual(effects.poll?.isActive, false)
            XCTAssertEqual(statuses, [.mounting, .mountFailed])
        }
    }

    func testFinderOpensAfterMountAndManualUnmountCleansUp() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)

            controller.start(object: "s3://bucket/video.mov")
            controller.openInFinder()
            XCTAssertEqual(controller.state.phase, .mounting)
            XCTAssertTrue(effects.finderDirectories.isEmpty)

            effects.mounted = true
            effects.poll?.tick()
            controller.openInFinder()
            XCTAssertEqual(controller.state.phase, .mounted)
            XCTAssertEqual(effects.finderDirectories, [effects.directory])

            controller.unmount()
            XCTAssertEqual(controller.state.phase, .unmounting)
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])
            XCTAssertTrue(effects.removedDirectories.isEmpty)

            effects.mounted = false
            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(effects.mountProcess.terminateCount, 1)
            XCTAssertEqual(controller.state.phase, .unmounting)

            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertEqual(effects.removedDirectories, [effects.directory])
            XCTAssertEqual(effects.poll?.isActive, false)
        }
    }

    func testBusyUnmountCancelsQuitAndRetryAllowsQuit() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            controller.start(object: "s3://bucket/video.mov")
            effects.mounted = true
            effects.poll?.tick()

            XCTAssertEqual(controller.prepareToQuit(), .afterUnmount)
            XCTAssertTrue(effects.quitReplies.isEmpty)
            effects.poll?.tick()
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])
            effects.unmountProcesses.last?.state = .exited(success: false)
            effects.poll?.tick()

            XCTAssertEqual(controller.state.phase, .mounted)
            XCTAssertEqual(effects.quitReplies, [false])
            XCTAssertTrue(effects.removedDirectories.isEmpty)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)

            XCTAssertEqual(controller.prepareToQuit(), .afterUnmount)
            effects.poll?.tick()
            XCTAssertEqual(effects.unmountDirectories, [effects.directory, effects.directory])
            effects.mounted = false
            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()

            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertEqual(effects.quitReplies, [false, true])
            XCTAssertEqual(effects.removedDirectories, [effects.directory])
        }
    }

    func testUnavailableMountTableDelaysUnmountUntilObservationRecovers() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            controller.start(object: "s3://bucket/video.mov")
            effects.mounted = true
            effects.poll?.tick()

            effects.mounted = nil
            controller.unmount()
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .unmounting)
            XCTAssertTrue(effects.unmountDirectories.isEmpty)
            XCTAssertTrue(effects.removedDirectories.isEmpty)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)

            effects.mounted = true
            effects.poll?.tick()
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])

            effects.mounted = false
            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertEqual(effects.removedDirectories, [effects.directory])
        }
    }

    func testQuitTimeoutKeepsSessionForPendingUnmount() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            controller.start(object: "s3://bucket/video.mov")
            effects.mounted = true
            effects.poll?.tick()

            effects.uptime = 100
            XCTAssertEqual(controller.prepareToQuit(), .afterUnmount)
            effects.poll?.tick()

            effects.uptime = 111
            effects.poll?.tick()
            XCTAssertTrue(effects.quitReplies.isEmpty)

            effects.uptime = 112
            effects.poll?.tick()
            XCTAssertEqual(effects.quitReplies, [false])
            XCTAssertEqual(controller.state.phase, .unmounting)
            XCTAssertEqual(controller.state.status, .quitTimedOut)
            XCTAssertTrue(effects.removedDirectories.isEmpty)
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])
        }
    }
}

@MainActor
private final class FakeLauncherEffects: LauncherEffects {
    let directory = URL(fileURLWithPath: "/test/mount", isDirectory: true)
    let mountProcess = FakeLauncherProcess()
    var uptime: TimeInterval = 0
    var mounted: Bool? = false
    var failMountLaunch = false
    private(set) var poll: FakeMountPoll?
    private(set) var createdDirectoryCount = 0
    private(set) var mountRequests: [(object: String, directory: URL)] = []
    private(set) var unmountDirectories: [URL] = []
    private(set) var unmountProcesses: [FakeLauncherProcess] = []
    private(set) var removedDirectories: [URL] = []
    private(set) var finderDirectories: [URL] = []
    private(set) var quitReplies: [Bool] = []

    func makeMountDirectory() throws -> URL {
        createdDirectoryCount += 1
        return directory
    }

    func removeEmptyDirectory(_ directory: URL) {
        removedDirectories.append(directory)
    }

    func startMount(object: String, at directory: URL) throws -> any LauncherProcess {
        mountRequests.append((object, directory))
        if failMountLaunch { throw CocoaError(.fileNoSuchFile) }
        return mountProcess
    }

    func startUnmount(at directory: URL) throws -> any LauncherProcess {
        let process = FakeLauncherProcess()
        unmountDirectories.append(directory)
        unmountProcesses.append(process)
        return process
    }

    func isMounted(_ directory: URL) -> Bool? { mounted }

    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll {
        let poll = FakeMountPoll(action: action)
        self.poll = poll
        return poll
    }

    func openInFinder(_ directory: URL) -> Bool {
        finderDirectories.append(directory)
        return true
    }

    func replyToQuit(allowed: Bool) {
        quitReplies.append(allowed)
    }
}

@MainActor
private final class FakeLauncherProcess: LauncherProcess {
    var state: LauncherProcessState = .running
    private(set) var terminateCount = 0

    func terminate() {
        terminateCount += 1
    }
}

@MainActor
private final class FakeMountPoll: MountPoll {
    private let action: @MainActor @Sendable () -> Void
    private(set) var isActive = true

    init(action: @escaping @MainActor @Sendable () -> Void) {
        self.action = action
    }

    func tick() {
        if isActive { action() }
    }

    func invalidate() {
        isActive = false
    }
}
