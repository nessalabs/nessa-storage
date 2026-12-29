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
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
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
            XCTAssertTrue(effects.releasedDirectories.isEmpty)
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
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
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
            XCTAssertTrue(effects.releasedDirectories.isEmpty)

            effects.mounted = false
            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(effects.mountProcess.terminateCount, 1)
            XCTAssertEqual(controller.state.phase, .unmounting)

            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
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
            XCTAssertTrue(effects.releasedDirectories.isEmpty)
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
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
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
            XCTAssertTrue(effects.releasedDirectories.isEmpty)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)

            effects.mounted = true
            effects.poll?.tick()
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])

            effects.mounted = false
            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .idle)
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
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
            XCTAssertTrue(effects.releasedDirectories.isEmpty)
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])
        }
    }
}

@MainActor
private final class FakeLauncherEffects: LauncherEffects {
    let directory = URL(fileURLWithPath: "/test/mount", isDirectory: true)
    var mountProcess = FakeLauncherProcess()
    var uptime: TimeInterval = 0
    var mounted: Bool? = false
    var failMountLaunch = false
    var mountDirectoryOccupied = false
    var foreignMountOccupied = false
    var finderOpens = true
    var failJournal = false
    var failKeychain = false
    var remembered: ProjectProfile?
    private(set) var rememberedRemovals = 0
    private(set) var journalRequests: [ProjectSummary] = []
    private(set) var projectRequests: [(profile: ProjectProfile, journal: URL)] = []
    let journal = URL(fileURLWithPath: "/test/recovery/pending")
    private(set) var poll: FakeMountPoll?
    private(set) var createdDirectoryCount = 0
    private(set) var mountRequests: [(object: String, directory: URL)] = []
    private(set) var unmountDirectories: [URL] = []
    private(set) var unmountProcesses: [FakeLauncherProcess] = []
    private(set) var releasedDirectories: [URL] = []
    private(set) var finderDirectories: [URL] = []
    private(set) var quitReplies: [Bool] = []

    func makeMountDirectory(for launch: MountLaunch) throws -> URL {
        createdDirectoryCount += 1
        if mountDirectoryOccupied { throw MountDirectoryOccupied() }
        return directory
    }

    func releaseMountDirectory(_ directory: URL) {
        releasedDirectories.append(directory)
    }

    func projectJournal(for profile: ProjectProfile) throws -> URL {
        journalRequests.append(profile.summary)
        if failJournal { throw CocoaError(.fileWriteUnknown) }
        return journal
    }

    func startMount(_ launch: MountLaunch, at directory: URL) throws -> any LauncherProcess {
        switch launch {
        case .video(let object):
            mountRequests.append((object, directory))
        case .project(let profile, let journal):
            projectRequests.append((profile, journal))
        }
        if failMountLaunch { throw CocoaError(.fileNoSuchFile) }
        mountProcess = FakeLauncherProcess()
        return mountProcess
    }

    func loadRememberedProject() throws -> ProjectProfile? {
        if failKeychain { throw CocoaError(.fileReadUnknown) }
        return remembered
    }

    func storeRememberedProject(_ profile: ProjectProfile) throws {
        if failKeychain { throw CocoaError(.fileWriteUnknown) }
        remembered = profile
    }

    func removeRememberedProject() throws {
        rememberedRemovals += 1
        if failKeychain { throw CocoaError(.fileWriteUnknown) }
        remembered = nil
    }

    func startUnmount(at directory: URL) throws -> any LauncherProcess {
        let process = FakeLauncherProcess()
        unmountDirectories.append(directory)
        unmountProcesses.append(process)
        return process
    }

    func isMounted(_ directory: URL) -> Bool? { mounted }

    func projectMountOccupied(at directory: URL) -> Bool { foreignMountOccupied }

    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll {
        let poll = FakeMountPoll(action: action)
        self.poll = poll
        return poll
    }

    func openInFinder(_ directory: URL) -> Bool {
        finderDirectories.append(directory)
        return finderOpens
    }

    func replyToQuit(allowed: Bool) {
        quitReplies.append(allowed)
    }
}

@MainActor
private final class FakeLauncherProcess: LauncherProcess {
    var state: LauncherProcessState = .running
    var projectSyncStatus: ProjectSyncStatus?
    var projectConflictDetected = false
    var projectFinalSyncFailed = false
    var projectStartupRefused = false
    var projectAttached = false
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

    func tick(alreadyEnqueued: Bool = false) {
        if isActive || alreadyEnqueued { action() }
    }

    func invalidate() {
        isActive = false
    }
}
extension MountControllerTests {
    func testInvalidProfileDoesNotLaunchOrChangeRememberedCredentials() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)

            XCTAssertFalse(startProject(controller, secret: ""))
            XCTAssertEqual(controller.state.status, .invalidProject(.secretAccessKey))
            XCTAssertEqual(effects.rememberedRemovals, 0)
            XCTAssertTrue(effects.journalRequests.isEmpty)
            XCTAssertEqual(effects.createdDirectoryCount, 0)
        }
    }

    func testRestoredProfileSuppliesExactCredentialsAndCanBeForgottenWhileReconnecting() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let first = MountController(effects: effects)
            XCTAssertTrue(startProject(first, remember: true))
            XCTAssertEqual(first.prepareToQuit(), .afterUnmount)
            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertEqual(effects.quitReplies, [true])
            XCTAssertNotNil(effects.remembered)

            let restored = MountController(effects: effects)
            restored.restoreRememberedProject()
            restored.restoreRememberedProject()
            XCTAssertEqual(effects.projectRequests.count, 2)
            let request = effects.projectRequests.last
            XCTAssertEqual(request?.journal, effects.journal)
            XCTAssertEqual(request?.profile.projectURI, "s3://bucket/project")
            XCTAssertEqual(request?.profile.credentials.accessKeyID, "example-key")
            XCTAssertEqual(request?.profile.credentials.secretAccessKey, "example-secret")
            XCTAssertEqual(restored.state.project?.cacheMiB, 48)
            XCTAssertTrue(restored.state.hasRememberedProject)

            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(restored.state.phase, .reconnecting)
            let oldPoll = effects.poll
            restored.unmount()
            XCTAssertEqual(restored.state.phase, .idle)
            XCTAssertNil(effects.remembered)
            XCTAssertFalse(restored.state.hasRememberedProject)

            restored.start(object: "s3://bucket/video.mov")
            effects.uptime = 1000
            effects.mounted = true
            oldPoll?.tick(alreadyEnqueued: true)
            XCTAssertEqual(restored.state.phase, .mounting)
            XCTAssertEqual(effects.projectRequests.count, 2)
            effects.poll?.tick()
            XCTAssertEqual(restored.state.phase, .mounted)
        }
    }

    func testProjectRetriesOnlyWhenGoneAndRetainsJournalThroughCappedBackoff() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mounted = true
            effects.poll?.tick()
            effects.mountProcess.projectSyncStatus = .connected
            effects.poll?.tick()
            XCTAssertEqual(controller.state.projectSyncStatus, .connected)
            effects.mountProcess.state = .exited(success: false)
            effects.mounted = nil
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .processExited)
            XCTAssertNil(controller.state.projectSyncStatus)
            controller.openInFinder()
            XCTAssertTrue(effects.finderDirectories.isEmpty)

            effects.mounted = true
            effects.uptime = 50
            effects.poll?.tick()
            controller.retryNow()
            XCTAssertFalse(startProject(controller))
            XCTAssertEqual(effects.projectRequests.count, 1)
            XCTAssertTrue(effects.releasedDirectories.isEmpty)

            effects.mounted = false
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .reconnecting)
            for (index, deadline) in [51.0, 53, 57, 65, 81, 97, 113].enumerated() {
                effects.uptime = deadline - 0.25
                effects.poll?.tick()
                XCTAssertEqual(effects.projectRequests.count, index + 1)
                effects.uptime = deadline
                effects.poll?.tick()
                XCTAssertEqual(effects.projectRequests.count, index + 2)
                effects.mountProcess.state = .exited(success: false)
                effects.poll?.tick()
                XCTAssertEqual(controller.state.phase, .reconnecting)
            }
            controller.retryNow()
            XCTAssertEqual(effects.projectRequests.count, 9)
            XCTAssertEqual(effects.journalRequests.count, 1)
            XCTAssertTrue(effects.projectRequests.allSatisfy { $0.journal == effects.journal })
            XCTAssertTrue(effects.releasedDirectories.allSatisfy { $0 != effects.journal })
        }
    }

    func testMountedSyncReportsDoNotRestartAHealthyChild() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mounted = true
            effects.poll?.tick()
            XCTAssertNil(controller.state.projectSyncStatus)

            effects.mountProcess.projectSyncStatus = .connected
            effects.poll?.tick()
            XCTAssertEqual(controller.state.projectSyncStatus, .connected)
            effects.mountProcess.projectSyncStatus = .retrying
            effects.mountProcess.projectConflictDetected = true
            effects.poll?.tick()
            XCTAssertEqual(controller.state.projectSyncStatus, .retrying)
            XCTAssertTrue(controller.state.projectConflictDetected)
            controller.openInFinder()
            controller.retryNow()

            XCTAssertEqual(effects.finderDirectories, [effects.directory])
            XCTAssertEqual(effects.projectRequests.count, 1)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)
        }
    }
}

extension MountControllerTests {
    func testManualEjectWaitsForFinalSyncAndNeverRestarts() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mounted = true
            effects.poll?.tick()
            effects.mounted = false
            effects.poll?.tick()
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .detached)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)
            XCTAssertTrue(effects.releasedDirectories.isEmpty)

            effects.mountProcess.projectFinalSyncFailed = true
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .finalSyncFailed)
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
            effects.uptime = 100
            effects.poll?.tick()
            XCTAssertEqual(effects.projectRequests.count, 1)
        }
    }

    func testProjectQuitReportsFinalSyncFailureWithoutDeletingJournalOrRememberedProfile() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller, remember: true)
            effects.mounted = true
            effects.poll?.tick()
            XCTAssertEqual(controller.prepareToQuit(), .afterUnmount)
            effects.poll?.tick()
            XCTAssertEqual(effects.unmountDirectories, [effects.directory])

            effects.unmountProcesses.last?.state = .exited(success: true)
            effects.mounted = false
            effects.poll?.tick()
            XCTAssertTrue(effects.quitReplies.isEmpty)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)

            effects.mountProcess.projectFinalSyncFailed = true
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .finalSyncFailed)
            XCTAssertEqual(effects.quitReplies, [false])
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
            XCTAssertNotNil(effects.remembered)
            XCTAssertEqual(controller.prepareToQuit(), .now)
        }
    }

    func testBusyProjectDisconnectForgetsProfileAndPreventsSubsequentAutoReconnect() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller, remember: true)
            effects.mounted = true
            effects.poll?.tick()
            controller.unmount()

            effects.unmountProcesses.last?.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .unmountBusy)
            XCTAssertNil(effects.remembered)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)

            effects.mounted = false
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertEqual(effects.projectRequests.count, 1)
        }
    }

    func testKeychainErrorsAreIndependentOfMountAndRecordWhichOperationFailed() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            effects.failKeychain = true
            controller.restoreRememberedProject()
            XCTAssertEqual(controller.state.profilePersistenceStatus, .loadFailed)
            XCTAssertTrue(effects.projectRequests.isEmpty)
            controller.forgetRememberedProject()
            XCTAssertEqual(controller.state.profilePersistenceStatus, .removeFailed)

            startProject(controller, remember: true)
            XCTAssertEqual(controller.state.profilePersistenceStatus, .saveFailed)
            XCTAssertEqual(controller.state.phase, .mounting)
            controller.unmount()
            XCTAssertEqual(controller.state.profilePersistenceStatus, .removeFailed)
            XCTAssertEqual(effects.mountProcess.terminateCount, 1)

            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .projectExitUncertain)
            XCTAssertEqual(effects.projectRequests.count, 1)
        }
    }

    func testUnavailableJournalNeverLaunchesProject() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            effects.failJournal = true
            let controller = MountController(effects: effects)
            XCTAssertTrue(startProject(controller))
            XCTAssertEqual(controller.state.status, .journalUnavailable)
            XCTAssertTrue(effects.projectRequests.isEmpty)
            XCTAssertEqual(effects.createdDirectoryCount, 0)
        }
    }

    @MainActor
    @discardableResult
    private func startProject(
        _ controller: MountController, secret: String = "example-secret", remember: Bool = false
    ) -> Bool {
        controller.startProject(
            provider: .railway, bucket: "bucket", prefix: "project", cacheMiB: "",
            accessKeyID: "example-key", secretAccessKey: secret, reconnectOnLaunch: remember
        )
    }
}

extension MountControllerTests {
    func testPermanentStartupRefusalRetiresReconnectAndAllowsSwitchToVideo() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .reconnecting)
            let previousPoll = effects.poll
            controller.retryNow()

            effects.mountProcess.projectStartupRefused = true
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .mountFailed)
            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertEqual(effects.poll?.isActive, false)
            effects.uptime = 100
            controller.retryNow()
            previousPoll?.tick(alreadyEnqueued: true)
            XCTAssertEqual(effects.projectRequests.count, 2)

            controller.start(object: "s3://bucket/video.mov")
            XCTAssertNil(controller.state.project)
            XCTAssertEqual(controller.state.status, .mounting)
            XCTAssertEqual(effects.mountRequests.count, 1)
        }
    }

    func testForeignOccupiedPathAfterChildExitReleasesOnlyReservation() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mounted = nil
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .processExited)
            XCTAssertEqual(controller.state.phase, .mounting)
            XCTAssertFalse(startProject(controller))

            effects.foreignMountOccupied = true
            effects.poll?.tick()
            XCTAssertEqual(controller.state.status, .mountDirectoryOccupied)
            XCTAssertEqual(controller.state.phase, .failed)
            XCTAssertTrue(effects.unmountDirectories.isEmpty)
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
            XCTAssertEqual(effects.poll?.isActive, false)
        }
    }

    func testLocalOccupiedDirectoryStopsReconnectWithoutCleaningExistingMount() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .reconnecting)

            effects.mountDirectoryOccupied = true
            controller.retryNow()
            XCTAssertEqual(controller.state.status, .mountDirectoryOccupied)
            XCTAssertEqual(effects.projectRequests.count, 1)
            XCTAssertEqual(effects.releasedDirectories, [effects.directory])
            XCTAssertEqual(effects.poll?.isActive, false)
        }
    }

    func testFinalSyncConflictSurvivesSuccessfulChildExit() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)

            effects.mountProcess.projectAttached = true
            controller.unmount()
            XCTAssertEqual(controller.state.phase, .unmounting)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)
            XCTAssertFalse(controller.state.projectConflictDetected)

            effects.mountProcess.projectConflictDetected = true
            effects.mountProcess.state = .exited(success: true)
            effects.poll?.tick()
            XCTAssertTrue(controller.state.projectConflictDetected)
            XCTAssertEqual(controller.state.status, .unmounted)
            XCTAssertEqual(effects.mountProcess.terminateCount, 0)
        }
    }

    func testFinderSuccessClearsPriorFinderFailureWhileSyncIsRetrying() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller)
            effects.mounted = true
            effects.mountProcess.projectSyncStatus = .retrying
            effects.poll?.tick()
            effects.finderOpens = false
            controller.openInFinder()
            XCTAssertEqual(controller.state.status, .finderFailed)

            effects.finderOpens = true
            controller.openInFinder()
            XCTAssertEqual(controller.state.status, .mounted)
            XCTAssertEqual(controller.state.projectSyncStatus, .retrying)
        }
    }
}

extension MountControllerTests {
    func testLaterProfileUsesItsExactUTF8AfterPreviousFailure() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            effects.failJournal = true
            for prefix in ["caf\u{e9}", "cafe\u{301}"] {
                XCTAssertTrue(controller.startProject(
                    provider: .railway, bucket: "bucket", prefix: prefix, cacheMiB: "",
                    accessKeyID: "example-key", secretAccessKey: "example-secret", reconnectOnLaunch: false
                ))
                XCTAssertEqual(controller.state.status, .journalUnavailable)
                XCTAssertEqual(controller.state.project.map { Array($0.prefix.utf8) }, Array(prefix.utf8))
                XCTAssertEqual(effects.journalRequests.last.map { Array($0.prefix.utf8) }, Array(prefix.utf8))
            }
        }
    }

    func testBusyQuitKeepsOptInAndRecoveryRemainsAvailable() async {
        await MainActor.run {
            let effects = FakeLauncherEffects()
            let controller = MountController(effects: effects)
            startProject(controller, remember: true)
            effects.mounted = true
            effects.poll?.tick()

            XCTAssertEqual(controller.prepareToQuit(), .afterUnmount)
            effects.poll?.tick()
            effects.unmountProcesses.last?.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(effects.quitReplies, [false])
            XCTAssertEqual(controller.state.status, .unmountBusy)
            XCTAssertNotNil(effects.remembered)

            effects.mounted = false
            effects.mountProcess.state = .exited(success: false)
            effects.poll?.tick()
            XCTAssertEqual(controller.state.phase, .reconnecting)

            let previousPoll = effects.poll
            XCTAssertEqual(controller.prepareToQuit(), .now)
            effects.uptime = 50
            previousPoll?.tick(alreadyEnqueued: true)
            XCTAssertEqual(effects.projectRequests.count, 1)
            XCTAssertNotNil(effects.remembered)
        }
    }
}
