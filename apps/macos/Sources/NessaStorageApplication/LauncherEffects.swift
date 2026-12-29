import Foundation
import NessaStorageDomain

package enum MountLaunch {
    case video(object: String)
    case project(profile: ProjectProfile, journal: URL)

    var project: ProjectProfile? {
        guard case let .project(profile, _) = self else { return nil }
        return profile
    }
}

@MainActor
package protocol LauncherProcess: AnyObject {
    var state: LauncherProcessState { get }
    var projectSyncStatus: ProjectSyncStatus? { get }
    var projectConflictDetected: Bool { get }
    var projectFinalSyncFailed: Bool { get }
    var projectStartupRefused: Bool { get }
    var projectAttached: Bool { get }
    func terminate()
}

extension LauncherProcess {
    package var projectSyncStatus: ProjectSyncStatus? { nil }
    package var projectConflictDetected: Bool { false }
    package var projectFinalSyncFailed: Bool { false }
    package var projectStartupRefused: Bool { false }
    package var projectAttached: Bool { false }
}

@MainActor
package protocol MountPoll: AnyObject {
    func invalidate()
}

package struct MissingMountExecutable: Error {
    package init() {}
}

package struct MountDirectoryOccupied: Error {
    package init() {}
}

@MainActor
package protocol LauncherEffects {
    var uptime: TimeInterval { get }
    func projectJournal(for profile: ProjectProfile) throws -> URL
    func makeMountDirectory(for launch: MountLaunch) throws -> URL
    func releaseMountDirectory(_ directory: URL)
    func startMount(_ launch: MountLaunch, at directory: URL) throws -> any LauncherProcess
    func startUnmount(at directory: URL) throws -> any LauncherProcess
    func isMounted(_ directory: URL) -> Bool?
    func projectMountOccupied(at directory: URL) -> Bool
    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll
    func openInFinder(_ directory: URL) -> Bool
    func loadRememberedProject() throws -> ProjectProfile?
    func storeRememberedProject(_ profile: ProjectProfile) throws
    func removeRememberedProject() throws
    func replyToQuit(allowed: Bool)
}

extension LauncherEffects {
    package func projectMountOccupied(at directory: URL) -> Bool { false }
}
