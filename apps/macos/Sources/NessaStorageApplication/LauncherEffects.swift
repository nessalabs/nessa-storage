import Foundation
import NessaStorageDomain

@MainActor
package protocol LauncherProcess: AnyObject {
    var state: LauncherProcessState { get }
    func terminate()
}

@MainActor
package protocol MountPoll: AnyObject {
    func invalidate()
}

package struct MissingMountExecutable: Error {
    package init() {}
}

@MainActor
package protocol LauncherEffects {
    var uptime: TimeInterval { get }
    func makeMountDirectory() throws -> URL
    func removeEmptyDirectory(_ directory: URL)
    func startMount(object: String, at directory: URL) throws -> any LauncherProcess
    func startUnmount(at directory: URL) throws -> any LauncherProcess
    func isMounted(_ directory: URL) -> Bool?
    func schedulePoll(_ action: @escaping @MainActor @Sendable () -> Void) -> any MountPoll
    func openInFinder(_ directory: URL) -> Bool
    func replyToQuit(allowed: Bool)
}
