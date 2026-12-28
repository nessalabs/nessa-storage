import NessaStorageApplication
import NessaStorageDomain
import Observation

@MainActor
@Observable
final class MountPresentation {
    let controller: MountController
    private(set) var state: MountState

    init(controller: MountController) {
        self.controller = controller
        state = controller.state
        controller.onStateChange = { [weak self] state in self?.state = state }
    }

    var isActive: Bool {
        state.phase == .mounting || state.phase == .mounted || state.phase == .unmounting
    }

    var isPending: Bool {
        state.phase == .mounting || state.phase == .unmounting
    }

    var symbol: String {
        switch state.phase {
        case .mounted: "checkmark.circle.fill"
        case .failed: "exclamationmark.triangle.fill"
        default: "info.circle"
        }
    }

    var message: String {
        switch state.status {
        case .ready:
            "Launch from Terminal with your AWS settings to connect."
        case .mounting:
            "Waiting for the drive to become available."
        case .mounted:
            "The read-only drive is ready. Open the video in Finder."
        case .unmounting:
            "Waiting for the drive to unmount."
        case .unmounted:
            "The drive is unmounted."
        case .detached:
            "The drive was detached. Waiting for the process to exit."
        case .argumentUnrepresentable:
            "The S3 path contains a NUL character. Remove it and try again."
        case .directoryUnavailable:
            "Could not create a private folder for the mount."
        case .executableMissing:
            "The bundled command-line tool is missing. Rebuild the app from the packaging script."
        case .launchFailed:
            "Could not start the bundled command-line tool."
        case .mountFailed:
            "The drive did not mount. Check the S3 path, macFUSE, and AWS environment variables. See Terminal for details."
        case .disconnected:
            "The drive disconnected. Check the command output in Terminal."
        case .processExited:
            "The mount process exited. Unmount the drive to clear it."
        case .unmountBusy:
            "The drive is still mounted. Close the video and any Finder preview, then try unmounting again."
        case .finderFailed:
            "Finder could not open the mounted folder."
        case .quitTimedOut:
            "The drive is still busy. Close the video and any Finder preview, then try quitting again."
        }
    }
}
