import NessaStorageApplication
import NessaStorageDomain
import Observation

struct MountNotice {
    enum Tone {
        case info, waiting, success, warning
    }

    let title: String
    let detail: String
    let tone: Tone

    init(_ title: String, _ detail: String, tone: Tone = .info) {
        self.title = title
        self.detail = detail
        self.tone = tone
    }
}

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
        switch state.phase {
        case .mounting, .mounted, .unmounting, .reconnecting: true
        case .idle, .failed: false
        }
    }

    var canOpenInFinder: Bool {
        state.phase == .mounted && state.status != .processExited
    }

    var canForgetRememberedProject: Bool {
        !isActive && (state.hasRememberedProject
            || state.profilePersistenceStatus == .loadFailed
            || state.profilePersistenceStatus == .saveFailed
            || state.profilePersistenceStatus == .removeFailed)
    }

    var profileNotice: MountNotice? {
        switch state.profilePersistenceStatus {
        case .loadFailed:
            MountNotice(
                "Saved project unavailable",
                "Check Keychain access or enter your keys to mount the project.",
                tone: .warning
            )
        case .saveFailed:
            MountNotice(
                "Automatic reconnect could not be saved",
                "A previously saved project may still reconnect. When disconnected, check Keychain access and use Forget Saved Project.",
                tone: .warning
            )
        case .removeFailed:
            MountNotice(
                "Saved project could not be removed",
                "It may reconnect when the app opens. Check Keychain access and use Forget Saved Project.",
                tone: .warning
            )
        case nil:
            nil
        }
    }

    var conflictNotice: MountNotice? {
        guard state.projectConflictDetected else { return nil }
        return MountNotice(
            "A conflicting version was kept",
            "Look for a conflict copy in the project before continuing edits to the affected file.",
            tone: .warning
        )
    }

    var projectNotice: MountNotice? {
        if case .invalidProject(let error) = state.status {
            return MountNotice("Check the project settings", validationMessage(error), tone: .warning)
        }
        guard state.project != nil else { return nil }

        switch state.status {
        case .mounting:
            return MountNotice("Mounting project", "Connecting to storage and waiting for the drive.", tone: .waiting)
        case .reconnecting:
            return MountNotice("Reconnecting", "Nessa will try again. If retries continue, disconnect and check your keys and macFUSE.", tone: .waiting)
        case .unmounting:
            return MountNotice("Disconnecting", "Waiting for the drive to close and the sync process to finish.", tone: .waiting)
        case .unmounted:
            return MountNotice("Project disconnected", "Mount the same project here to open it again.")
        case .detached:
            return MountNotice("Drive detached", "Waiting for the project process to finish.", tone: .waiting)
        case .journalUnavailable:
            return MountNotice("Local journal unavailable", "Check storage space and permissions, then mount the project again.", tone: .warning)
        case .mountDirectoryOccupied:
            return MountNotice("Project mount point is busy", "Eject the existing drive in Finder and retry.", tone: .warning)
        case .mountFailed:
            return MountNotice(
                "Project could not mount",
                "Check the bucket, project prefix and read/write keys. For FSKit, enable macFUSE (local) in System Settings → General → Login Items & Extensions → By Category → File System Extensions. A new project needs an unused prefix.",
                tone: .warning
            )
        case .disconnected:
            return MountNotice("Drive disconnected", "Mount the same project to recover any journaled edits.", tone: .warning)
        case .processExited where state.phase == .mounted:
            return MountNotice("Mount process stopped", "Close open files on the drive and disconnect to clear it.", tone: .warning)
        case .unmountBusy:
            return MountNotice(
                "Drive is still busy",
                "Close files and Finder previews on the drive, then retry Disconnect or Quit.",
                tone: .warning
            )
        case .quitTimedOut:
            return MountNotice(
                "Disconnect is taking longer than expected",
                "The app stayed open while the drive closes. Close any Finder previews and open files, then try Quit again.",
                tone: .warning
            )
        case .finalSyncFailed:
            return MountNotice(
                "Final sync did not complete",
                "Journaled edits remain on this Mac. Mount the same project to resume cloud sync.",
                tone: .warning
            )
        case .projectExitUncertain:
            return MountNotice(
                "Project closed before sync could be confirmed",
                "Mount the same project to recover any journaled edits and resume sync.",
                tone: .warning
            )
        default:
            return commonNotice
        }
    }

    var videoNotice: MountNotice? {
        let setup = MountNotice("S3 credentials", "Launch Nessa Storage from Terminal with your AWS settings.")
        guard state.project == nil else { return setup }
        switch state.status {
        case .ready, .invalidProject:
            return setup
        case .mounting:
            return MountNotice("Mounting video", "Waiting for the read-only drive.", tone: .waiting)
        case .mounted:
            return MountNotice("Video ready", "Open the mounted video in Finder.", tone: .success)
        case .unmounting:
            return MountNotice("Unmounting video", "Waiting for the drive to close.", tone: .waiting)
        case .unmounted:
            return MountNotice("Video unmounted", "Enter an S3 object to mount another video.")
        case .detached:
            return MountNotice("Drive detached", "Waiting for the process to exit.", tone: .waiting)
        case .mountFailed:
            return MountNotice("Video could not mount", "Check the S3 path, macFUSE, and your Terminal settings.", tone: .warning)
        case .disconnected:
            return MountNotice("Drive disconnected", "Check the command output in Terminal.", tone: .warning)
        case .processExited where state.phase == .mounted:
            return MountNotice("Mount process stopped", "Close the video, then click Unmount to clear the drive.", tone: .warning)
        case .unmountBusy:
            return MountNotice("Drive is still busy", "Close the video and Finder previews, then retry Unmount or Quit.", tone: .warning)
        case .quitTimedOut:
            return MountNotice("Video is still unmounting", "Close the video and Finder previews, then try Quit again.", tone: .warning)
        default:
            return commonNotice
        }
    }

    func providerLabel(_ provider: ProjectProvider) -> String {
        switch provider {
        case .r2(_, .standard): "Cloudflare R2"
        case .r2(_, .eu): "Cloudflare R2 EU"
        case .r2(_, .fedramp): "Cloudflare R2 FedRAMP"
        case .railway: "Railway"
        }
    }

    var projectSyncNotice: MountNotice? {
        guard state.isProject, canOpenInFinder else { return nil }
        return switch state.projectSyncStatus {
        case .connected:
            MountNotice("Connected", "Cloud sync is available. Open the project drive in Finder.", tone: .success)
        case .retrying:
            MountNotice("Cloud sync is retrying", "The drive is mounted. Journaled edits stay on this Mac until they can sync.", tone: .waiting)
        default:
            MountNotice("Drive mounted", "Open the project in Finder. Cloud sync has not been confirmed.")
        }
    }

    private var commonNotice: MountNotice? {
        switch state.status {
        case .argumentUnrepresentable:
            MountNotice("Path could not be used", "Remove any NUL characters and try again.", tone: .warning)
        case .directoryUnavailable:
            MountNotice("Mount folder unavailable", "Check local storage space and permissions, then try again.", tone: .warning)
        case .executableMissing:
            MountNotice("Bundled tool is missing", "Rebuild the app with the packaging script.", tone: .warning)
        case .launchFailed:
            MountNotice("The mount tool could not start", "Check that the app was packaged for this Mac, then try again.", tone: .warning)
        case .processExited:
            MountNotice("Mount process stopped", "Waiting for macOS to confirm whether the drive is still mounted.", tone: .warning)
        case .finderFailed:
            MountNotice("Finder could not open the drive", "Try Open in Finder again.", tone: .warning)
        default:
            nil
        }
    }

    private func validationMessage(_ error: ProjectProfileError) -> String {
        let range = ProjectProfile.cacheMiBRange
        return switch error {
        case .accountID:
            "Enter the 32-character hexadecimal account ID from the Cloudflare R2 dashboard."
        case .bucket:
            "Enter the bucket name from your storage provider."
        case .prefix:
            "Enter a dedicated prefix such as projects/main, without a leading or trailing slash."
        case .cacheMiB:
            "Enter a whole number from \(range.lowerBound) to \(range.upperBound) MiB."
        case .accessKeyID:
            "Enter the access key ID from your storage provider."
        case .secretAccessKey:
            "Enter the secret access key from your storage provider."
        }
    }
}
