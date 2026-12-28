import AppKit
import NessaStorageApplication
import NessaStorageDomain
import SwiftUI

@main
@MainActor
struct NessaStorageApp: App {
    @NSApplicationDelegateAdaptor(LauncherDelegate.self) private var delegate

    var body: some Scene {
        Window("Nessa Storage", id: "launcher") {
            LauncherView(mount: delegate.mount)
        }
        .windowResizability(.contentSize)
    }
}

@MainActor
final class LauncherDelegate: NSObject, NSApplicationDelegate {
    let mount = MountPresentation(controller: MountController(effects: MacLauncherEffects()))

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        switch mount.controller.prepareToQuit() {
        case .now: .terminateNow
        case .afterUnmount: .terminateLater
        }
    }
}

@MainActor
private struct LauncherView: View {
    let mount: MountPresentation
    @State private var object = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 24) {
            VStack(alignment: .leading, spacing: 12) {
                Image(systemName: "play.rectangle.on.rectangle")
                    .font(.system(size: 24, weight: .medium))
                    .foregroundStyle(Color.accentColor)
                    .accessibilityHidden(true)
                Text("Open a cloud video")
                    .font(.title.weight(.semibold))
                Text("Mount one S3 video as a read-only drive and play it from Finder.")
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
            }

            VStack(alignment: .leading, spacing: 8) {
                Text("S3 object")
                    .font(.callout.weight(.semibold))
                    .accessibilityHidden(true)
                TextField("S3 object", text: $object, prompt: Text("s3://bucket/path/clip.mov"))
                    .labelsHidden()
                    .textFieldStyle(.roundedBorder)
                    .font(.system(.body, design: .monospaced))
                    .disabled(mount.isActive)
                    .onSubmit(startMount)
            }

            HStack(alignment: .top, spacing: 8) {
                if mount.isPending {
                    ProgressView()
                        .controlSize(.small)
                        .accessibilityHidden(true)
                } else {
                    Image(systemName: mount.symbol)
                        .foregroundStyle(mount.state.phase == .failed ? Color.orange : Color.secondary)
                        .accessibilityHidden(true)
                }

                Text(mount.message)
                    .font(.callout)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
            .frame(minHeight: 34, alignment: .topLeading)

            HStack {
                Spacer()
                switch mount.state.phase {
                case .idle, .failed:
                    Button("Mount Video", action: startMount)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                        .disabled(object.isEmpty)
                case .mounting:
                    Button("Cancel", action: mount.controller.unmount)
                case .mounted:
                    Button("Unmount", action: mount.controller.unmount)
                    Button("Open in Finder", action: mount.controller.openInFinder)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                case .unmounting:
                    Button("Unmounting…") {}
                        .disabled(true)
                }
            }
            .controlSize(.large)
        }
        .padding(28)
        .frame(width: 510)
    }

    private func startMount() {
        mount.controller.start(object: object)
    }
}
