import AppKit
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
    let mount = MountController()

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        mount.prepareToQuit()
    }
}

@MainActor
private struct LauncherView: View {
    @ObservedObject var mount: MountController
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
                    .disabled(mount.phase.isActive)
                    .onSubmit(startMount)
            }

            HStack(alignment: .top, spacing: 8) {
                if mount.phase.isPending {
                    ProgressView()
                        .controlSize(.small)
                        .accessibilityHidden(true)
                } else {
                    Image(systemName: mount.phase.symbol)
                        .foregroundStyle(mount.phase == .failed ? Color.orange : Color.secondary)
                        .accessibilityHidden(true)
                }

                Text(mount.status)
                    .font(.callout)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
            .frame(minHeight: 34, alignment: .topLeading)

            HStack {
                Spacer()
                switch mount.phase {
                case .idle, .failed:
                    Button("Mount Video", action: startMount)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                        .disabled(!MountController.isObjectURL(object))
                case .mounting:
                    Button("Cancel", action: mount.unmount)
                case .mounted:
                    Button("Unmount", action: mount.unmount)
                    Button("Open in Finder", action: mount.openInFinder)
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
        guard !mount.phase.isActive, MountController.isObjectURL(object) else { return }
        mount.start(object: object)
    }
}
