import NessaStorageApplication
import NessaStorageDomain
import SwiftUI

@MainActor
struct VideoMountView: View {
    let mount: MountPresentation
    @State private var object = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            MountHeader(
                title: "Open a cloud video",
                detail: "Mount one S3 video as a read-only drive and play it from Finder.",
                symbol: "play.rectangle.on.rectangle"
            )

            VStack(alignment: .leading, spacing: 6) {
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

            if let notice = mount.videoNotice {
                MountNoticeView(notice: notice)
            }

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
                        .keyboardShortcut(.cancelAction)
                case .mounted:
                    Button("Unmount", action: mount.controller.unmount)
                    Button("Open in Finder", action: mount.controller.openInFinder)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                        .disabled(!mount.canOpenInFinder)
                case .unmounting, .reconnecting:
                    EmptyView()
                }
            }
            .controlSize(.large)
        }
    }

    private func startMount() {
        mount.controller.start(object: object)
    }
}
