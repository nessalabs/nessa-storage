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

    func applicationDidFinishLaunching(_ notification: Notification) {
        mount.controller.restoreRememberedProject()
    }

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        switch mount.controller.prepareToQuit() {
        case .now: .terminateNow
        case .afterUnmount: .terminateLater
        }
    }
}

@MainActor
private struct LauncherView: View {
    private enum Mode {
        case project, video
    }

    let mount: MountPresentation
    @State private var mode = Mode.project

    private var activeMode: Mode? {
        guard mount.isActive else { return nil }
        return mount.state.isProject ? .project : .video
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 18) {
            Picker("Mount type", selection: Binding(get: { activeMode ?? mode }, set: { mode = $0 })) {
                Text("Project").tag(Mode.project)
                Text("Single Video").tag(Mode.video)
            }
            .pickerStyle(.segmented)
            .labelsHidden()
            .frame(width: 236)
            .frame(maxWidth: .infinity)
            .disabled(mount.isActive)

            Divider()

            switch activeMode ?? mode {
            case .project:
                ProjectMountView(mount: mount)
            case .video:
                VideoMountView(mount: mount)
            }
        }
        .padding(24)
        .frame(width: 558)
        .onChange(of: activeMode, initial: true) { _, activeMode in
            if let activeMode { mode = activeMode }
        }
    }
}

struct MountHeader: View {
    let title: String
    let detail: String
    let symbol: String

    var body: some View {
        HStack(alignment: .top, spacing: 12) {
            Image(systemName: symbol)
                .font(.system(size: 22, weight: .medium))
                .foregroundStyle(Color.accentColor)
                .frame(width: 43, height: 43)
                .background(Color.accentColor.opacity(0.12), in: RoundedRectangle(cornerRadius: 10))
                .accessibilityHidden(true)

            VStack(alignment: .leading, spacing: 4) {
                Text(title)
                    .font(.title2.weight(.semibold))
                    .lineLimit(2)
                    .truncationMode(.middle)
                    .accessibilityAddTraits(.isHeader)
                Text(detail)
                    .font(.callout)
                    .foregroundStyle(.secondary)
                    .lineLimit(2)
                    .truncationMode(.middle)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
    }
}

struct MountNoticeView: View {
    let notice: MountNotice

    var body: some View {
        HStack(alignment: .top, spacing: 9) {
            Group {
                switch notice.tone {
                case .waiting:
                    ProgressView().controlSize(.small)
                case .info:
                    Image(systemName: "info.circle").foregroundStyle(.secondary)
                case .success:
                    Image(systemName: "checkmark.circle.fill").foregroundStyle(.green)
                case .warning:
                    Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(.orange)
                }
            }
            .frame(width: 18)
            .accessibilityHidden(true)

            VStack(alignment: .leading, spacing: 3) {
                Text(notice.title)
                    .font(.callout.weight(.semibold))
                Text(notice.detail)
                    .font(.callout)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .padding(12)
        .background(.quaternary.opacity(0.5), in: RoundedRectangle(cornerRadius: 8))
        .accessibilityElement(children: .combine)
    }
}
