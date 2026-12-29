import Foundation
import NessaStorageApplication
import NessaStorageDomain
import SwiftUI

@MainActor
struct ProjectMountView: View {
    let mount: MountPresentation

    var body: some View {
        if mount.isActive, let project = mount.state.project {
            activeProject(project)
        } else {
            ProjectConnectionForm(mount: mount)
        }
    }

    private func activeProject(_ project: ProjectSummary) -> some View {
        VStack(alignment: .leading, spacing: 16) {
            MountHeader(
                title: project.prefix,
                detail: "\(mount.providerLabel(project.provider))  ·  \(project.bucket)",
                symbol: "externaldrive.connected.to.line.below"
            )
            .help("\(project.bucket)/\(project.prefix)")

            if let notice = mount.projectNotice {
                MountNoticeView(notice: notice)
            }
            if let notice = mount.projectSyncNotice {
                MountNoticeView(notice: notice)
            }
            if let notice = mount.conflictNotice {
                MountNoticeView(notice: notice)
            }
            if let notice = mount.profileNotice {
                MountNoticeView(notice: notice)
            }

            HStack {
                Spacer()
                switch mount.state.phase {
                case .mounting:
                    Button("Cancel", action: mount.controller.unmount)
                        .keyboardShortcut(.cancelAction)
                case .mounted:
                    Button("Disconnect", action: mount.controller.unmount)
                    Button("Open in Finder", action: mount.controller.openInFinder)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                        .disabled(!mount.canOpenInFinder)
                case .reconnecting:
                    Button("Disconnect", action: mount.controller.unmount)
                    Button("Retry Now", action: mount.controller.retryNow)
                        .buttonStyle(.borderedProminent)
                        .keyboardShortcut(.defaultAction)
                case .idle, .failed, .unmounting:
                    EmptyView()
                }
            }
            .controlSize(.large)
        }
    }
}

@MainActor
private struct ProjectConnectionForm: View {
    private enum Provider {
        case r2, railway
    }

    private enum Field: Hashable {
        case accountID, bucket, prefix, accessKeyID, secretAccessKey, cacheMiB
    }

    private struct Draft {
        var provider = Provider.r2
        var accountID = ""
        var jurisdiction = R2Jurisdiction.standard
        var bucket = ""
        var prefix = "projects/main"
        var accessKeyID = ""
        var secretAccessKey = ""
        var cacheMiB = String(ProjectProfile.defaultCacheMiB)
        var remember = false

        init(project: ProjectSummary?) {
            guard let project else { return }
            switch project.provider {
            case .r2(let accountID, let jurisdiction):
                self.accountID = accountID
                self.jurisdiction = jurisdiction
            case .railway:
                provider = .railway
            }
            bucket = project.bucket
            prefix = project.prefix
            cacheMiB = String(project.cacheMiB)
        }

        var projectProvider: ProjectProvider {
            switch provider {
            case .r2: .r2(accountID: accountID, jurisdiction: jurisdiction)
            case .railway: .railway
            }
        }

        mutating func clearCredentials() {
            accessKeyID = ""
            secretAccessKey = ""
        }
    }

    private static let maximumFormHeight: CGFloat = 470

    let mount: MountPresentation
    @State private var formHeight = ProjectConnectionForm.maximumFormHeight
    @State private var draft: Draft
    @State private var showStorage = false
    @FocusState private var focus: Field?

    init(mount: MountPresentation) {
        self.mount = mount
        _draft = State(initialValue: Draft(project: mount.state.project))
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 16) {
            ScrollView {
                fields
                    .onGeometryChange(for: CGFloat.self) { $0.size.height } action: { height in
                        formHeight = min(height, Self.maximumFormHeight)
                    }
            }
            .frame(height: formHeight)

            HStack {
                if let macFUSE = URL(string: "https://macfuse.github.io/") {
                    Link("macFUSE setup", destination: macFUSE)
                        .font(.callout)
                }
                Spacer()
                if mount.canForgetRememberedProject {
                    Button("Forget Saved Project", action: mount.controller.forgetRememberedProject)
                }
                Button("Mount Project", action: submit)
                    .buttonStyle(.borderedProminent)
                    .keyboardShortcut(.defaultAction)
            }
            .controlSize(.large)
        }
        .onSubmit(submit)
        .onChange(of: draft.provider) {
            draft.clearCredentials()
        }
    }

    private var fields: some View {
        VStack(alignment: .leading, spacing: 16) {
            MountHeader(
                title: "Mount a project",
                detail: "Open a writable cloud project as a drive in Finder.",
                symbol: "externaldrive"
            )

            if let notice = mount.projectNotice {
                MountNoticeView(notice: notice)
            }
            if let notice = mount.conflictNotice {
                MountNoticeView(notice: notice)
            }
            if let notice = mount.profileNotice {
                MountNoticeView(notice: notice)
            }

            connectionFields
            credentials

            DisclosureGroup("Read cache and local recovery", isExpanded: $showStorage) {
                storageSettings
                    .padding(.top, 8)
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private var connectionFields: some View {
        VStack(alignment: .leading, spacing: 8) {
            Grid(alignment: .leading, horizontalSpacing: 14, verticalSpacing: 8) {
                fieldRow("Provider") {
                    Picker("Provider", selection: $draft.provider) {
                        Text("Cloudflare R2").tag(Provider.r2)
                        Text("Railway").tag(Provider.railway)
                    }
                    .pickerStyle(.segmented)
                }
                if draft.provider == .r2 {
                    fieldRow("Account ID") {
                        TextField("Account ID", text: $draft.accountID, prompt: Text("32 hex characters"))
                            .focused($focus, equals: .accountID)
                    }
                    fieldRow("Jurisdiction") {
                        Picker("Jurisdiction", selection: $draft.jurisdiction) {
                            Text("Global").tag(R2Jurisdiction.standard)
                            Text("EU").tag(R2Jurisdiction.eu)
                            Text("FedRAMP").tag(R2Jurisdiction.fedramp)
                        }
                        .pickerStyle(.segmented)
                    }
                }
                fieldRow("Bucket") {
                    TextField("Bucket", text: $draft.bucket)
                        .focused($focus, equals: .bucket)
                }
                fieldRow("Project prefix") {
                    TextField("Project prefix", text: $draft.prefix)
                        .focused($focus, equals: .prefix)
                }
            }
            .labelsHidden()
            .textFieldStyle(.roundedBorder)

            Text("Use a dedicated prefix like projects/main without a leading or trailing slash. Existing bucket files stay separate from the project drive.")
                .font(.caption)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
        }
    }

    private var credentials: some View {
        VStack(alignment: .leading, spacing: 9) {
            Divider()

            Grid(alignment: .leading, horizontalSpacing: 14, verticalSpacing: 8) {
                fieldRow("Access key ID") {
                    SecureField("Access key ID", text: $draft.accessKeyID)
                        .focused($focus, equals: .accessKeyID)
                }
                fieldRow("Secret access key") {
                    SecureField("Secret access key", text: $draft.secretAccessKey)
                        .focused($focus, equals: .secretAccessKey)
                }
            }
            .labelsHidden()
            .textFieldStyle(.roundedBorder)

            VStack(alignment: .leading, spacing: 4) {
                Toggle("Remember and reconnect on launch", isOn: $draft.remember)
                Text("Saves the project and keys in Keychain. Disconnecting or mounting with Remember off clears any saved project.")
                    .font(.caption)
                    .foregroundStyle(.secondary)
                    .fixedSize(horizontal: false, vertical: true)
            }
        }
    }

    private var storageSettings: some View {
        VStack(alignment: .leading, spacing: 7) {
            HStack(spacing: 7) {
                Text("Read cache")
                    .accessibilityHidden(true)
                TextField("Read cache in mebibytes", text: $draft.cacheMiB)
                    .labelsHidden()
                    .textFieldStyle(.roundedBorder)
                    .frame(width: 68)
                    .focused($focus, equals: .cacheMiB)
                Text("MiB")
                    .foregroundStyle(.secondary)
                    .accessibilityHidden(true)
            }

            let range = ProjectProfile.cacheMiBRange
            Text("Read data stays in memory. Set \(range.lowerBound)–\(range.upperBound) MiB. Use \(range.lowerBound) to turn caching off.")
                .font(.caption)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)

            Text("The local journal keeps pending edits on this Mac for recovery when you mount the same project again.")
                .font(.caption)
                .foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    private func fieldRow<Content: View>(_ label: String, @ViewBuilder content: () -> Content) -> some View {
        GridRow {
            Text(label)
                .frame(width: 114, alignment: .leading)
                .accessibilityHidden(true)
            content()
        }
    }

    private func submit() {
        if mount.controller.startProject(
            provider: draft.projectProvider,
            bucket: draft.bucket,
            prefix: draft.prefix,
            cacheMiB: draft.cacheMiB,
            accessKeyID: draft.accessKeyID,
            secretAccessKey: draft.secretAccessKey,
            reconnectOnLaunch: draft.remember
        ) {
            draft.clearCredentials()
        } else if case .invalidProject(let error) = mount.state.status {
            switch error {
            case .accountID: focus = .accountID
            case .bucket: focus = .bucket
            case .prefix: focus = .prefix
            case .accessKeyID: focus = .accessKeyID
            case .secretAccessKey: focus = .secretAccessKey
            case .cacheMiB:
                showStorage = true
                focus = .cacheMiB
            }
        }
    }
}
