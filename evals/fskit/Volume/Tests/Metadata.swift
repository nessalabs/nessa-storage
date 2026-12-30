// Compile this test after concatenating it to LabVolume.swift in a single source file.
import Darwin
import Foundation
import FSKit

private actor Fixture: MovieSource {
    var opens = 0
    var closes = 0

    func readerOpened() { opens += 1 }
    func readerClosed() { closes += 1 }

    let name = "stream.mp4"
    let size = 14_739_201

    func read(offset: Int, length: Int) async throws -> Data {
        Data(repeating: 42, count: length)
    }
}

private extension LabVolume {
    var rootForCheck: FSItem { root }
}

@main private struct MetadataCheck {
    static func main() async throws {
        let source = Fixture()
        let volume = LabVolume(source: source)
        let secondVolume = LabVolume(source: Fixture())
        precondition(volume.volumeID.uuid != secondVolume.volumeID.uuid)

        let root = volume.rootForCheck
        let (movie, name) = try await volume.lookupItem(named: FSFileName(string: "stream.mp4"), inDirectory: root)
        precondition(name.string == "stream.mp4")

        let request = FSItem.GetAttributesRequest()
        request.wantedAttributes = [.type, .mode, .size, .fileID, .parentID, .modifyTime, .accessTime]
        let rootMetadata = try await volume.attributes(request, of: root)
        let fileMetadata = try await volume.attributes(request, of: movie)
        precondition(rootMetadata.type == .directory && rootMetadata.fileID == .rootDirectory)
        precondition(fileMetadata.type == .file && fileMetadata.fileID.rawValue == 3)
        precondition(fileMetadata.parentID == rootMetadata.fileID)
        precondition(fileMetadata.size == UInt64(Fixture().size))
        precondition(fileMetadata.mode == 0o444)
        precondition(fileMetadata.isValid(.size) && !fileMetadata.isValid(.birthTime))
        precondition(fileMetadata.modifyTime.tv_sec > 0)
        precondition(volume.volumeStatistics.fileSystemTypeName == "nessalab")
        precondition(volume.volumeStatistics.totalBytes == UInt64(Fixture().size))

        let attrs = try await volume.xattrs(of: movie)
        precondition(attrs.isEmpty)
        if #available(macOS 26.4, *) {
            precondition(volume.requestedMountOptions.contains(.readOnly))
        }
        do {
            try await volume.openItem(movie, modes: .write)
            preconditionFailure("Write open succeeded")
        } catch let error as POSIXError {
            precondition(error.code == .EROFS)
        }

        try await volume.openItem(movie, modes: .read)
        try await volume.closeItem(movie, modes: .read)
        try await volume.openItem(root, modes: .read)
        try await volume.closeItem(root, modes: .read)
        let opens = await source.opens
        let closes = await source.closes
        precondition(opens == 1 && closes == 1)
        print("FSKit metadata and read-only smoke check passed")
    }
}
