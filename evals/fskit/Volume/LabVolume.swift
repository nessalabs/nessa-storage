import Darwin
import Foundation
import FSKit

private final class VolumeItem: FSItem {
    let fileName: FSFileName
    let identifier: FSItem.Identifier
    let type: FSItem.ItemType
    let byteCount: Int
    let timestamp: timespec

    init(name: String, identifier: FSItem.Identifier, type: FSItem.ItemType, byteCount: Int, timestamp: timespec) {
        self.fileName = FSFileName(string: name)
        self.identifier = identifier
        self.type = type
        self.byteCount = byteCount
        self.timestamp = timestamp
        super.init()
    }

    func attributes(_ wanted: FSItem.Attribute) -> FSItem.Attributes {
        let attributes = FSItem.Attributes()
        let isDirectory = type == .directory
        if wanted.contains(.type) { attributes.type = type }
        if wanted.contains(.mode) { attributes.mode = isDirectory ? 0o555 : 0o444 }
        if wanted.contains(.linkCount) { attributes.linkCount = isDirectory ? 2 : 1 }
        if wanted.contains(.uid) { attributes.uid = 0 }
        if wanted.contains(.gid) { attributes.gid = 0 }
        if wanted.contains(.flags) { attributes.flags = 0 }
        if wanted.contains(.size) { attributes.size = UInt64(byteCount) }
        if wanted.contains(.allocSize) { attributes.allocSize = UInt64(byteCount) }
        if wanted.contains(.fileID) { attributes.fileID = identifier }
        if wanted.contains(.parentID) { attributes.parentID = isDirectory ? .parentOfRoot : .rootDirectory }
        if wanted.contains(.accessTime) { attributes.accessTime = timestamp }
        if wanted.contains(.modifyTime) { attributes.modifyTime = timestamp }
        if wanted.contains(.changeTime) { attributes.changeTime = timestamp }
        if wanted.contains(.birthTime) { attributes.birthTime = timestamp }
        if wanted.contains(.addedTime) { attributes.addedTime = timestamp }
        if wanted.contains(.supportsLimitedXAttrs) { attributes.supportsLimitedXAttrs = false }
        return attributes
    }
}

final class LabVolume: FSVolume, FSVolume.Operations, FSVolume.ReadWriteOperations,
    FSVolume.OpenCloseOperations, FSVolume.XattrOperations
{
    private let source: any MovieSource
    private let root: VolumeItem
    private let movie: VolumeItem
    private let fileSystemTypeName: String
    private let movieName: String

    init(source: any MovieSource, fileSystemTypeName: String = "nessalab") {
        self.source = source
        self.fileSystemTypeName = fileSystemTypeName
        let movieName = source.name
        self.movieName = movieName
        let timestamp = timespec(tv_sec: Int(Date().timeIntervalSince1970), tv_nsec: 0)
        self.root = VolumeItem(
            name: "/", identifier: .rootDirectory, type: .directory, byteCount: 0, timestamp: timestamp
        )
        self.movie = VolumeItem(
            name: movieName, identifier: .init(3), type: .file, byteCount: source.size, timestamp: timestamp
        )
        super.init(volumeID: .init(), volumeName: FSFileName(string: "Floci Stream"))
    }

    let maximumLinkCount = 2
    let maximumNameLength = 255
    let restrictsOwnershipChanges = true
    let truncatesLongNames = false
    let maximumXattrSize = 0
    let maximumFileSize = UInt64(Int.max)

    @available(macOS 26.4, *)
    var requestedMountOptions: FSVolume.MountOptions { .readOnly }

    var supportedVolumeCapabilities: FSVolume.SupportedCapabilities {
        let capabilities = FSVolume.SupportedCapabilities()
        capabilities.caseFormat = .sensitive
        capabilities.supportsFastStatFS = true
        capabilities.supports2TBFiles = true
        capabilities.doesNotSupportSettingFilePermissions = true
        return capabilities
    }

    var volumeStatistics: FSStatFSResult {
        let statistics = FSStatFSResult(fileSystemTypeName: fileSystemTypeName)
        statistics.blockSize = 4096
        statistics.ioSize = 128 * 1024
        statistics.totalBytes = UInt64(clamping: movie.byteCount)
        statistics.usedBytes = statistics.totalBytes
        statistics.totalFiles = 2
        return statistics
    }

    func activate(options: FSTaskOptions) async throws -> FSItem {
        guard movie.byteCount > 0,
              !movieName.isEmpty,
              movieName.utf8.count <= maximumNameLength,
              !movieName.utf8.contains(0),
              !movieName.contains("/"),
              movieName != ".",
              movieName != ".."
        else { throw POSIXError(.EINVAL) }
        return root
    }

    func mount(options: FSTaskOptions) async throws {}
    func unmount() async {}
    func deactivate(options: FSDeactivateOptions) async throws {}
    func synchronize(flags: FSSyncFlags) async throws {}
    func reclaimItem(_ item: FSItem) async throws {}

    func lookupItem(named name: FSFileName, inDirectory directory: FSItem) async throws -> (FSItem, FSFileName) {
        guard directory === root else { throw POSIXError(.ENOTDIR) }
        if name.data == movie.fileName.data { return (movie, movie.fileName) }
        if name.string == "." || name.string == ".." { return (root, name) }
        throw POSIXError(.ENOENT)
    }

    func attributes(_ request: FSItem.GetAttributesRequest, of item: FSItem) async throws -> FSItem.Attributes {
        try volumeItem(item).attributes(request.wantedAttributes)
    }

    func enumerateDirectory(
        _ directory: FSItem,
        startingAt cookie: FSDirectoryCookie,
        verifier: FSDirectoryVerifier,
        attributes request: FSItem.GetAttributesRequest?,
        packer: FSDirectoryEntryPacker
    ) async throws -> FSDirectoryVerifier {
        guard directory === root else { throw POSIXError(.ENOTDIR) }
        let currentVerifier = FSDirectoryVerifier(rawValue: 1)
        let index = cookie == .initial ? 0 : cookie.rawValue
        guard index <= 3, verifier == .initial || verifier == currentVerifier else {
            throw FSError(.invalidDirectoryCookie)
        }
        if request == nil {
            if index == 0 && !packEntry(".", item: root, next: 1, packer: packer) {
                return currentVerifier
            }
            if index <= 1 && !packEntry("..", item: root, next: 2, packer: packer) {
                return currentVerifier
            }
        }
        if index <= 2 {
            _ = packer.packEntry(
                name: movie.fileName,
                itemType: movie.type,
                itemID: movie.identifier,
                nextCookie: FSDirectoryCookie(rawValue: 3),
                attributes: request.map { movie.attributes($0.wantedAttributes) }
            )
        }
        return currentVerifier
    }

    private func packEntry(
        _ name: String, item: VolumeItem, next: UInt64, packer: FSDirectoryEntryPacker
    ) -> Bool {
        packer.packEntry(
            name: FSFileName(string: name),
            itemType: item.type,
            itemID: item.identifier,
            nextCookie: FSDirectoryCookie(rawValue: next),
            attributes: nil
        )
    }

    private func volumeItem(_ item: FSItem) throws -> VolumeItem {
        if item === root { return root }
        if item === movie { return movie }
        throw POSIXError(.ENOENT)
    }

    func openItem(_ item: FSItem, modes: FSVolume.OpenModes) async throws {
        _ = try volumeItem(item)
        if modes.contains(.write) { throw POSIXError(.EROFS) }
        if item === movie { await source.readerOpened() }
    }

    func closeItem(_ item: FSItem, modes: FSVolume.OpenModes) async throws {
        if item === movie { await source.readerClosed() }
    }

    func read(from item: FSItem, at offset: off_t, length: Int, into buffer: FSMutableFileDataBuffer) async throws -> Int {
        guard item === movie else { throw POSIXError(.EISDIR) }
        guard let start = Int(exactly: offset), start >= 0, length >= 0 else {
            throw POSIXError(.EINVAL)
        }
        guard start < movie.byteCount, length > 0 else { return 0 }
        let byteCount = min(length, movie.byteCount - start)
        guard byteCount <= buffer.length else { throw POSIXError(.EIO) }
        let maximumChunkSize = 1024 * 1024
        var copied = 0
        while copied < byteCount {
            let chunkSize = min(maximumChunkSize, byteCount - copied)
            let data = try await source.read(offset: start + copied, length: chunkSize)
            guard data.count == chunkSize else { throw POSIXError(.EIO) }
            buffer.withUnsafeMutableBytes { destination in
                let range = copied..<(copied + chunkSize)
                _ = data.copyBytes(to: UnsafeMutableRawBufferPointer(rebasing: destination[range]), count: chunkSize)
            }
            copied += chunkSize
        }
        return byteCount
    }

    func write(contents: Data, to item: FSItem, at offset: off_t) async throws -> Int {
        throw POSIXError(.EROFS)
    }

    func createItem(
        named name: FSFileName, type: FSItem.ItemType, inDirectory directory: FSItem,
        attributes: FSItem.SetAttributesRequest
    ) async throws -> (FSItem, FSFileName) {
        throw POSIXError(.EROFS)
    }

    func createSymbolicLink(
        named name: FSFileName, inDirectory directory: FSItem, attributes: FSItem.SetAttributesRequest,
        linkContents: FSFileName
    ) async throws -> (FSItem, FSFileName) {
        throw POSIXError(.EROFS)
    }

    func createLink(to item: FSItem, named name: FSFileName, inDirectory directory: FSItem) async throws -> FSFileName {
        throw POSIXError(.EROFS)
    }

    func renameItem(
        _ item: FSItem, inDirectory source: FSItem, named name: FSFileName, to destinationName: FSFileName,
        inDirectory destination: FSItem, overItem: FSItem?
    ) async throws -> FSFileName {
        throw POSIXError(.EROFS)
    }

    func removeItem(_ item: FSItem, named name: FSFileName, fromDirectory directory: FSItem) async throws {
        throw POSIXError(.EROFS)
    }

    func setAttributes(_ attributes: FSItem.SetAttributesRequest, on item: FSItem) async throws -> FSItem.Attributes {
        throw POSIXError(.EROFS)
    }

    func readSymbolicLink(_ item: FSItem) async throws -> FSFileName {
        throw POSIXError(.EINVAL)
    }

    func xattr(named name: FSFileName, of item: FSItem) async throws -> Data {
        _ = try volumeItem(item)
        throw POSIXError(.ENOATTR)
    }

    func xattrs(of item: FSItem) async throws -> [FSFileName] {
        _ = try volumeItem(item)
        return []
    }

    func setXattr(named name: FSFileName, to value: Data?, on item: FSItem, policy: FSVolume.SetXattrPolicy) async throws {
        throw POSIXError(.EROFS)
    }
}
