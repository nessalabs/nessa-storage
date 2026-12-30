import Foundation

protocol MovieSource: Sendable {
    var name: String { get }
    var size: Int { get }
    func readerOpened() async
    func readerClosed() async
    func read(offset: Int, length: Int) async throws -> Data
}
