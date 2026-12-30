import CryptoKit
import Foundation

final class MeterHTTP: Sendable {
    enum Representation: String, Decodable, Sendable {
        case original = "stream.mp4"
        case proxy = "proxy.mp4"
        case smallProxy = "proxy-small.mp4"
    }

    struct Movie: Sendable {
        fileprivate let representation: Representation?
        let size: Int
        let sha: String
        let durationSeconds: Double?
        let keyframes: KeyframeIndex?

        var id: String { representation?.rawValue ?? "" }
        var name: String { id }

        init(id: String, name: String, size: Int, sha: String) {
            let original = Representation.original.rawValue
            self.init(representation: id == original && name == original ? .original : nil, size: size, sha: sha)
        }

        fileprivate init(representation: Representation?, size: Int, sha: String, durationSeconds: Double? = nil,
                         keyframes: KeyframeIndex? = nil) {
            self.representation = representation
            self.size = size
            self.sha = sha
            self.durationSeconds = durationSeconds
            self.keyframes = keyframes
        }
    }

    private struct Catalog: Decodable {
        struct Item: Decodable {
            private struct Keyframes: Decodable {
                let sha: String
                let size: Int
                let offsets: [Int]
                let frames: [Int]
            }

            let id: String
            let name: String
            let size: Int
            let sha: String
            let sourceSha: String?
            let durationSeconds: Double?
            let keyframes: KeyframeIndex?

            private enum CodingKeys: String, CodingKey {
                case id, name, size, sha, sourceSha, durationSeconds, frames, keyframes
            }

            init(from decoder: Decoder) throws {
                let values = try decoder.container(keyedBy: CodingKeys.self)
                id = try values.decode(String.self, forKey: .id)
                name = try values.decode(String.self, forKey: .name)
                size = try values.decode(Int.self, forKey: .size)
                sha = try values.decode(String.self, forKey: .sha)
                sourceSha = try values.decodeIfPresent(String.self, forKey: .sourceSha)
                durationSeconds = try? values.decode(Double.self, forKey: .durationSeconds)
                let frameCount = try? values.decode(Int.self, forKey: .frames)
                if !values.contains(.frames) || frameCount != nil,
                   let hint = try? values.decode(Keyframes.self, forKey: .keyframes), hint.sha == sha, hint.size == size {
                    keyframes = KeyframeIndex(size: size, offsets: hint.offsets, frames: hint.frames, frameCount: frameCount)
                } else {
                    keyframes = nil
                }
            }
        }

        let items: [Item]
        let selection: Representation

        private enum CodingKeys: String, CodingKey {
            case items
            case selectedID
        }

        init(from decoder: Decoder) throws {
            let values = try decoder.container(keyedBy: CodingKeys.self)
            items = try values.decode([Item].self, forKey: .items)
            selection = values.contains(.selectedID)
                ? try values.decode(Representation.self, forKey: .selectedID) : .original
        }

        func item(for representation: Representation) throws -> Item {
            let id = representation.rawValue
            let matches = items.filter { $0.id == id || $0.name == id }
            guard matches.count == 1, let item = matches.first, item.id == id, item.name == id,
                  item.size > 0, MeterHTTP.isSHA256Hex(item.sha) else {
                throw LabRangeError.invalidCatalog
            }
            return item
        }
    }

    private static let requestTimeout: TimeInterval = 40

    private let base: URL
    private let token: String
    private let delegate: MeterTransfers
    private let session: URLSession
    private let retry: MeterRangeRetry

    init(token: String, port: UInt16 = 38469, protocols: [AnyClass] = [],
         retry: MeterRangeRetry = MeterRangeRetry()) {
        base = URL(string: "http://127.0.0.1:\(port)")!
        self.token = token
        self.retry = retry
        let configuration = URLSessionConfiguration.ephemeral
        configuration.urlCache = nil
        configuration.requestCachePolicy = .reloadIgnoringLocalCacheData
        configuration.httpCookieStorage = nil
        configuration.urlCredentialStorage = nil
        configuration.httpMaximumConnectionsPerHost = RangeModel.requestLimit
        configuration.timeoutIntervalForRequest = Self.requestTimeout
        configuration.timeoutIntervalForResource = 45
        if !protocols.isEmpty {
            configuration.protocolClasses = protocols
        }
        let delegate = MeterTransfers()
        self.delegate = delegate
        session = URLSession(configuration: configuration, delegate: delegate, delegateQueue: nil)
    }

    deinit {
        session.invalidateAndCancel()
    }

    func movie() async throws -> Movie {
        let response = try await submit("/catalog", range: nil, limit: 1024 * 1024) {
            try Self.requireStatus($0, 200)
        }
        guard let catalog = try? JSONDecoder().decode(Catalog.self, from: response.data) else {
            throw LabRangeError.invalidCatalog
        }
        let original = try catalog.item(for: .original)
        if catalog.selection == .original {
            return Movie(representation: .original, size: original.size, sha: original.sha, keyframes: original.keyframes)
        }
        let proxy = try catalog.item(for: catalog.selection)
        guard proxy.sha != original.sha, proxy.sourceSha == original.sha else {
            throw LabRangeError.invalidCatalog
        }
        return Movie(representation: catalog.selection, size: proxy.size, sha: proxy.sha,
                     durationSeconds: proxy.durationSeconds, keyframes: proxy.keyframes)
    }

    func read(movie: Movie, range: Range<Int>, onPrefix: (@Sendable (Data) -> Void)? = nil) async throws -> Data {
        guard let representation = movie.representation, movie.size > 0, Self.isSHA256Hex(movie.sha) else {
            throw LabRangeError.invalidCatalog
        }
        let bytes = "\(range.lowerBound)-\(range.upperBound - 1)"
        let length = range.count
        let response = try await submit("/content/\(representation.rawValue)?sha=\(movie.sha)", range: "bytes=\(bytes)",
                                        limit: length, retryRange: true, onPrefix: onPrefix) {
            try Self.requireStatus($0, 206)
            if let encoding = $0.value(forHTTPHeaderField: "Content-Encoding"),
               encoding.caseInsensitiveCompare("identity") != .orderedSame {
                throw LabRangeError.invalidResponse
            }
            guard $0.value(forHTTPHeaderField: "Content-Range") == "bytes \(bytes)/\(movie.size)" else {
                throw LabRangeError.invalidContentRange
            }
            guard $0.value(forHTTPHeaderField: "ETag") == "\"\(movie.sha)\"" else {
                throw LabRangeError.versionMismatch
            }
            guard $0.value(forHTTPHeaderField: "Content-Length").flatMap(Int.init) == length else {
                throw LabRangeError.invalidLength
            }
        }
        guard response.data.count == length else { throw LabRangeError.invalidLength }
        guard let checksum = response.checksum else {
            throw LabRangeError.invalidResponse
        }
        guard Self.sha256Hex(response.data) == checksum else { throw LabRangeError.versionMismatch }
        return response.data
    }

    fileprivate static func isSHA256Hex(_ value: String) -> Bool {
        value.utf8.count == 64 && value.utf8.allSatisfy { (48...57).contains($0) || (97...102).contains($0) }
    }

    fileprivate static func sha256Hex(_ data: Data) -> String {
        SHA256.hash(data: data).map { String(format: "%02x", $0) }.joined()
    }

    private func submit(_ path: String, range: String?, limit: Int, retryRange: Bool = false,
                        onPrefix: (@Sendable (Data) -> Void)? = nil,
                        validate: @escaping @Sendable (HTTPURLResponse) throws -> Void) async throws -> MeterResponse {
        var request = URLRequest(url: URL(string: path, relativeTo: base)!.absoluteURL,
                                 timeoutInterval: Self.requestTimeout)
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("identity", forHTTPHeaderField: "Accept-Encoding")
        request.setValue("no-cache, no-store", forHTTPHeaderField: "Cache-Control")
        request.setValue(range, forHTTPHeaderField: "Range")
        let prefixDelivery = onPrefix.map(MeterPrefixDelivery.init)
        do {
            if retryRange {
                return try await retry.run {
                    try await transfer(request, limit: limit, prefixDelivery: prefixDelivery, validate: validate)
                }
            }
            return try await transfer(request, limit: limit, prefixDelivery: prefixDelivery, validate: validate)
        } catch let error as LabRangeError {
            throw error
        } catch {
            try Task.checkCancellation()
            throw LabRangeError.transport((error as NSError).code)
        }
    }

    private func transfer(_ request: URLRequest, limit: Int,
                          prefixDelivery: MeterPrefixDelivery?,
                          validate: @escaping @Sendable (HTTPURLResponse) throws -> Void) async throws -> MeterResponse {
        let cancellation = MeterTransferCancellation()
        let response: MeterResponse = try await withTaskCancellationHandler {
            try Task.checkCancellation()
            return try await withCheckedThrowingContinuation { continuation in
                let task = session.dataTask(with: request)
                delegate.register(task, limit: limit, prefixDelivery: prefixDelivery,
                                  validate: validate, continuation: continuation)
                cancellation.start(task)
            }
        } onCancel: {
            cancellation.cancel()
        }
        try Task.checkCancellation()
        return response
    }

    private static func requireStatus(_ response: HTTPURLResponse, _ expected: Int) throws {
        guard response.statusCode == expected else { throw LabRangeError.httpStatus(response.statusCode) }
    }
}

private struct MeterResponse: Sendable {
    let data: Data
    let checksum: String?
}

struct MeterRangeRetry: Sendable {
    private let sleep: @Sendable (Duration) async throws -> Void

    init(sleep: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) }) {
        self.sleep = sleep
    }

    func run<Response>(_ attempt: () async throws -> Response) async throws -> Response {
        do {
            return try await attempt()
        } catch {
            guard Self.isTransient(error) else { throw error }
            try Task.checkCancellation()
            try await sleep(.milliseconds(250))
            try Task.checkCancellation()
            return try await attempt()
        }
    }

    private static func isTransient(_ error: Error) -> Bool {
        switch error {
        case LabRangeError.httpStatus(502), LabRangeError.httpStatus(503), LabRangeError.httpStatus(504):
            return true
        default:
            let failure = error as NSError
            guard failure.domain == NSURLErrorDomain else { return false }
            switch URLError.Code(rawValue: failure.code) {
            case .timedOut, .networkConnectionLost, .cannotConnectToHost, .notConnectedToInternet:
                return true
            default:
                return false
            }
        }
    }
}

private final class MeterTransferCancellation: @unchecked Sendable {
    private let lock = NSLock()
    private var task: URLSessionDataTask?
    private var cancelled = false

    func start(_ task: URLSessionDataTask) {
        let shouldStart = lock.withLock {
            guard !cancelled else { return false }
            self.task = task
            return true
        }
        if shouldStart {
            task.resume()
        } else {
            task.cancel()
        }
    }

    func cancel() {
        let running = lock.withLock {
            cancelled = true
            return task
        }
        running?.cancel()
    }
}

private final class MeterPrefixDelivery: @unchecked Sendable {
    private let lock = NSLock()
    private var callback: (@Sendable (Data) -> Void)?

    init(_ callback: @escaping @Sendable (Data) -> Void) {
        self.callback = callback
    }

    func deliver(_ data: Data) {
        let notify = lock.withLock {
            let notify = callback
            callback = nil
            return notify
        }
        notify?(data)
    }
}

private final class MeterTransfers: NSObject, URLSessionDataDelegate, @unchecked Sendable {
    private struct Transfer {
        let limit: Int
        let prefixDelivery: MeterPrefixDelivery?
        let validate: @Sendable (HTTPURLResponse) throws -> Void
        let continuation: CheckedContinuation<MeterResponse, Error>
        var data = Data()
        var checksum: String?
        var prefixChecksum: String?
        var failure: Error?
    }

    private enum BodyResult {
        case accepted
        case rejected
        case verifiedPrefix(Data, MeterPrefixDelivery)
    }

    private let lock = NSLock()
    private var transfers: [Int: Transfer] = [:]

    func register(_ task: URLSessionDataTask, limit: Int,
                  prefixDelivery: MeterPrefixDelivery?,
                  validate: @escaping @Sendable (HTTPURLResponse) throws -> Void,
                  continuation: CheckedContinuation<MeterResponse, Error>) {
        lock.withLock {
            transfers[task.taskIdentifier] = Transfer(limit: limit, prefixDelivery: prefixDelivery,
                                                      validate: validate, continuation: continuation)
        }
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, willPerformHTTPRedirection response: HTTPURLResponse,
                    newRequest request: URLRequest, completionHandler: @escaping @Sendable (URLRequest?) -> Void) {
        completionHandler(nil)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                    completionHandler: @escaping @Sendable (URLSession.ResponseDisposition) -> Void) {
        let disposition: URLSession.ResponseDisposition = lock.withLock {
            let id = dataTask.taskIdentifier
            guard let validate = transfers[id]?.validate, let limit = transfers[id]?.limit else { return .cancel }
            do {
                guard let response = response as? HTTPURLResponse else { throw LabRangeError.invalidResponse }
                try validate(response)
                if response.statusCode == 206 {
                    let checksum = response.value(forHTTPHeaderField: "X-Lab-SHA256").flatMap {
                        MeterHTTP.isSHA256Hex($0) ? $0 : nil
                    }
                    transfers[id]?.checksum = checksum
                    let blockSize = RangeModel.blockSize
                    if limit > blockSize, limit <= 2 * blockSize,
                       let prefixChecksum = response.value(forHTTPHeaderField: "X-Lab-Prefix-SHA256") {
                        guard checksum != nil, MeterHTTP.isSHA256Hex(prefixChecksum) else {
                            throw LabRangeError.invalidResponse
                        }
                        transfers[id]?.prefixChecksum = prefixChecksum
                    }
                }
                return .allow
            } catch {
                transfers[id]?.failure = error
                return .cancel
            }
        }
        completionHandler(disposition)
    }

    func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        let result: BodyResult = lock.withLock {
            let id = dataTask.taskIdentifier
            guard let limit = transfers[id]?.limit, let count = transfers[id]?.data.count,
                  transfers[id]?.failure == nil else { return .rejected }
            guard data.count <= limit - count else {
                transfers[id]?.failure = LabRangeError.invalidLength
                return .rejected
            }
            transfers[id]?.data.append(data)
            let blockSize = RangeModel.blockSize
            guard count + data.count >= blockSize,
                  let checksum = transfers[id]?.prefixChecksum,
                  let prefix = transfers[id]?.data.subdata(in: 0..<blockSize) else { return .accepted }
            guard MeterHTTP.sha256Hex(prefix) == checksum else {
                transfers[id]?.failure = LabRangeError.versionMismatch
                return .rejected
            }
            transfers[id]?.prefixChecksum = nil
            guard let delivery = transfers[id]?.prefixDelivery else { return .accepted }
            return .verifiedPrefix(prefix, delivery)
        }
        switch result {
        case .accepted:
            break
        case .rejected:
            dataTask.cancel()
        case let .verifiedPrefix(prefix, delivery):
            delivery.deliver(prefix)
        }
    }

    func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        guard let transfer = lock.withLock({ transfers.removeValue(forKey: task.taskIdentifier) }) else { return }
        if let failure = transfer.failure {
            transfer.continuation.resume(throwing: failure)
        } else if let error {
            transfer.continuation.resume(throwing: error)
        } else {
            transfer.continuation.resume(returning: MeterResponse(data: transfer.data, checksum: transfer.checksum))
        }
    }
}
