import Foundation

private let sha = String(repeating: "a", count: 64)
private let size = 2 * 1024 * 1024
private let bodyChecksum = "b2b319a671a9a8f6cdbd7d47594f67859f5c8c83c51ea3edb672835cc4de7d6a"
private let interruptedChecksum = "4689a79943566678fcb6c278d5d219848f85df420e88349ab7e20937390068b5"
private let pinnedMovie = MeterHTTP.Movie(id: "stream.mp4", name: "stream.mp4", size: size, sha: sha)
private let blockSize = RangeModel.blockSize
private let pairSize = 2 * blockSize
private let prefixChecksum = "c1afafea26094408087969ece791d1b52493cf332d8b95729cc2cf2bfd202b78"
private let pairChecksum = "78db80f8dd6ae11fe8cba126b9816333ba2750953376b08e0b8a056053492724"
private let prefix = Data(repeating: 11, count: blockSize)
private let pair = prefix + Data(repeating: 29, count: blockSize)

private struct RetryTestFailure: Error {
    let message: String
}

private func require(_ condition: Bool, _ message: String) throws {
    guard condition else { throw RetryTestFailure(message: message) }
}

private func expect(_ expected: LabRangeError, _ operation: () async throws -> Data) async throws {
    do {
        _ = try await operation()
        throw RetryTestFailure(message: "expected \(expected)")
    } catch let error as LabRangeError {
        try require(error == expected, "expected \(expected), got \(error)")
    }
}

private func until(_ condition: () -> Bool) async throws {
    for _ in 0..<200 {
        if condition() { return }
        try await Task.sleep(for: .milliseconds(5))
    }
    throw RetryTestFailure(message: "timed out waiting for mock transport")
}

private final class ReceivedPrefixes: @unchecked Sendable {
    private let lock = NSLock()
    private var values: [Data] = []

    var blocks: [Data] { lock.withLock { values } }

    func record(_ data: Data) {
        lock.withLock { values.append(data) }
    }
}

private final class RetryFixture: @unchecked Sendable {
    enum Reply {
        case status(Int)
        case body(Int, headers: [String: String] = [:], checksum: String? = bodyChecksum, byte: UInt8 = 37)
        case pair(prefixDigest: String? = prefixChecksum, fullDigest: String? = pairChecksum,
                  etag: String = sha, tailByte: UInt8 = 29, holdTail: Bool = false)
        case interruptedBody
        case transport(NSError)
        case held
    }

    let token = UUID().uuidString
    private let replies: [Reply]
    private let lock = NSLock()
    private var started: [URLRequest] = []
    private var stopped = 0
    private var delays: [Duration] = []
    private var heldTail: ((URLError?) -> Void)?

    init(_ replies: [Reply]) {
        self.replies = replies
    }

    var requests: [URLRequest] { lock.withLock { started } }
    var stopCount: Int { lock.withLock { stopped } }
    var backoffs: [Duration] { lock.withLock { delays } }
    var hasHeldTail: Bool { lock.withLock { heldTail != nil } }

    func start(_ request: URLRequest) -> Reply {
        lock.withLock {
            let index = started.count
            started.append(request)
            return index < replies.count ? replies[index] : .status(418)
        }
    }

    func stop() {
        lock.withLock {
            stopped += 1
            heldTail = nil
        }
    }

    func backoff(_ duration: Duration) {
        lock.withLock { delays.append(duration) }
    }

    func holdTail(_ send: @escaping (URLError?) -> Void) {
        lock.withLock { heldTail = send }
    }

    func releaseTail(failingWith error: URLError? = nil) {
        let send = lock.withLock {
            let send = heldTail
            heldTail = nil
            return send
        }
        send?(error)
    }

    func meter(holdBackoff: Bool = false) -> MeterHTTP {
        RetryProtocol.add(self)
        return MeterHTTP(token: token, protocols: [RetryProtocol.self], retry: MeterRangeRetry { duration in
            self.backoff(duration)
            if holdBackoff { try await Task.sleep(for: .seconds(30)) }
        })
    }
}

private final class RetryProtocol: URLProtocol, @unchecked Sendable {
    private final class Fixtures: @unchecked Sendable {
        let lock = NSLock()
        var byToken: [String: RetryFixture] = [:]
    }

    private static let fixtures = Fixtures()

    static func add(_ fixture: RetryFixture) {
        fixtures.lock.withLock { fixtures.byToken[fixture.token] = fixture }
    }

    private var fixture: RetryFixture? {
        guard let bearer = request.value(forHTTPHeaderField: "Authorization"), bearer.hasPrefix("Bearer ") else {
            return nil
        }
        return Self.fixtures.lock.withLock { Self.fixtures.byToken[String(bearer.dropFirst("Bearer ".count))] }
    }

    override class func canInit(with request: URLRequest) -> Bool { true }

    override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }

    override func startLoading() {
        guard let fixture, let url = request.url else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        switch fixture.start(request) {
        case .status(let status):
            respond(url, status: status)
            client?.urlProtocolDidFinishLoading(self)
        case .body(let count, var headers, let checksum, let byte):
            headers["X-Lab-SHA256"] = checksum
            respond(url, status: 206, headers: headers)
            client?.urlProtocol(self, didLoad: Data(repeating: byte, count: count))
            client?.urlProtocolDidFinishLoading(self)
        case .pair(let prefixDigest, let fullDigest, let etag, let tailByte, let holdTail):
            let firstChunkSize = blockSize / 3
            let tailBytesInSecondChunk = 23
            var headers = [
                "Content-Range": "bytes 0-\(pairSize - 1)/\(size)",
                "Content-Length": "\(pairSize)",
                "ETag": "\"\(etag)\""
            ]
            headers["X-Lab-Prefix-SHA256"] = prefixDigest
            headers["X-Lab-SHA256"] = fullDigest
            respond(url, status: 206, headers: headers)
            client?.urlProtocol(self, didLoad: prefix.prefix(firstChunkSize))
            let secondChunk = prefix.dropFirst(firstChunkSize) + Data(repeating: tailByte,
                                                                      count: tailBytesInSecondChunk)
            client?.urlProtocol(self, didLoad: secondChunk)
            let sendTail: (URLError?) -> Void = { [weak self] error in
                guard let self else { return }
                if let error {
                    self.client?.urlProtocol(self, didFailWithError: error)
                    return
                }
                self.client?.urlProtocol(self, didLoad: Data(repeating: tailByte,
                                                             count: blockSize - tailBytesInSecondChunk))
                self.client?.urlProtocolDidFinishLoading(self)
            }
            if holdTail {
                fixture.holdTail(sendTail)
            } else {
                sendTail(nil)
            }
        case .interruptedBody:
            respond(url, status: 206, headers: ["X-Lab-SHA256": interruptedChecksum])
            client?.urlProtocol(self, didLoad: Data(repeating: 88, count: size / 2))
            client?.urlProtocol(self, didFailWithError: URLError(.networkConnectionLost))
        case .transport(let error):
            client?.urlProtocol(self, didFailWithError: error)
        case .held:
            break
        }
    }

    override func stopLoading() {
        fixture?.stop()
    }

    private func respond(_ url: URL, status: Int, headers: [String: String] = [:]) {
        let defaults = [
            "Content-Range": "bytes 0-\(size - 1)/\(size)",
            "Content-Length": "\(size)",
            "ETag": "\"\(sha)\"",
            "Content-Encoding": "identity"
        ]
        let response = HTTPURLResponse(url: url, statusCode: status, httpVersion: "HTTP/1.1",
                                       headerFields: defaults.merging(headers) { _, value in value })!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    }
}

@main
private enum RetryTests {
    static func main() async throws {
        try await replaysPinnedRange()
        try await retriesGatewayFailures()
        try await exhaustsAttempts()
        try await rejectsInvalidResponses()
        try await doesNotRetryCatalog()
        try await cancelsActiveTransfer()
        try await cancelsBackoff()
        try await cancelsBeforeTransfer()
        try await deliversVerifiedPrefixBeforeTail()
        try await deliversVerifiedPrefixOnceAcrossRetry()
        try await rejectsCorruptTailAfterPrefix()
        try await withholdsUnverifiedPrefix()
        try await verifiesFullRangeWithoutPrefixDigest()
        print("Thirteen retry mock scenarios passed.")
    }

    private static func replaysPinnedRange() async throws {
        let fixture = RetryFixture([.interruptedBody, .body(size)])
        let data = try await fixture.meter().read(movie: pinnedMovie, range: 0..<size)
        try require(data == Data(repeating: 37, count: size), "retry included bytes from the interrupted body")
        let requests = fixture.requests
        try require(requests.count == 2, "expected one replay")
        try require(requests[0].url?.absoluteString == "http://127.0.0.1:38469/content/stream.mp4?sha=\(sha)" &&
                    requests[0].url == requests[1].url, "retry changed the pinned URL")
        try require(requests[0].value(forHTTPHeaderField: "Range") == "bytes=0-\(size - 1)" &&
                    requests[0].allHTTPHeaderFields == requests[1].allHTTPHeaderFields,
                    "retry changed the range or request headers")
        try require(fixture.backoffs == [.milliseconds(250)], "unexpected retry schedule")
    }

    private static func retriesGatewayFailures() async throws {
        for status in [502, 503, 504] {
            let fixture = RetryFixture([.status(status), .body(size)])
            let data = try await fixture.meter().read(movie: pinnedMovie, range: 0..<size)
            try require(data.count == size && fixture.requests.count == 2, "did not recover from HTTP \(status)")
        }
    }

    private static func exhaustsAttempts() async throws {
        let timeout = URLError(.timedOut) as NSError
        let refused = URLError(.cannotConnectToHost) as NSError
        let fixture = RetryFixture([.transport(timeout), .transport(refused), .body(size)])
        try await expect(.transport(refused.code)) {
            try await fixture.meter().read(movie: pinnedMovie, range: 0..<size)
        }
        try require(fixture.requests.count == 2 && fixture.backoffs.count == 1, "exceeded retry budget")
    }

    private static func rejectsInvalidResponses() async throws {
        let cases: [(RetryFixture.Reply, LabRangeError)] = [
            (.status(200), .httpStatus(200)),
            (.status(412), .httpStatus(412)),
            (.body(size, headers: ["ETag": "\"unexpected\""]), .versionMismatch),
            (.body(size, headers: ["Content-Range": "bytes 1-\(size)/\(size)"]), .invalidContentRange),
            (.body(size, headers: ["Content-Length": "1"]), .invalidLength),
            (.body(size, headers: ["Content-Encoding": "gzip"]), .invalidResponse),
            (.body(size, checksum: nil), .invalidResponse),
            (.body(size, checksum: bodyChecksum.uppercased()), .invalidResponse),
            (.body(size, byte: 38), .versionMismatch),
            (.body(size - 1, checksum: nil), .invalidLength),
            (.body(size + 1), .invalidLength),
            (.transport(URLError(.cancelled) as NSError), .transport(URLError.cancelled.rawValue)),
            (.transport(NSError(domain: "retry-test", code: URLError.timedOut.rawValue)),
             .transport(URLError.timedOut.rawValue))
        ]
        for (reply, error) in cases {
            let fixture = RetryFixture([reply, .body(size)])
            try await expect(error) { try await fixture.meter().read(movie: pinnedMovie, range: 0..<size) }
            try require(fixture.requests.count == 1 && fixture.backoffs.isEmpty, "retried \(error)")
        }

        let fixture = RetryFixture([.status(503), .body(size, byte: 38)])
        try await expect(.versionMismatch) { try await fixture.meter().read(movie: pinnedMovie, range: 0..<size) }
        try require(fixture.requests.count == 2, "retry did not preserve its validation failure")
    }

    private static func doesNotRetryCatalog() async throws {
        let fixture = RetryFixture([.status(503)])
        try await expect(.httpStatus(503)) {
            _ = try await fixture.meter().movie()
            return Data()
        }
        try require(fixture.requests.count == 1 && fixture.backoffs.isEmpty, "retried a catalog request")
    }

    private static func cancelsActiveTransfer() async throws {
        let fixture = RetryFixture([.held])
        let meter = fixture.meter()
        let reader = Task { try await meter.read(movie: pinnedMovie, range: 0..<size) }
        defer { reader.cancel() }
        try await until { fixture.requests.count == 1 }
        reader.cancel()
        try await until { fixture.stopCount == 1 }
        try await expectCancellation(reader)
        try require(fixture.requests.count == 1 && fixture.backoffs.isEmpty, "retried a cancelled request")
    }

    private static func cancelsBackoff() async throws {
        let fixture = RetryFixture([.status(503), .body(size)])
        let meter = fixture.meter(holdBackoff: true)
        let reader = Task { try await meter.read(movie: pinnedMovie, range: 0..<size) }
        defer { reader.cancel() }
        try await until { fixture.backoffs.count == 1 }
        reader.cancel()
        try await expectCancellation(reader)
        try require(fixture.requests.count == 1, "cancellation during backoff allowed a new attempt")
    }

    private static func cancelsBeforeTransfer() async throws {
        let fixture = RetryFixture([.body(size)])
        let meter = fixture.meter()
        let reader = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await meter.read(movie: pinnedMovie, range: 0..<size)
        }
        try await expectCancellation(reader)
        try require(fixture.requests.isEmpty && fixture.backoffs.isEmpty, "started a previously cancelled read")
    }

    private static func deliversVerifiedPrefixBeforeTail() async throws {
        let fixture = RetryFixture([.pair(holdTail: true)])
        let meter = fixture.meter()
        let received = ReceivedPrefixes()
        let reader = Task {
            try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
        }
        defer { reader.cancel() }
        try await until { fixture.hasHeldTail && !received.blocks.isEmpty }
        try require(received.blocks == [prefix], "did not deliver only the first block while the tail was held")
        fixture.releaseTail()
        let data = try await reader.value
        try require(data == pair, "did not return the entire verified pair")
        try require(received.blocks == [prefix], "delivered the prefix again after the tail")
    }

    private static func deliversVerifiedPrefixOnceAcrossRetry() async throws {
        let fixture = RetryFixture([.pair(holdTail: true), .pair(), .pair()])
        let meter = fixture.meter()
        let received = ReceivedPrefixes()
        let reader = Task {
            try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
        }
        defer { reader.cancel() }
        try await until { fixture.hasHeldTail && !received.blocks.isEmpty }
        try require(received.blocks == [prefix], "did not deliver one verified prefix before the loss")
        fixture.releaseTail(failingWith: URLError(.networkConnectionLost))
        let data = try await reader.value
        try require(data == pair, "did not return the entire verified pair after retry")
        try require(fixture.requests.count == 2 && fixture.backoffs == [.milliseconds(250)],
                    "did not retry the pinned pair once")
        try require(received.blocks == [prefix], "delivered the verified prefix again on retry")

        let next = try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
        try require(next == pair, "did not return the entire verified pair on the next read")
        try require(received.blocks == [prefix, prefix], "did not deliver the prefix on an independent read")
    }

    private static func rejectsCorruptTailAfterPrefix() async throws {
        let fixture = RetryFixture([.pair(tailByte: 30, holdTail: true)])
        let meter = fixture.meter()
        let received = ReceivedPrefixes()
        let reader = Task {
            try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
        }
        defer { reader.cancel() }
        try await until { fixture.hasHeldTail && !received.blocks.isEmpty }
        try require(received.blocks == [prefix], "did not deliver the independently verified first block")
        fixture.releaseTail()
        try await expect(.versionMismatch) { try await reader.value }
        try require(received.blocks == [prefix], "the corrupt tail changed the verified prefix deliveries")
        try require(fixture.requests.count == 1 && fixture.backoffs.isEmpty, "retried a corrupt tail")
    }

    private static func withholdsUnverifiedPrefix() async throws {
        let cases: [(RetryFixture.Reply, LabRangeError)] = [
            (.pair(prefixDigest: pairChecksum), .versionMismatch),
            (.pair(prefixDigest: prefixChecksum.uppercased()), .invalidResponse),
            (.pair(etag: "stale"), .versionMismatch),
            (.pair(fullDigest: pairChecksum.uppercased()), .invalidResponse),
            (.pair(fullDigest: nil), .invalidResponse)
        ]
        for (reply, error) in cases {
            let fixture = RetryFixture([reply])
            let meter = fixture.meter()
            let received = ReceivedPrefixes()
            try await expect(error) {
                try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
            }
            try require(received.blocks.isEmpty, "released a prefix for \(error)")
            try require(fixture.requests.count == 1 && fixture.backoffs.isEmpty, "retried \(error)")
        }
    }

    private static func verifiesFullRangeWithoutPrefixDigest() async throws {
        for tailByte: UInt8 in [29, 30] {
            let fixture = RetryFixture([.pair(prefixDigest: nil, tailByte: tailByte)])
            let meter = fixture.meter()
            let received = ReceivedPrefixes()
            if tailByte == 29 {
                let data = try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
                try require(data == pair, "did not return the verified pair without the optional prefix digest")
            } else {
                try await expect(.versionMismatch) {
                    try await meter.read(movie: pinnedMovie, range: 0..<pairSize, onPrefix: received.record)
                }
            }
            try require(received.blocks.isEmpty, "released a prefix without its own digest")
        }
    }

    private static func expectCancellation(_ reader: Task<Data, Error>) async throws {
        do {
            _ = try await reader.value
            throw RetryTestFailure(message: "cancelled read returned data")
        } catch is CancellationError {}
    }
}
