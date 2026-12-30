import CryptoKit
import Foundation

private let block = RangeModel.blockSize
private let openingEnd = RangeModel.maximumGroup * block

private struct TestFailure: Error {
    let message: String
}

private func require(_ condition: Bool, _ message: String) throws {
    guard condition else { throw TestFailure(message: message) }
}

private func expect(_ expected: LabRangeError, _ operation: () async throws -> Void) async throws {
    do {
        try await operation()
        throw TestFailure(message: "expected \(expected)")
    } catch let error as LabRangeError {
        try require(error == expected, "expected \(expected), received \(error)")
    }
}

private func markedBytes(_ range: Range<Int>) -> Data {
    var data = Data(capacity: range.count)
    var start = range.lowerBound
    while start < range.upperBound {
        let index = start / block
        let count = min(range.upperBound - start, block - start % block)
        data.append(Data(repeating: UInt8(index % 256), count: count))
        start += count
    }
    return data
}

private actor FetchFixture {
    private(set) var ranges: [Range<Int>] = []
    var calls: [Int] { ranges.map { $0.lowerBound / block } }
    private var nextFailure: Int?

    init(nextFailure: Int? = nil) {
        self.nextFailure = nextFailure
    }

    func fetch(_ range: Range<Int>) async throws -> Data {
        let index = range.lowerBound / block
        ranges.append(range)
        if nextFailure == index {
            nextFailure = nil
            throw LabRangeError.httpStatus(503)
        }
        return markedBytes(range)
    }
}

private final class MovieClock: @unchecked Sendable {
    private let lock = NSLock()
    private var instant = Duration.zero

    var now: Duration { lock.withLock { instant } }

    func advance(by duration: Duration) {
        lock.withLock { instant += duration }
    }
}

private actor UniqueTimedFetch {
    private(set) var covered = Set<Int>()
    private(set) var repeated = false
    let clock: MovieClock

    init(clock: MovieClock) {
        self.clock = clock
    }

    func fetch(_ range: Range<Int>) throws -> Data {
        let blocks = range.lowerBound / block...(range.upperBound - 1) / block
        guard covered.isDisjoint(with: blocks) else {
            repeated = true
            throw LabRangeError.invalidResponse
        }
        if covered.isEmpty { clock.advance(by: .seconds(2)) }
        covered.formUnion(blocks)
        return markedBytes(range)
    }
}

private actor GatedFetch {
    private(set) var ranges: [Range<Int>] = []
    var calls: [Int] { ranges.map { $0.lowerBound / block } }
    private var holds: [Int: [CheckedContinuation<Void, Never>]] = [:]
    private var active = 0
    private(set) var maximumActive = 0
    private var open = false
    private var failure: Int?
    private let failureError: LabRangeError

    init(failure: Int? = nil, failureError: LabRangeError = .httpStatus(503)) {
        self.failure = failure
        self.failureError = failureError
    }

    func fetch(_ range: Range<Int>) async throws -> Data {
        let index = range.lowerBound / block
        ranges.append(range)
        let fails = failure == index
        if fails { failure = nil }
        if !open {
            await withCheckedContinuation {
                holds[index, default: []].append($0)
                active += 1
                maximumActive = max(maximumActive, active)
            }
        }
        if fails { throw failureError }
        return markedBytes(range)
    }

    func release(_ index: Int) {
        for hold in holds.removeValue(forKey: index) ?? [] {
            active -= 1
            hold.resume()
        }
    }

    func releaseAll() {
        open = true
        for index in Array(holds.keys) { release(index) }
    }
}

private actor GatedStreamingFetch {
    private(set) var ranges: [Range<Int>] = []
    private var firstPrefix: (@Sendable (Data) -> Void)?
    private var tail: CheckedContinuation<Void, Never>?
    private var releasedTail = false
    private let corruptTail: Bool

    init(corruptTail: Bool = false) {
        self.corruptTail = corruptTail
    }

    func fetch(_ range: Range<Int>, onPrefix: @escaping @Sendable (Data) -> Void) async throws -> Data {
        ranges.append(range)
        if ranges.count == 1 {
            firstPrefix = onPrefix
            if !releasedTail {
                await withCheckedContinuation { tail = $0 }
            }
            if corruptTail { throw LabRangeError.versionMismatch }
        }
        return markedBytes(range)
    }

    func publishPrefix(_ data: Data) {
        firstPrefix?(data)
    }

    func releaseTail() {
        releasedTail = true
        tail?.resume()
        tail = nil
    }
}

private actor ReadCompletion {
    private(set) var offsets: Set<Int> = []

    func read(_ source: LabSource, offset: Int, length: Int = 1) async throws -> Data {
        defer { offsets.insert(offset) }
        return try await source.read(offset: offset, length: length)
    }
}

private actor StartupTimer {
    private let (events, control) = AsyncStream<Void>.makeStream()
    private(set) var remaining: Duration?
    private(set) var finished = false

    func sleep(_ duration: Duration) async throws {
        remaining = duration
        defer { finished = true }
        for await _ in events { break }
        try Task.checkCancellation()
    }

    func expire() {
        control.finish()
    }
}

private struct StartupFixture {
    static let length = block / 8
    static let first = RangeModel.maximumGroup
    static let afterOpening = Duration.milliseconds(500)
    let fetch: GatedFetch
    let clock: MovieClock
    let timer: StartupTimer
    let trace: TraceSink
    let completion = ReadCompletion()
    let source: LabSource

    init(failure: Int? = nil) {
        let fetch = GatedFetch(failure: failure)
        let clock = MovieClock()
        let timer = StartupTimer()
        let trace = TraceSink()
        self.fetch = fetch
        self.clock = clock
        self.timer = timer
        self.trace = trace
        self.source = LabSource(size: block * 256, access: .movie, fetch: { try await fetch.fetch($0) },
                                trace: { trace.record($0) }, now: { clock.now },
                                sleep: { try await timer.sleep($0) }, playback: true)
    }

    func open() async throws {
        let opening = Task { try await source.read(offset: 0, length: openingEnd) }
        let started = await observed { await fetch.ranges == [0..<openingEnd] }
        if !started { await fetch.releaseAll() }
        clock.advance(by: Self.afterOpening)
        await fetch.release(0)
        try require(started, "startup fixture did not begin with a grouped opening")
        try require(try await opening.value == markedBytes(0..<openingEnd), "startup opening bytes differed")
    }

    func continuation() -> Task<Data, Error> {
        Task { try await completion.read(source, offset: openingEnd, length: Self.length) }
    }

    func demanded() async -> Bool {
        await observed { await fetch.calls.contains(Self.first) }
    }

    func waiting() async -> Bool {
        await observed { await timer.remaining != nil }
    }

    func returned() async -> Bool {
        await observed { await completion.offsets.contains(openingEnd) }
    }

    func releaseAll() async {
        await fetch.releaseAll()
        await timer.expire()
    }

    var fetchCount: Int {
        trace.snapshot.count { if case .fetch = $0 { return true }; return false }
    }

    var plan: RangeModel.Plan {
        var model = RangeModel(size: source.size, playback: true)
        let opening = 0..<openingEnd
        _ = model.plan(for: opening, access: .movie, nextUncached: false, at: .zero)
        model.observe(opening, at: .zero, access: .movie)
        model.recordFetch(bytes: openingEnd, elapsed: Self.afterOpening)
        return model.plan(for: openingEnd..<(openingEnd + Self.length), access: .movie,
                          nextUncached: true, at: Self.afterOpening)
    }
}

private actor CompletionProbe {
    private(set) var canceled: Set<Int> = []

    func recordCancellation(_ id: Int) {
        canceled.insert(id)
    }
}

private func watchCancellation(_ id: Int, source: LabSource, offset: Int,
                               probe: CompletionProbe) -> Task<Void, Error> {
    Task {
        do {
            _ = try await source.read(offset: offset, length: 1)
            throw TestFailure(message: "canceled read returned bytes")
        } catch is CancellationError {
            await probe.recordCancellation(id)
        }
    }
}

private func observed(_ condition: () async -> Bool) async -> Bool {
    for _ in 0..<200 {
        if await condition() { return true }
        try? await Task.sleep(for: .milliseconds(1))
    }
    return false
}

private final class TraceSink: @unchecked Sendable {
    private let lock = NSLock()
    private var events: [LabSource.Trace] = []

    func record(_ event: LabSource.Trace) {
        lock.withLock { events.append(event) }
    }

    var snapshot: [LabSource.Trace] {
        lock.withLock { events }
    }
}

private final class MockMeterProtocol: URLProtocol, @unchecked Sendable {
    private static let sha = String(repeating: "a", count: 64)
    private static let proxySHA = String(repeating: "b", count: 64)
    private static let smallProxySHA = String(repeating: "c", count: 64)

    override class func canInit(with request: URLRequest) -> Bool {
        true
    }

    override class func canonicalRequest(for request: URLRequest) -> URLRequest {
        request
    }

    override func startLoading() {
        guard let url = request.url, url.port == 38469, url.host == "127.0.0.1",
              request.value(forHTTPHeaderField: "Authorization")?.hasPrefix("Bearer mock-") == true,
              request.value(forHTTPHeaderField: "Accept-Encoding") == "identity",
              request.value(forHTTPHeaderField: "Cache-Control") == "no-cache, no-store" else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        let mode = request.value(forHTTPHeaderField: "Authorization")!.dropFirst("Bearer mock-".count)
        if mode.hasPrefix("representation-") {
            respondToRepresentation(url, mode: mode.dropFirst("representation-".count))
            return
        }
        if url.path == "/catalog" {
            if mode == "redirect" {
                respond(url, status: 302, headers: ["Location": "http://example.invalid/"], data: Data())
                return
            }
            let sha = mode == "bad-catalog" ? "not-a-sha" : Self.sha
            let size = mode.hasPrefix("group") ? 2 * block : 321
            let json = """
                {"revision":1,"items":[{"id":"proxy.mp4","name":"proxy.mp4","size":1,"sha":"0"},
                {"id":"stream.mp4","name":"stream.mp4","size":\(size),"sha":"\(sha)"}]}
                """
            respond(url, status: 200, headers: [:], data: Data(json.utf8))
            return
        }
        guard url.path == "/content/stream.mp4", url.query == "sha=\(Self.sha)" else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        if mode.hasPrefix("group") {
            respondToGroup(url, mode: mode)
            return
        }
        guard request.value(forHTTPHeaderField: "Range") == "bytes=3-7" else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        var headers = [
            "Content-Range": mode == "bad-range" ? "bytes 3-7/322" : "bytes 3-7/321",
            "Content-Length": mode == "bad-length" ? "6" : "5",
            "Content-Encoding": mode == "bad-encoding" ? "gzip" : "identity",
            "ETag": mode == "bad-tag" ? "\"replaced\"" : "\"\(Self.sha)\""
        ]
        if mode != "missing-checksum" {
            let checksum = "9eca5459ba0b5ca0ccbb2a01ea05de319c9e97df730f0e2a55e9dc2b6ffa85ce"
            headers["X-Lab-SHA256"] = mode == "bad-checksum" ? checksum.uppercased() : checksum
        }
        let count = mode == "short" ? 4 : (mode == "long" ? 6 : 5)
        let status = mode == "offline" ? 503 : (mode == "whole" ? 200 : 206)
        let byte: UInt8 = mode == "corrupt-body" ? 18 : 17
        respond(url, status: status, headers: headers, data: Data(repeating: byte, count: count))
    }

    private func respondToRepresentation(_ url: URL, mode: Substring) {
        let isSmall = mode.hasPrefix("small-")
        let proxyName = isSmall ? "proxy-small.mp4" : "proxy.mp4"
        let proxySHA = isSmall ? Self.smallProxySHA : Self.proxySHA
        let size = isSmall ? 4 : 8
        let byte: UInt8 = isSmall ? 84 : 42
        let scenario = isSmall ? mode.dropFirst("small-".count) : mode
        if url.path == "/catalog" {
            var original: [String: Any] = ["id": "stream.mp4", "name": "stream.mp4", "size": 321, "sha": Self.sha]
            var proxy: [String: Any] = [
                "id": proxyName, "name": proxyName, "size": size, "sha": proxySHA, "sourceSha": Self.sha,
                "durationSeconds": 96
            ]
            var selection: Any = proxyName
            switch scenario {
            case "original":
                selection = "stream.mp4"
                original["durationSeconds"] = 96
            case "indexed-original":
                selection = "stream.mp4"
                original["keyframes"] = ["sha": Self.sha, "size": 321, "offsets": [4, 100], "frames": [0, 24]]
            case "keyframes", "keyframes-sha", "keyframes-size", "keyframes-mixed", "keyframes-frame-total",
                 "keyframes-frame-type", "keyframes-overflow":
                proxy["frames"] = scenario == "keyframes-frame-type" ? "48" as Any : 48
                proxy["keyframes"] = [
                    "sha": scenario == "keyframes-sha" ? Self.sha : proxySHA,
                    "size": scenario == "keyframes-size" ? size + 1 : size,
                    "offsets": scenario == "keyframes-mixed" ? [1, "2"] as [Any]
                        : [1, scenario == "keyframes-overflow" ? Int.max : size - 1],
                    "frames": [0, scenario == "keyframes-frame-total" ? 48 : 24]
                ]
                original["keyframes"] = ["sha": Self.sha, "size": 321, "offsets": [4, 100], "frames": [0, 24]]
            case "bad-duration": proxy["durationSeconds"] = "unknown"
            case "unknown": selection = "../proxy.mp4"
            case "null": selection = NSNull()
            case "missing-lineage": proxy.removeValue(forKey: "sourceSha")
            case "wrong-lineage": proxy["sourceSha"] = proxySHA
            case "same-sha": proxy["sha"] = Self.sha
            case "uppercase-sha": proxy["sha"] = proxySHA.uppercased()
            case "zero-size": proxy["size"] = 0
            case "invalid-original": original["sha"] = "invalid"
            case "proxy-alias": proxy["name"] = "preview.mp4"
            default: break
            }
            var items = [original, proxy]
            if isSmall {
                items.append([
                    "id": "proxy.mp4", "name": "proxy.mp4", "size": 8, "sha": Self.proxySHA, "sourceSha": Self.sha
                ])
            }
            switch scenario {
            case "missing-original": items = [proxy]
            case "missing-proxy": items = [original]
            case "duplicate-original": items.append(original)
            case "duplicate-proxy": items.append(proxy)
            case "ambiguous-proxy": items.append(proxy.merging(["name": "preview.mp4"]) { _, name in name })
            default: break
            }
            let catalog = try! JSONSerialization.data(withJSONObject: ["selectedID": selection, "items": items])
            respond(url, status: 200, headers: [:], data: catalog)
            return
        }
        let span = "0-\(size - 1)"
        guard url.path == "/content/\(proxyName)", url.query == "sha=\(proxySHA)",
              request.value(forHTTPHeaderField: "Range") == "bytes=\(span)" else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        let payload = Data(repeating: byte, count: size)
        let checksum = SHA256.hash(data: payload).map { String(format: "%02x", $0) }.joined()
        let etag = scenario == "stale-tag" ? Self.sha : proxySHA
        let headers = [
            "Content-Range": "bytes \(span)/\(size)", "Content-Length": "\(size)",
            "ETag": "\"\(etag)\"", "X-Lab-SHA256": checksum
        ]
        let data = scenario == "corrupt-proxy" ? Data(repeating: byte + 1, count: size) : payload
        respond(url, status: 206, headers: headers, data: data)
    }

    private func respondToGroup(_ url: URL, mode: Substring) {
        let size = 2 * block
        let fixtures = [
            (0..<size, "324a454374e40c1a01b260db1a40160a2a4f9e98f3cd74d6c26488050184ef1a"),
            (0..<block, "07854d2fef297a06ba81685e660c332de36d5d18d546927d30daad6d7fda1541"),
            (block..<size, "33a150bceb13c1a992231e65b4fad16815212fc06cdb408996d32eeb2cef9ebb")
        ]
        guard let (range, checksum) = fixtures.first(where: {
            request.value(forHTTPHeaderField: "Range") == "bytes=\($0.0.lowerBound)-\($0.0.upperBound - 1)"
        }) else {
            client?.urlProtocol(self, didFailWithError: URLError(.badURL))
            return
        }
        let span = "\(range.lowerBound)-\(range.upperBound - 1)"
        let headers = [
            "Content-Range": "bytes \(span)/\(size)",
            "Content-Length": "\(range.count)",
            "ETag": "\"\(Self.sha)\"",
            "X-Lab-SHA256": checksum
        ]
        var data = markedBytes(range)
        if mode == "group-corrupt" { data[range.count - 1] = 9 }
        if mode == "group-short" { data.removeLast() }
        respond(url, status: 206, headers: headers, data: data)
    }

    private func respond(_ url: URL, status: Int, headers: [String: String], data: Data) {
        let response = HTTPURLResponse(url: url, statusCode: status, httpVersion: "HTTP/1.1", headerFields: headers)!
        client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
        client?.urlProtocol(self, didLoad: data)
        client?.urlProtocolDidFinishLoading(self)
    }

    override func stopLoading() {}
}

private actor GroupedMeterFixture {
    private let good = MeterHTTP(token: "mock-group", protocols: [MockMeterProtocol.self])
    private let bad: MeterHTTP
    private(set) var ranges: [Range<Int>] = []

    init(firstMode: String) {
        bad = MeterHTTP(token: "mock-\(firstMode)", protocols: [MockMeterProtocol.self])
    }

    func fetch(_ range: Range<Int>, movie: MeterHTTP.Movie) async throws -> Data {
        ranges.append(range)
        let meter = ranges.count == 1 ? bad : good
        return try await meter.read(movie: movie, range: range)
    }
}

@main
private enum RangeTests {
    static func main() async throws {
        try await catalogAndRangeValidation()
        try await representationSelection()
        try await keyframeCatalog()
        try keyframePlanning()
        try await keyframeDemand()
        try await keyframeFailure()
        try await keyframeCancellation()
        try indexedProxyScrubBoundary()
        try indexedProxyMotion()
        try indexedProxyOpeningEdge()
        try await indexedProxyCacheAndDemand()
        try await indexedProxyAbandonment()
        try proxySpeculationPolicy()
        try await proxySpeculationEgress()
        try await alignedAndEOF()
        try adaptiveLookahead()
        try await seekPriority()
        try await coalescingAndLimit()
        try await eviction()
        try await failureAndRetry()
        try await prefetchFailure()
        for error in [LabRangeError.httpStatus(503), .versionMismatch] {
            try await joinedPrefetchFailure(error)
        }
        try await canceledWaiters()
        try await canceledSpeculation()
        try await movieOpening()
        try await movieCrossingAndEOF()
        try await movieSparseRead()
        try await movieOpeningJoinAndCancellation()
        try await movieGroupFailure(firstMode: "group-corrupt", expected: .versionMismatch)
        try await movieGroupFailure(firstMode: "group-short", expected: .invalidLength)
        try await streamingCorruptTail()
        try await streamingRepeatedPrefix()
        try await movieFollowUp()
        try await movieFailedScan()
        try await seekPriority(access: .movie)
        try await queuedMovieSeek()
        try await queuedMovieSeek(indexedProxy: true)
        try await longMovieLead()
        try startupReadiness()
        try openingProbe()
        try slowOpening()
        try seekRunway()
        try await seekFailureSuppression()
        try await reopenAfterPlayback()
        try await finalClose()
        try await startupReservoir()
        try await startupDeadline()
        try await startupCancellation()
        try await startupFailures()
        try await startupSuperseded()
        try movieTiming()
        try await overlapWhileOpening()
        try await heldPrefixEviction()
        try await streamingCrossingFailure()
        print("Fifty-four mock scenarios passed.")
    }

    static func catalogAndRangeValidation() async throws {
        let meter = MeterHTTP(token: "mock-valid", protocols: [MockMeterProtocol.self])
        let movie = try await meter.movie()
        try require(movie.name == "stream.mp4" && movie.size == 321, "legacy catalog picked wrong movie")
        let payload = try await meter.read(movie: movie, range: 3..<8)
        try require(payload == Data(repeating: 17, count: 5), "valid HTTP response body changed")

        let invalid: [(String, LabRangeError)] = [
            ("bad-tag", .versionMismatch), ("bad-range", .invalidContentRange),
            ("bad-length", .invalidLength), ("short", .invalidLength),
            ("long", .invalidLength), ("bad-encoding", .invalidResponse),
            ("missing-checksum", .invalidResponse), ("bad-checksum", .invalidResponse),
            ("corrupt-body", .versionMismatch), ("whole", .httpStatus(200)), ("offline", .httpStatus(503))
        ]
        for (mode, error) in invalid {
            let mock = MeterHTTP(token: "mock-\(mode)", protocols: [MockMeterProtocol.self])
            let item = try await mock.movie()
            try await expect(error) { _ = try await mock.read(movie: item, range: 3..<8) }
        }
        let bad = MeterHTTP(token: "mock-bad-catalog", protocols: [MockMeterProtocol.self])
        try await expect(.invalidCatalog) { _ = try await bad.movie() }
        let redirect = MeterHTTP(token: "mock-redirect", protocols: [MockMeterProtocol.self])
        try await expect(.httpStatus(302)) { _ = try await redirect.movie() }
    }

    static func representationSelection() async throws {
        func meter(_ mode: String) -> MeterHTTP {
            MeterHTTP(token: "mock-representation-\(mode)", protocols: [MockMeterProtocol.self])
        }
        let original = try await LabSource.connect(meter: meter("original"))
        try require(original.name == "stream.mp4" && original.size == 321, "explicit original was not exposed")
        let originalMovie = try await meter("original").movie()
        try require(originalMovie.durationSeconds == nil, "an estimate on the original opted into proxy policy")
        let malformed = try await meter("bad-duration").movie()
        try require(malformed.name == "proxy.mp4" && malformed.durationSeconds == nil, "bad estimate changed selection")
        let selected = try await meter("small-proxy").movie()
        try require(selected.durationSeconds == 96, "proxy estimate was not decoded")

        let proxy = try await LabSource.connect(meter: meter("proxy"))
        try require(proxy.name == "proxy.mp4" && proxy.size == 8, "selected proxy was not exposed")
        await proxy.readerOpened()
        let bytes = try await proxy.read(offset: 3, length: 8)
        try require(bytes == Data(repeating: 42, count: 5), "proxy bytes or EOF did not match the pinned representation")
        await proxy.readerClosed()

        let small = try await LabSource.connect(meter: meter("small-proxy"))
        try require(small.name == "proxy-small.mp4" && small.size == 4, "selected smaller proxy was not exposed")
        let smallerBytes = try await small.read(offset: 3, length: 8)
        try require(smallerBytes == Data([84]), "smaller proxy bytes or EOF did not match the pinned representation")

        let invalid = [
            "unknown", "null", "missing-lineage", "wrong-lineage", "same-sha", "uppercase-sha",
            "zero-size", "invalid-original", "proxy-alias", "missing-original", "missing-proxy",
            "duplicate-original", "duplicate-proxy", "ambiguous-proxy", "small-wrong-lineage", "small-missing-proxy"
        ]
        for mode in invalid {
            try await expect(.invalidCatalog) { _ = try await LabSource.connect(meter: meter(mode)) }
        }
        for mode in ["stale-tag", "corrupt-proxy", "small-stale-tag", "small-corrupt-proxy"] {
            let source = try await LabSource.connect(meter: meter(mode))
            try await expect(.versionMismatch) { _ = try await source.read(offset: 0, length: 8) }
        }

        let directMeter = meter("proxy")
        let sha = String(repeating: "b", count: 64)
        for id in ["proxy.mp4", "proxy-small.mp4", "../stream.mp4"] {
            let direct = MeterHTTP.Movie(id: id, name: id, size: 8, sha: sha)
            try await expect(.invalidCatalog) { _ = try await directMeter.read(movie: direct, range: 0..<8) }
        }
    }

    static func keyframeCatalog() async throws {
        for mode in ["indexed-original", "keyframes", "small-keyframes", "keyframes-sha", "keyframes-size",
                     "keyframes-mixed", "keyframes-frame-total", "keyframes-frame-type", "keyframes-overflow", "proxy"] {
            let meter = MeterHTTP(token: "mock-representation-\(mode)", protocols: [MockMeterProtocol.self])
            let movie = try await meter.movie()
            if mode == "indexed-original" {
                try require(movie.keyframes?.gopEnd(for: 4..<5) == 100,
                            "original catalog selection lost its own keyframes")
                continue
            }
            if mode == "keyframes" || mode == "small-keyframes" {
                try require(movie.keyframes?.gopEnd(for: 1..<2) == movie.size - 1,
                            "proxy catalog selection lost its own keyframes")
            } else {
                try require(movie.keyframes == nil, "unusable index survived: \(mode)")
            }
            let payload = try await meter.read(movie: movie, range: 0..<movie.size)
            let expected: UInt8 = mode == "small-keyframes" ? 84 : 42
            try require(payload == Data(repeating: expected, count: movie.size),
                        "index metadata changed demand payload: \(mode)")
        }
    }

    static func keyframePlanning() throws {
        let size = 65 * block + 7
        let offsets = [8, 10 * block + 31, 12 * block + 7, 40 * block + 19, 45 * block, 64 * block + 9]
        let frames = [0, 24, 48, 72, 96, 120]
        guard let hint = KeyframeIndex(size: size, offsets: offsets, frames: frames, frameCount: 144) else {
            throw TestFailure(message: "valid index rejected")
        }
        let invalid: [([Int], [Int])] = [([], []), ([0, 1], [0]), ([-1, 1], [0, 1]), ([0, size], [0, 1]),
                                        ([0, 0], [0, 1]), ([1, 0], [0, 1]), ([0, 1], [0, 0]),
                                        ([0, 1], [1, 2]), ([0, 1], [0, 144])]
        for (positions, presentation) in invalid {
            try require(KeyframeIndex(size: size, offsets: positions, frames: presentation, frameCount: 144) == nil,
                        "invalid keyframe coordinates were accepted")
        }
        func plan(offset: Int, length: Int = 32, prior: Int = 4, cached: Bool = false,
                  access: RangeModel.Access = .movie, duration: Double? = nil) -> RangeModel.Plan {
            var model = RangeModel(size: size, playback: true, proxyDurationSeconds: duration, keyframes: hint)
            model.observe((prior * block)..<(prior * block + 1), at: .zero, access: access)
            return model.plan(for: offset..<(offset + length), access: access, nextUncached: false, firstCached: cached)
        }
        let exact = plan(offset: offsets[1])
        try require(exact.demandEnd == 10 && exact.windowEnd == 12 && !exact.isSeek, "short keyframe probe lost its GOP")
        try require(plan(offset: offsets[1] - 1, length: 1).windowEnd == 10,
                    "short jump without keyframe triggered speculation")
        try require(plan(offset: offsets[1] - 1).windowEnd == 12, "short demand spanning a keyframe lost its GOP")
        let aligned = plan(offset: 40 * block)
        try require(aligned.demandEnd == 40 && aligned.windowEnd == 42 && aligned.isSeek,
                    "large aligned jump missed the keyframe")
        try require(plan(offset: 39 * block).windowEnd == 39, "large jump scanned beyond aligned demand")
        try require(plan(offset: 40 * block, cached: true).windowEnd == 40, "cached jump speculated")
        try require(plan(offset: 40 * block, duration: 128).windowEnd == 41, "low-rate proxy exceeded its indexed budget")
        try require(plan(offset: offsets[2], length: 1, prior: 15, duration: 128).windowEnd == 13,
                    "low-rate proxy ignored a short jump to a keyframe")
        try require(plan(offset: offsets[4] - 32, length: 2, prior: 43, duration: 128).windowEnd == 44,
                    "low-rate proxy speculated for an unmatched short jump")
        try require(plan(offset: 40 * block, access: .general).indexedSeekEnd == nil, "general reader used an index")
        try require(plan(offset: offsets[5]).windowEnd == 65, "EOF lost its final short block")
        try require(plan(offset: offsets[1], length: 3 * block).demandEnd == 13, "GOP truncated requested data")

        var continuous = RangeModel(size: size, playback: true, keyframes: hint)
        continuous.observe(4 * block..<(4 * block + 1), at: .zero, access: .movie)
        let jump = (40 * block)..<(41 * block)
        _ = continuous.plan(for: jump, access: .movie, nextUncached: false)
        continuous.observe(jump, at: .seconds(1), access: .movie)
        let follow = (41 * block)..<(42 * block)
        let following = continuous.plan(for: follow, access: .movie, nextUncached: false)
        continuous.observe(follow, at: .seconds(2), access: .movie)
        let capped = continuous.lookahead(after: 41, through: following.windowEnd,
                                          access: .movie, indexedSeekEnd: following.indexedSeekEnd)
        try require(capped == 42..<44, "continuing demand failed to advance the indexed window by one block")
        let duplicate = continuous.plan(for: follow, access: .movie, nextUncached: false)
        try require(duplicate.indexedSeekEnd == 43, "repeated demand advanced the indexed cap")
        let nearBoundary = (42 * block)..<(43 * block)
        let ending = continuous.plan(for: nearBoundary, access: .movie, nextUncached: false)
        try require(ending.indexedSeekEnd == 44, "sliding cap crossed the next GOP")
        let reversal = continuous.plan(for: (41 * block)..<(41 * block + 19), access: .movie, nextUncached: false)
        try require(reversal.indexedSeekEnd == 41 && reversal.indexedPairEnd == nil, "nested reverse read inherited the lead")
        continuous.endStream()
        let reopened = continuous.plan(for: jump, access: .movie, nextUncached: false)
        try require(reopened.indexedSeekEnd == nil, "fresh stream inherited a seek window")
    }

    static func keyframeDemand() async throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1, 40 * block + 19], frames: [0, 24], frameCount: 48) else {
            throw TestFailure(message: "valid index rejected")
        }
        let fetch = FetchFixture()
        let trace = TraceSink()
        let source = LabSource(size: size, access: .movie, fetch: fetch.fetch, trace: trace.record,
                               playback: true, keyframes: index)
        _ = try await source.read(offset: 4 * block, length: 1)
        let bytes = try await source.read(offset: 40 * block, length: 1)
        await source.waitForIdle()
        let starts = trace.snapshot.compactMap { event -> Range<Int>? in
            guard case let .fetch(offset, length, _) = event else { return nil }
            return offset..<(offset + length)
        }
        try require(bytes == Data([40]) && starts == [4 * block..<5 * block, 40 * block..<41 * block,
                                                     41 * block..<43 * block], "indexed demand and fetch order differ")
        _ = try await source.read(offset: 4 * block, length: 1)
        _ = try await source.read(offset: 40 * block, length: 1)
        await source.waitForIdle()
        let calls = await fetch.calls
        try require(calls.sorted() == [4, 40, 41], "cached indexed seek issued another transfer")

        let movingFetch = FetchFixture()
        let moving = LabSource(size: size, access: .movie, fetch: movingFetch.fetch, playback: true, keyframes: index)
        _ = try await moving.read(offset: 4 * block, length: 1)
        _ = try await moving.read(offset: 40 * block, length: block)
        await moving.waitForIdle()
        _ = try await moving.read(offset: 41 * block, length: block)
        await moving.waitForIdle()
        let held = await movingFetch.calls
        try require(held.sorted() == [4, 40, 41], "continuation issued a singleton while a leading block remained")
        _ = try await moving.read(offset: 42 * block, length: block)
        await moving.waitForIdle()
        let issued = await movingFetch.ranges
        try require(issued.contains(43 * block..<45 * block), "continuation did not issue the next pair")
    }

    static func keyframeFailure() async throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1, 40 * block + 19], frames: [0, 24], frameCount: 48) else {
            throw TestFailure(message: "valid index rejected")
        }
        let fetch = FetchFixture(nextFailure: 41)
        let source = LabSource(size: size, access: .movie, fetch: fetch.fetch, playback: true, keyframes: index)
        _ = try await source.read(offset: 4 * block, length: 1)
        let demand = try await source.read(offset: 40 * block, length: 1)
        await source.waitForIdle()
        let speculativeCalls = await fetch.calls
        try require(demand == Data([40]) && speculativeCalls.sorted() == [4, 40, 41],
                    "speculative error affected demand or repeated the prediction")
        let retry = try await source.read(offset: 41 * block, length: 1)
        try require(retry == Data([41]), "speculative failure suppressed later demand")
    }

    static func keyframeCancellation() async throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1, 40 * block + 19], frames: [0, 24], frameCount: 48) else {
            throw TestFailure(message: "valid index rejected")
        }
        let gate = GatedFetch()
        let source = LabSource(size: size, access: .movie, fetch: { range in
            if range.lowerBound < 40 * block { return markedBytes(range) }
            return try await gate.fetch(range)
        }, playback: true, keyframes: index)
        _ = try await source.read(offset: 4 * block, length: 1)
        let completion = CompletionProbe()
        let demand = watchCancellation(1, source: source, offset: 40 * block, probe: completion)
        let started = await observed { await gate.calls.sorted() == [40, 41] }
        demand.cancel()
        let canceled = await observed { await completion.canceled == [1] }
        await gate.releaseAll()
        try await demand.value
        await source.waitForIdle()
        let calls = await gate.calls
        try require(started && canceled && calls.sorted() == [40, 41], "canceled seek kept scheduling work")
    }

    static func indexedProxyScrubBoundary() throws {
        let size = 64 * block
        let start = 12 * block
        let end = start + block
        let interiorKeyframe = start + 300
        guard let index = KeyframeIndex(size: size, offsets: [1, interiorKeyframe], frames: [0, 24],
                                        frameCount: 48) else {
            throw TestFailure(message: "valid index rejected")
        }
        var model = RangeModel(size: size, playback: true, proxyDurationSeconds: 128,
                               keyframes: index, indexedProxy: true)
        let clock = MovieClock()
        func probe(_ offset: Int) -> RangeModel.Plan {
            clock.advance(by: .milliseconds(30))
            return model.plan(for: offset..<(offset + 8), access: .movie, nextUncached: false, at: clock.now)
        }

        _ = probe(start + 100)
        _ = probe(start + 200)
        let interior = probe(interiorKeyframe)
        try require(interior.scrubHint == nil && interior.indexedSeekEnd == 12,
                    "interior forward jump fetched outside demand at a keyframe")
        let forward = probe(end - 80)
        try require(forward.scrubHint?.block == 13, "interior jump did not retain forward motion")
        try require(probe(end - 60).scrubHint == nil, "slower forward jump kept an obsolete hint")

        model.endStream()
        _ = probe(start + 600)
        _ = probe(start + 500)
        try require(probe(start + 400).scrubHint == nil, "interior reverse jump predicted a neighbor")
        let reverse = probe(start + 80)
        try require(reverse.scrubHint?.block == 11, "interior jump did not retain reverse motion")
        try require(probe(start + 60).scrubHint == nil, "slower reverse jump kept an obsolete hint")

        for shift in -1...1 {
            model.endStream()
            _ = probe(end - 408 + shift)
            _ = probe(end - 308 + shift)
            let forward = probe(end - 208 + shift)
            try require(forward.scrubHint?.block == (shift > 0 ? 13 : nil),
                        "forward prediction mishandled the half-open edge at shift \(shift)")

            model.endStream()
            _ = probe(start + 400 - shift)
            _ = probe(start + 300 - shift)
            let reverse = probe(start + 200 - shift)
            try require(reverse.scrubHint?.block == (shift > 0 ? 11 : nil),
                        "reverse prediction mishandled the half-open edge at shift \(shift)")
        }
    }

    static func indexedProxyMotion() throws {
        let size = 64 * block + 7
        let gopStart = 12 * block + 32
        let gopEnd = 12 * block + 256
        guard let index = KeyframeIndex(size: size, offsets: [1, gopStart, gopEnd], frames: [0, 24, 48],
                                        frameCount: 72) else {
            throw TestFailure(message: "valid index rejected")
        }
        let clock = MovieClock()
        var model = RangeModel(size: size, playback: true, proxyDurationSeconds: 128,
                               keyframes: index, indexedProxy: true)
        func probe(_ offset: Int, _ length: Int = 8, cached: Bool = false) -> RangeModel.Plan {
            clock.advance(by: .milliseconds(30))
            return model.plan(for: offset..<(offset + length), access: .movie, nextUncached: false,
                              at: clock.now, firstCached: cached)
        }

        _ = probe(3 * block)
        let isolated = probe(gopStart)
        try require(isolated.scrubHint == nil && isolated.indexedSeekEnd == 12, "isolated seek exceeded its GOP")
        let firstExtension = probe(gopStart + 8)
        try require(firstExtension.indexedSeekEnd == 12, "one extension left the GOP")
        let duplicate = probe(gopStart + 8)
        try require(duplicate.indexedSeekEnd == 12, "duplicate advanced the playback transition")
        clock.advance(by: .seconds(1))
        let playback = probe(gopStart + 16)
        let runway = model.lookahead(after: 12, through: playback.windowEnd,
                                     access: .movie, indexedSeekEnd: playback.indexedSeekEnd)
        try require(playback.indexedSeekEnd == nil && runway.contains(13), "continuous proxy playback stayed capped")

        _ = probe(31 * block - 120)
        let second = probe(31 * block - 70, cached: true)
        try require(second.scrubHint == nil, "one distant-probe delta started scrubbing")
        _ = probe(31 * block - 62)
        _ = probe(31 * block - 62)
        let forward = probe(31 * block - 20, cached: true)
        try require(forward.scrubHint?.block == 31, "cached sub-block jumps and decode follow-ups did not train forward")
        let duplicateScrub = probe(31 * block - 20, cached: true)
        try require(duplicateScrub.scrubHint?.deadline == forward.scrubHint?.deadline, "duplicate renewed a prediction")
        let reversal = probe(31 * block - 80)
        try require(reversal.scrubHint == nil, "reversal inherited forward speculation")
        _ = probe(30 * block + 40)
        _ = probe(30 * block + 48)
        _ = probe(30 * block + 56)
        try require(probe(30 * block + 10).scrubHint?.block == 29, "sub-block reverse jumps failed to train")
        _ = probe(30 * block + 18, block / 16)
        let sustained = probe(30 * block + 18 + block / 16, block / 16)
        try require(sustained.scrubHint == nil && sustained.indexedSeekEnd == nil, "continuous playback kept a scrub hint")

        _ = probe(53 * block - 270)
        _ = probe(53 * block - 210)
        clock.advance(by: .seconds(1))
        try require(probe(53 * block - 90).scrubHint == nil, "idle motion trained another jump")
        _ = probe(53 * block - 55)
        try require(probe(53 * block - 20).scrubHint?.block == 53, "new jumps after idle did not train")
        try require(probe(7 * block).scrubHint == nil, "distant jump kept a scrub hint")

        _ = probe(62 * block)
        _ = probe(63 * block)
        try require(probe(64 * block, 7).scrubHint == nil, "forward scrub predicted beyond EOF")
        model.endStream()
        _ = probe(2 * block)
        _ = probe(block)
        try require(probe(0).scrubHint == nil, "reverse scrub predicted before start")

        model.endStream()
        _ = probe(0, block)
        _ = probe(block, block)
        for index in 2...30 {
            _ = probe(index * block, block)
        }
        let replay = probe(0, block, cached: true)
        try require(replay.isSeek && replay.indexedSeekEnd == 0 && replay.proxyPolicy == .seek,
                    "reading the old anchor after playback inherited its runway")
    }

    static func indexedProxyOpeningEdge() throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1, 3 * block], frames: [0, 24], frameCount: 48) else {
            throw TestFailure(message: "valid index rejected")
        }
        var model = RangeModel(size: size, playback: true, proxyDurationSeconds: 128,
                               keyframes: index, indexedProxy: true)
        let header = model.plan(for: 0..<8, access: .movie, nextUncached: false, at: .zero)
        try require(header.demandEnd == 1 && header.windowEnd == 1, "indexed proxy lost the opening pair")
        let tail = (2 * block - 16)..<(2 * block)
        _ = model.plan(for: tail, access: .movie, nextUncached: false, at: .milliseconds(30), firstCached: true)
        let edgeRead = (2 * block + 17)..<(2 * block + 49)
        let edge = model.plan(for: edgeRead, access: .movie, nextUncached: true, at: .milliseconds(60))
        let runway = model.lookahead(after: 2, through: edge.windowEnd, demandEnd: edge.demandEnd,
                                     access: .movie, indexedSeekEnd: edge.indexedSeekEnd)
        try require(edge.proxyPolicy == .opening && edge.demandEnd == 2 && runway == 3..<5,
                    "off-keyframe opening edge lost bounded read-ahead")
        let duplicate = model.plan(for: edgeRead, access: .movie, nextUncached: true, at: .milliseconds(90))
        try require(duplicate.proxyPolicy != .opening && duplicate.windowEnd == 2,
                    "opening runway was armed twice")

        model.endStream()
        _ = model.plan(for: tail, access: .movie, nextUncached: false, at: .zero, firstCached: true)
        let ordinary = model.plan(for: edgeRead, access: .movie, nextUncached: true, at: .milliseconds(30))
        try require(ordinary.proxyPolicy == .seek && ordinary.windowEnd == 2,
                    "cached predecessor without a true opening armed the opening runway")
    }

    static func indexedProxyCacheAndDemand() async throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1], frames: [0], frameCount: 24) else {
            throw TestFailure(message: "valid index rejected")
        }
        let clock = MovieClock()
        let trace = TraceSink()
        let gate = GatedFetch(failure: 21)
        let source = LabSource(size: size, access: .movie, fetch: { range in
            if range.lowerBound >= 21 * block { return try await gate.fetch(range) }
            return markedBytes(range)
        }, trace: trace.record, now: { clock.now }, playback: true, keyframes: index, indexedProxy: true)
        _ = try await source.read(offset: 20 * block, length: 1)
        clock.advance(by: .seconds(1))

        for distance in [300, 200, 100] {
            let bytes = try await source.read(offset: 21 * block - distance, length: 1)
            try require(bytes == Data([20]), "cached scrub changed bytes")
            clock.advance(by: .milliseconds(30))
        }
        let predicted = await observed { await gate.calls == [21] }
        let demand = Task { try await source.read(offset: 40 * block, length: 1) }
        let demanded = await observed { await gate.calls == [21, 40] }
        await gate.release(40)
        let bytes = try await demand.value
        await gate.releaseAll()
        await source.waitForIdle()
        let ranges = await gate.ranges
        try require(predicted && demanded && bytes == Data([40]), "held speculation delayed a new demand")
        try require(ranges == [21 * block..<22 * block, 40 * block..<41 * block],
                    "scrub prediction grouped data or leaked to a distant read")
        let retry = try await source.read(offset: 21 * block, length: 1)
        try require(retry == Data([21]), "failed scrub prediction suppressed explicit demand")

        _ = try await source.read(offset: 18 * block, length: 1)
        clock.advance(by: .seconds(1))
        for delta in [299, 199, 99] {
            _ = try await source.read(offset: 18 * block + delta, length: 1)
            clock.advance(by: .milliseconds(30))
        }
        await source.waitForIdle()
        let reverse = trace.snapshot.compactMap { event -> Int? in
            if case let .fetch(offset, length, _) = event, length == block { return offset / block }
            return nil
        }
        try require(reverse == [20, 21, 40, 21, 18, 17], "reverse scrub failed to issue exactly one singleton")
    }

    static func indexedProxyAbandonment() async throws {
        let size = 64 * block
        guard let index = KeyframeIndex(size: size, offsets: [1], frames: [0], frameCount: 24) else {
            throw TestFailure(message: "valid index rejected")
        }
        enum Boundary: CaseIterable { case idle, cancel, close, secondReader }
        for boundary in Boundary.allCases {
            let clock = MovieClock()
            let gate = GatedFetch()
            let source = LabSource(size: size, access: .movie, fetch: { range in
                if range.lowerBound >= 23 * block { return try await gate.fetch(range) }
                return markedBytes(range)
            }, now: { clock.now }, playback: true, keyframes: index, indexedProxy: true)
            await source.readerOpened()
            _ = try await source.read(offset: 20 * block - 1, length: 2)
            clock.advance(by: .milliseconds(30))
            _ = try await source.read(offset: 22 * block - 1, length: 2)
            clock.advance(by: .milliseconds(30))

            let read = Task { try await source.read(offset: 24 * block - 1, length: 2) }
            let held = await observed { await gate.calls == [23] }
            switch boundary {
            case .idle:
                clock.advance(by: .seconds(1))
            case .cancel:
                read.cancel()
            case .close:
                await source.readerClosed()
            case .secondReader:
                await source.readerOpened()
            }
            await gate.releaseAll()
            if boundary == .cancel {
                do {
                    _ = try await read.value
                    throw TestFailure(message: "canceled prediction owner returned bytes")
                } catch is CancellationError {}
            } else {
                let bytes = try await read.value
                try require(bytes == Data([23, 24]), "abandoning a prediction interrupted demand")
            }
            await source.waitForIdle()
            let ranges = await gate.ranges
            try require(held && !ranges.contains { $0.upperBound > 25 * block },
                        "\(boundary) allowed an abandoned scrub prediction to dispatch: \(ranges)")
        }
    }

    static func proxySpeculationPolicy() throws {
        let size = 64 * block
        let cases: [(Double?, Int)] = [
            (nil, 18), (0, 18), (-10, 18), (.infinity, 18), (.nan, 18), (64.0.nextDown, 18),
            (64, 4), (95, 4), (96, 2), (.greatestFiniteMagnitude, 2)
        ]
        for (duration, expected) in cases {
            var model = RangeModel(size: size, playback: true, proxyDurationSeconds: duration)
            try require(model.lookahead(after: 0, through: 30, access: .movie).count == expected,
                        "proxy lookahead did not enforce the pair boundary for \(String(describing: duration))")
            try require(model.lookahead(after: 0, through: 30, access: .general).count == 18,
                        "proxy lookahead changed general access")
            model.endStream()
            try require(model.lookahead(after: 0, through: 30, access: .movie).count == expected,
                        "closing the stream discarded the pinned estimate")
        }

        let huge = RangeModel(size: Int.max, playback: true, proxyDurationSeconds: .greatestFiniteMagnitude)
        try require(huge.lookahead(after: 0, through: 30, access: .movie).count == 2,
                    "huge finite catalog estimates broke bounded rounding")
        let direct = RangeModel(size: size, proxyDurationSeconds: 96)
        try require(direct.lookahead(after: 0, through: 30, access: .movie).count == RangeModel.maximumLookahead,
                    "proxy estimate affected non-playback reads")

        var proxy = RangeModel(size: size, playback: true, proxyDurationSeconds: 96)
        _ = proxy.plan(for: 0..<1, access: .movie, nextUncached: false, at: .zero)
        proxy.observe(0..<1, at: .zero, access: .movie)
        proxy.recordFetch(bytes: 2 * block, elapsed: .seconds(2))
        let expanded = proxy.plan(for: 0..<(block / 4), access: .movie, nextUncached: false, at: .seconds(2))
        try require(expanded.startupBlocks == 0 && expanded.windowEnd == 0, "proxy expanded opening armed a reservoir")
        let edge = proxy.plan(for: (2 * block)..<(2 * block + block / 4),
                              access: .movie, nextUncached: true, at: .seconds(2))
        try require(edge.startupBlocks == 0 && edge.windowEnd <= 4, "proxy opening edge exceeded its lead")
        for index in 3...10 {
            proxy.observe((index * block)..<((index + 1) * block), at: .seconds(index), access: .movie)
        }
        let seek = proxy.plan(for: (40 * block)..<(40 * block + block / 4), access: .movie, nextUncached: true)
        try require(seek.isSeek && seek.windowEnd == 42, "proxy seek did not cap speculative lead")
        let seekDemand = proxy.plan(for: (40 * block)..<(50 * block), access: .movie, nextUncached: true)
        try require(seekDemand.isSeek && seekDemand.demandEnd == 49 && seekDemand.windowEnd == 49,
                    "proxy seek cap removed demanded blocks")
    }

    static func proxySpeculationEgress() async throws {
        let clock = MovieClock()
        let fixture = UniqueTimedFetch(clock: clock)
        let source = LabSource(size: 64 * block, access: .movie, streamingFetch: { range, _ in
            try await fixture.fetch(range)
        }, now: { clock.now }, playback: true, proxyDurationSeconds: 96)
        await source.readerOpened()
        _ = try await source.read(offset: 0, length: 1)
        await source.waitForIdle()
        _ = try await source.read(offset: 0, length: block / 4)
        _ = try await source.read(offset: 2 * block, length: block / 4)
        await source.waitForIdle()
        let startup = await fixture.covered
        try require(startup.contains(2) && startup.isSubset(of: Set(0...4)), "proxy prefetch exceeded its opening budget")
        let demand = (20 * block)..<(30 * block)
        let bytes = try await source.read(offset: demand.lowerBound, length: demand.count)
        await source.waitForIdle()
        let fetched = await fixture.covered
        try require(bytes == markedBytes(demand), "proxy speculation cap interrupted a multi-block demand")
        try require(fetched.isSubset(of: Set(0...4).union(20...31)), "proxy speculation escaped the planned horizon")
        await source.readerClosed()
    }

    static func movieOpening() async throws {
        let fixture = FetchFixture()
        let source = LabSource(size: openingEnd + 3 * block, access: .movie,
                               fetch: { try await fixture.fetch($0) })
        let empty = try await source.read(offset: 0, length: 0)
        let beforeOpening = await fixture.ranges
        try require(empty.isEmpty && beforeOpening.isEmpty, "empty movie read started an opening transfer")

        let header = try await source.read(offset: 0, length: 4)
        let repeated = try await source.read(offset: 0, length: 4)
        let jump = try await source.read(offset: openingEnd - 2, length: 2)
        await source.waitForIdle()
        let ranges = await fixture.ranges
        try require(header == markedBytes(0..<4) && repeated == header, "movie opening returned wrong header bytes")
        try require(jump == markedBytes((openingEnd - 2)..<openingEnd), "movie opening returned wrong sibling bytes")
        try require(ranges == [0..<openingEnd], "opening and its repeat and jump used ranges \(ranges)")
    }

    static func movieCrossingAndEOF() async throws {
        let fixture = FetchFixture()
        let end = openingEnd + 2 * block + 3
        let source = LabSource(size: end, access: .movie, fetch: { try await fixture.fetch($0) })
        let boundary = end - 3
        let crossing = try await source.read(offset: boundary - 2, length: Int.max)
        let tail = try await source.read(offset: boundary, length: 3)
        let beyond = try await source.read(offset: end, length: 1)
        await source.waitForIdle()
        let ranges = await fixture.ranges
        try require(crossing == markedBytes((boundary - 2)..<end), "movie pair returned wrong cross-boundary bytes")
        try require(tail == markedBytes(boundary..<end) && beyond.isEmpty, "movie pair returned wrong EOF bytes")
        try require(ranges == [(boundary - block)..<end], "movie pair crossing EOF used ranges \(ranges)")

        let tiny = FetchFixture()
        let tinySource = LabSource(size: 3, access: .movie, fetch: { try await tiny.fetch($0) })
        let header = try await tinySource.read(offset: 0, length: 4)
        await tinySource.waitForIdle()
        let tinyRanges = await tiny.ranges
        try require(header == Data(repeating: 0, count: 3) && tinyRanges == [0..<3],
                    "movie opening did not clip to the tiny object")
    }

    static func movieSparseRead() async throws {
        let fixture = FetchFixture()
        let start = openingEnd + 6 * block
        let source = LabSource(size: start + 3 * block, access: .movie, fetch: { try await fixture.fetch($0) })
        let bytes = try await source.read(offset: start + 23, length: 3)
        await source.waitForIdle()
        let ranges = await fixture.ranges
        try require(bytes == markedBytes((start + 23)..<(start + 26)), "sparse movie read returned wrong bytes")
        try require(ranges == [start..<(start + block)], "sparse movie read amplified to ranges \(ranges)")
    }

    static func movieOpeningJoinAndCancellation() async throws {
        let fixture = GatedFetch()
        let trace = TraceSink()
        let probe = CompletionProbe()
        let source = LabSource(size: openingEnd + 2 * block, access: .movie, fetch: { try await fixture.fetch($0) },
                               trace: { trace.record($0) })
        let header = Task { try await source.read(offset: 0, length: 1) }
        let started = await observed { !(await fixture.ranges).isEmpty }
        let siblingOffset = openingEnd - block
        let canceled = watchCancellation(1, source: source, offset: siblingOffset, probe: probe)
        let sibling = Task { try await source.read(offset: siblingOffset, length: 1) }
        let joined = await observed {
            trace.snapshot.filter { if case .joined(siblingOffset, _) = $0 { return true }; return false }.count == 2
        }
        canceled.cancel()
        let detached = await observed { await probe.canceled.contains(1) }
        await fixture.releaseAll()

        try require(started && joined, "movie readers did not join the opening transfer for a sibling block")
        try require(detached, "canceled movie reader stayed attached while the opening transfer was gated")
        try await canceled.value
        let headerBytes = try await header.value
        let siblingBytes = try await sibling.value
        await source.waitForIdle()
        let ranges = await fixture.ranges
        try require(headerBytes == Data([0]) && siblingBytes == markedBytes(siblingOffset..<(siblingOffset + 1)),
                    "canceling a joined movie reader changed the surviving bytes")
        try require(ranges == [0..<openingEnd], "joined opening readers used ranges \(ranges)")
    }

    static func movieGroupFailure(firstMode: String, expected: LabRangeError) async throws {
        let meter = MeterHTTP(token: "mock-group", protocols: [MockMeterProtocol.self])
        let movie = try await meter.movie()
        let fixture = GroupedMeterFixture(firstMode: firstMode)
        let trace = TraceSink()
        let source = LabSource(size: movie.size, access: .movie, fetch: { try await fixture.fetch($0, movie: movie) },
                               trace: { trace.record($0) })
        try await expect(expected) { _ = try await source.read(offset: block - 2, length: 4) }
        await source.waitForIdle()
        let stored = trace.snapshot.contains { if case .stored = $0 { return true }; return false }
        try require(!stored, "\(firstMode) exposed a block before the whole response passed validation")

        let first = try await source.read(offset: block - 2, length: 2)
        let second = try await source.read(offset: block + 1, length: 2)
        await source.waitForIdle()
        let ranges = await fixture.ranges
        try require(Array(first + second) == [0, 0, 1, 1], "\(firstMode) retry returned wrong sibling bytes")
        try require(ranges == [0..<movie.size, 0..<block, block..<movie.size],
                    "\(firstMode) retry used ranges \(ranges)")
    }

    static func movieTiming() throws {
        var model = RangeModel(size: block * 64)
        model.recordFetch(bytes: block, elapsed: .milliseconds(400))
        model.observe(0..<block, at: .zero, access: .movie)
        model.observe(block..<(2 * block), at: .milliseconds(200), access: .movie)
        let lead = model.lookahead(after: 1, through: 1)
        try require(lead.count == 4, "stable media rate should cover delay plus one pair")
        model.observe((2 * block - 12)..<(2 * block), at: .milliseconds(205), access: .movie)
        try require(model.lookahead(after: 1, through: 1) == lead, "short probe erased established pace")
        model.recordFetch(bytes: block, elapsed: .milliseconds(1400))
        try require(model.lookahead(after: 1, through: 1).count == RangeModel.maximumMovieLead,
                    "burst in service delay did not expand the capped lead")
        for _ in 0..<32 {
            model.recordFetch(bytes: block, elapsed: .milliseconds(10))
        }
        try require(model.lookahead(after: 1, through: 1).count < lead.count,
                    "fast link did not shrink the lead")
        model.observe((30 * block)..<(31 * block), at: .seconds(1), access: .movie)
        try require(model.lookahead(after: 30, through: 30).isEmpty, "far seek reused the old media rate")
    }

    static func overlapWhileOpening() async throws {
        let fixture = GatedStreamingFetch()
        let completion = ReadCompletion()
        let source = LabSource(size: 9 * block, access: .movie,
                               streamingFetch: { try await fixture.fetch($0, onPrefix: $1) })
        let header = Task { try await completion.read(source, offset: 0) }
        let started = await observed { await fixture.ranges == [0..<openingEnd] }
        await fixture.publishPrefix(markedBytes(0..<block))
        let released = await observed { await completion.offsets.contains(0) }
        let probe = Task { try await completion.read(source, offset: openingEnd) }
        let overlapped = await observed {
            let requests = await fixture.ranges
            return requests.contains(openingEnd..<(3 * block)) && requests.contains((3 * block)..<(5 * block))
        }
        await fixture.releaseTail()
        try require(started && released && overlapped, "opening tail blocked the next demand or adjacent work")
        try require(try await header.value == Data([0]), "wrong opening block")
        try require(try await probe.value == Data([2]), "wrong follow-up block")
        await source.waitForIdle()
    }

    static func heldPrefixEviction() async throws {
        let fixture = GatedStreamingFetch()
        let completion = ReadCompletion()
        let source = LabSource(size: block * 80, access: .movie,
                               streamingFetch: { try await fixture.fetch($0, onPrefix: $1) })
        let header = Task { try await completion.read(source, offset: 0) }
        let started = await observed { await fixture.ranges == [0..<openingEnd] }
        await fixture.publishPrefix(markedBytes(0..<block))
        let delivered = await observed { await completion.offsets.contains(0) }
        for i in 10..<60 {
            _ = try await source.read(offset: i * block, length: 1)
        }
        let probe = Task { try await completion.read(source, offset: 1) }
        let pinned = await observed { await completion.offsets.contains(1) }
        await fixture.releaseTail()
        try require(started && delivered && pinned, "prefix evicted while the matching tail was still held")
        try require(try await header.value == Data([0]), "wrong initial byte")
        try require(try await probe.value == Data([0]), "wrong repeated byte")
        await source.waitForIdle()
    }


    static func streamingCrossingFailure() async throws {
        let fixture = GatedStreamingFetch(corruptTail: true)
        let source = LabSource(size: openingEnd, access: .movie,
                               streamingFetch: { try await fixture.fetch($0, onPrefix: $1) })
        let spanning = Task { try await source.read(offset: block - 1, length: 2) }
        let started = await observed { await fixture.ranges == [0..<openingEnd] }
        await fixture.publishPrefix(markedBytes(0..<block))
        await fixture.releaseTail()
        try require(started, "crossing read did not fetch a pair")
        try await expect(.versionMismatch) { _ = try await spanning.value }
        await source.waitForIdle()
        try require(await fixture.ranges == [0..<openingEnd], "crossing read retried a failed tail")
        try require(try await source.read(offset: 0, length: 1) == Data([0]), "independent prefix lost")
        try require(await fixture.ranges.count == 1, "independent prefix was refetched")
    }

    static func streamingCorruptTail() async throws {
        let fixture = GatedStreamingFetch(corruptTail: true)
        let trace = TraceSink()
        let completion = ReadCompletion()
        let source = LabSource(size: openingEnd, access: .movie,
                               streamingFetch: { try await fixture.fetch($0, onPrefix: $1) },
                               trace: { trace.record($0) })
        let header = Task { try await completion.read(source, offset: 0) }
        let started = await observed { await fixture.ranges == [0..<openingEnd] }
        let tail = Task { try await completion.read(source, offset: block) }
        let joined = await observed {
            trace.snapshot.contains { if case .joined(block, block) = $0 { return true }; return false }
        }
        await fixture.publishPrefix(markedBytes(0..<block))
        let returned = await observed { await completion.offsets.contains(0) }
        let completedWhileHeld = await completion.offsets
        await fixture.releaseTail()

        try require(started && joined, "streaming readers did not share the opening transfer")
        try require(returned && completedWhileHeld == [0], "verified header and held tail completed out of order")
        try require(try await header.value == Data([0]), "verified header returned the wrong byte")
        try await expect(.versionMismatch) { _ = try await tail.value }
        await source.waitForIdle()

        let cached = try await source.read(offset: 0, length: 1)
        let retry = try await source.read(offset: block, length: 1)
        await source.waitForIdle()
        try require(cached == Data([0]) && retry == Data([1]), "prefix cache or tail retry returned the wrong byte")
        try require(await fixture.ranges == [0..<openingEnd, block..<openingEnd],
                    "tail retry fetched the verified prefix again")
    }

    static func streamingRepeatedPrefix() async throws {
        let fixture = GatedStreamingFetch()
        let trace = TraceSink()
        let completion = ReadCompletion()
        let spareOffset = openingEnd + block
        let source = LabSource(size: spareOffset + block, access: .movie,
                               streamingFetch: { try await fixture.fetch($0, onPrefix: $1) },
                               trace: { trace.record($0) })
        let header = Task { try await completion.read(source, offset: 0) }
        let started = await observed { await fixture.ranges == [0..<openingEnd] }
        await fixture.publishPrefix(markedBytes(0..<block))
        let returned = await observed { await completion.offsets.contains(0) }
        await fixture.publishPrefix(Data(repeating: 2, count: block))
        let spare = Task { try await source.read(offset: spareOffset, length: 1) }
        let reserved = await observed {
            trace.snapshot.contains { if case .fetch(spareOffset, block, 3) = $0 { return true }; return false }
        }
        await fixture.releaseTail()

        try require(started && returned, "opening header stayed blocked on a held tail")
        try require(reserved, "held tail lost its two-block reservation after delivering the prefix")
        try require(try await header.value == Data([0]), "opening header returned the wrong byte")
        _ = try await spare.value
        await source.waitForIdle()
        await fixture.publishPrefix(Data(repeating: 3, count: block))

        let cached = try await source.read(offset: 0, length: openingEnd)
        _ = try await source.read(offset: openingEnd, length: 1)
        await source.waitForIdle()
        let events = trace.snapshot
        let stores = events.compactMap { event -> Int? in
            if case let .stored(offset, _, _) = event, offset < openingEnd { return offset }
            return nil
        }
        let drained = events.contains { if case .fetch(openingEnd, block, 1) = $0 { return true }; return false }
        let ranges = await fixture.ranges
        try require(cached == markedBytes(0..<openingEnd), "replayed prefix changed completed movie bytes")
        try require(drained, "completed opening transfer kept a slot reserved after idle")
        try require(stores == [0, block] && ranges == [0..<openingEnd, spareOffset..<(spareOffset + block),
                                                      openingEnd..<spareOffset],
                    "replayed prefix changed cache accounting or started another transfer")
    }

    static func alignedAndEOF() async throws {
        let fixture = FetchFixture()
        let source = LabSource(size: block * 12 + 3, fetch: { try await fixture.fetch($0) })
        let crossing = try await source.read(offset: block - 2, length: 4)
        try require(Array(crossing) == [0, 0, 1, 1], "cross-block bytes differ")
        let tail = try await source.read(offset: block * 12 + 1, length: Int.max)
        try require(Array(tail) == [12, 12], "partial EOF block differs")
        let empty = try await source.read(offset: Int.max, length: Int.max)
        try require(empty.isEmpty, "past EOF returned bytes")
        try await expect(.invalidRead) { _ = try await source.read(offset: -1, length: 1) }
        try await expect(.invalidRead) { _ = try await source.read(offset: 0, length: -1) }
        let calls = await fixture.calls.sorted()
        try require(calls == [0, 1, 12], "random read fetched block outside requested spans")
    }

    static func adaptiveLookahead() throws {
        var model = RangeModel(size: block * 12 + 3)
        model.recordFetch(bytes: block, elapsed: .milliseconds(100))
        model.observe(0..<block, at: .zero)
        try require(model.lookahead(after: 0, through: 0).isEmpty, "first read predicted unrelated blocks")
        try require(model.lookahead(after: 0, through: 8) == 1..<6, "large read exceeded its pipeline window")

        model.observe(block..<(2 * block), at: .milliseconds(10))
        try require(model.lookahead(after: 1, through: 1) == 2..<7, "rapid consumption did not expand the window")
        try require(model.lookahead(after: 11, through: 11) == 12..<13, "lookahead crossed the partial EOF block")

        for _ in 0..<24 {
            model.recordFetch(bytes: block, elapsed: .milliseconds(5))
        }
        try require(model.lookahead(after: 1, through: 1) == 2..<3, "faster fetches did not shrink the window")

        model.observe((block * 8)..<(block * 9), at: .seconds(1))
        try require(model.lookahead(after: 8, through: 8).isEmpty, "seek preserved the predictive window")
        model.recordFetch(bytes: block, elapsed: .milliseconds(100))
        model.observe((block * 9)..<(block * 10), at: .seconds(2))
        try require(model.lookahead(after: 9, through: 9) == 10..<11, "slow consumption expanded the window")
    }

    static func movieFollowUp() async throws {
        let cold = FetchFixture()
        let sparse = LabSource(size: block * 32, access: .movie, fetch: { try await cold.fetch($0) })
        for index in [1, 2] {
            _ = try await sparse.read(offset: index * block, length: 1)
        }
        await sparse.waitForIdle()
        try require(await cold.ranges == [block..<openingEnd, openingEnd..<(3 * block)],
                    "two sparse seeks activated startup")

        let movie = FetchFixture()
        let source = LabSource(size: block * 100, access: .movie, fetch: { try await movie.fetch($0) })
        for index in [0, 1, 2] {
            _ = try await source.read(offset: index * block, length: 1)
        }
        await source.waitForIdle()
        let expected = [0..<openingEnd, openingEnd..<(3 * block), (3 * block)..<(5 * block), (5 * block)..<(7 * block)]
        try require(await movie.ranges.sorted { $0.lowerBound < $1.lowerBound } == expected,
                    "startup did not prioritize the next demand and pair its neighbors")
        for index in 20...65 {
            _ = try await source.read(offset: index * block, length: 1)
        }
        let count = await movie.calls.count
        for index in [1, 2] {
            _ = try await source.read(offset: index * block, length: 1)
        }
        await source.waitForIdle()
        try require(await movie.calls.dropFirst(count) == [1, 2], "startup repeated after eviction")
    }

    static func movieFailedScan() async throws {
        let fixture = GatedFetch(failure: 0)
        let trace = TraceSink()
        let source = LabSource(size: 8 * block, access: .movie, fetch: { try await fixture.fetch($0) },
                               trace: { trace.record($0) })
        let scan = Task { try await source.read(offset: 0, length: 8 * block) }
        let filled = await observed { Set(await fixture.calls) == [0, 2, 4] }
        await fixture.release(0)
        if !filled { await fixture.releaseAll() }
        try await expect(.httpStatus(503)) { _ = try await scan.value }
        await fixture.releaseAll()
        await source.waitForIdle()
        let failures = trace.snapshot.compactMap { event -> Int? in
            if case let .failed(_, count) = event { return count }
            return nil
        }
        try require(failures == [2 * block], "group failure accounting must match the transfer")
        let calls = await fixture.calls.sorted()
        try require(filled && calls == [0, 2, 4], "failed scan launched extra reads")
    }


    static func seekPriority(access: RangeModel.Access = .general) async throws {
        let fixture = GatedFetch()
        let trace = TraceSink()
        let source = LabSource(size: block * 24, access: access, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        let scan = Task { try await source.read(offset: 0, length: block * 8) }
        let starts = access == .movie ? Set([0, 2, 4]) : Set(0...4)
        let filled = await observed { Set(await fixture.calls) == starts }
        let seek = Task { try await source.read(offset: 18 * block, length: 1) }
        let usedReserve = await observed { await fixture.calls.contains(18) }
        let queued = Task { try await source.read(offset: 20 * block, length: 1) }
        let queuedObserved = await observed {
            trace.snapshot.contains { if case .read(20 * block, 1) = $0 { return true }; return false }
        }
        await fixture.release(access == .movie ? 2 : 4)
        let startedNext = await observed { await fixture.calls.count >= starts.count + 2 }
        let started = await fixture.calls
        await fixture.releaseAll()

        try require(filled, "pipeline failed to fill five slots")
        try require(usedReserve, "seek waited for unrelated speculation")
        try require(queuedObserved && startedNext && started.dropFirst(starts.count + 1).first == 20,
                    "the next free slot did not go to queued demand")
        let seekBytes = try await seek.value
        let queuedBytes = try await queued.value
        let scanBytes = try await scan.value
        try require(Array(seekBytes) == [18] && Array(queuedBytes) == [20], "seek returned wrong bytes")
        try require(scanBytes.count == block * 8, "scan lost blocks after the seek")
        for index in 0..<8 {
            try require(scanBytes[index * block] == UInt8(index) && scanBytes[(index + 1) * block - 1] == UInt8(index),
                        "scan returned wrong bytes for block \(index)")
        }
    }

    static func queuedMovieSeek(indexedProxy: Bool = false) async throws {
        let fixture = GatedFetch()
        let trace = TraceSink()
        let probe = CompletionProbe()
        let size = block * 170
        let index = KeyframeIndex(size: size, offsets: [1], frames: [0], frameCount: 24)
        let source = LabSource(size: size, access: .movie, fetch: { try await fixture.fetch($0) },
                               trace: { trace.record($0) }, playback: indexedProxy, keyframes: index,
                               indexedProxy: indexedProxy)
        let scan = Task { try await source.read(offset: 0, length: block * 8) }
        let filled = await observed { Set(await fixture.calls) == [0, 2, 4] }
        let firstSeek = Task { try await source.read(offset: 40 * block, length: 1) }
        let reserved = await observed { await fixture.calls.contains(40) }
        let ordinary = Task { try await source.read(offset: 41 * block, length: 1) }
        let ordinaryQueued = await observed {
            trace.snapshot.contains { if case .read(41 * block, 1) = $0 { return true }; return false }
        }
        let secondSeek = Task { try await source.read(offset: 80 * block, length: 1) }
        let secondQueued = await observed {
            trace.snapshot.contains { if case .read(80 * block, 1) = $0 { return true }; return false }
        }
        let adjacent = Task { try await source.read(offset: 81 * block, length: 1) }
        let adjacentQueued = await observed {
            trace.snapshot.contains { if case .read(81 * block, 1) = $0 { return true }; return false }
        }
        await fixture.release(4)
        let next = await observed { await fixture.calls.count >= 5 }
        let firstHandoff = await fixture.calls.dropFirst(4).first

        let thirdSeek = Task { try await source.read(offset: 120 * block, length: 1) }
        let thirdQueued = await observed {
            trace.snapshot.contains { if case .read(120 * block, 1) = $0 { return true }; return false }
        }
        await fixture.release(40)
        let following = await observed { await fixture.calls.count >= 6 }
        let secondHandoff = await fixture.calls.dropFirst(5).first

        let canceledSeek = watchCancellation(3, source: source, offset: 160 * block, probe: probe)
        let cancelQueued = await observed {
            trace.snapshot.contains { if case .read(160 * block, 1) = $0 { return true }; return false }
        }
        canceledSeek.cancel()
        let detached = await observed { await probe.canceled == [3] }
        await fixture.releaseAll()

        try await canceledSeek.value
        try require(filled && reserved && ordinaryQueued && secondQueued && adjacentQueued,
                    "movie seek fixture did not saturate the pool")
        try require(next && firstHandoff == 80, "first free slot did not go to the distant seek")
        try require(thirdQueued && following && secondHandoff == 41, "consecutive seeks bypassed a queued reader")
        try require(cancelQueued && detached, "queued seek cancellation did not detach")
        let firstBytes = try await firstSeek.value
        let ordinaryBytes = try await ordinary.value
        let adjacentBytes = try await adjacent.value
        try require(firstBytes == Data([40]) && ordinaryBytes == Data([41]) && adjacentBytes == Data([81]),
                    "a handoff changed an older caller's result")
        let secondBytes = try await secondSeek.value
        let thirdBytes = try await thirdSeek.value
        try require(secondBytes == Data([80]) && thirdBytes == Data([120]),
                    "a queued seek returned the wrong byte")
        try require(try await scan.value == markedBytes(0..<(block * 8)), "a handoff interrupted an older scan")
        await source.waitForIdle()
        let calls = await fixture.calls
        try require(!calls.contains(160), "canceled seek started a fetch")
        let fetches = trace.snapshot.compactMap { event -> (Int, Int)? in
            if case let .fetch(_, size, active) = event { return (size, active) }
            return nil
        }
        try require(fetches.allSatisfy { $0.0 <= 2 * block && $0.1 <= RangeModel.requestLimit },
                    "seek handoff exceeded an existing transfer limit")
    }

    static func longMovieLead() async throws {
        let clock = MovieClock()
        let fixture = UniqueTimedFetch(clock: clock)
        let trace = TraceSink()
        let source = LabSource(size: 64 * block, access: .movie, fetch: { try await fixture.fetch($0) },
                               trace: { trace.record($0) }, now: { clock.now })
        let latest = 12
        for index in 0...latest {
            clock.advance(by: .milliseconds(100))
            let bytes = try await source.read(offset: index * block, length: block)
            try require(bytes == markedBytes(index * block..<(index + 1) * block), "sustained movie bytes differed")
            await source.waitForIdle()
        }
        let horizon = await fixture.covered.max() ?? 0
        try require(horizon > latest + 10 && horizon <= latest + RangeModel.maximumMovieLead,
                    "movie did not fetch within its long lead, ending at block \(horizon)")
        try require(!(await fixture.repeated), "a completed speculative movie block was fetched again")
        let peak = trace.snapshot.compactMap { event -> Int? in
            if case let .stored(_, _, cached) = event { return cached }
            return nil
        }.max() ?? 0
        try require(peak <= RangeModel.cacheLimit, "long movie lead exceeded the cache limit")
    }

    static func openingProbe() throws {
        for optIn in [true, false] {
            for quick in [true, false] {
                var model = RangeModel(size: 200 * block, playback: optIn)
                let header = 0..<(block / 32)
                let expanded = 0..<(block / 4)
                for i in 0..<3 {
                    let now = Duration.milliseconds(i * 5)
                    let plan = model.plan(for: header, access: .movie, nextUncached: false, at: now)
                    try require(plan.startupBlocks == 0, "a repeated header armed the startup wait")
                    model.observe(header, at: now, access: .movie)
                }
                let elapsed = Duration.milliseconds(quick ? 40 : 500)
                let next = model.plan(for: expanded, access: .movie, nextUncached: false, at: elapsed)
                try require((next.startupBlocks > 0) == (optIn && !quick), "expanded opening used the wrong policy")
                model.observe(expanded, at: elapsed, access: .movie)
                let adjacent = openingEnd..<(openingEnd + block / 4)
                let continuation = model.plan(for: adjacent, access: .movie, nextUncached: true, at: .seconds(1))
                if next.startupBlocks > 0 {
                    try require(continuation.startupBlocks == 0, "two waits on one opening")
                }
            }
        }
    }

    static func slowOpening() throws {
        for ms in [179, 180, 599, 600, 1499, 1500, 9000] {
            var model = RangeModel(size: 200 * block, playback: true)
            let read = 0..<(block / 32)
            _ = model.plan(for: read, access: .movie, nextUncached: false, at: .zero)
            model.observe(read, at: .zero, access: .movie)
            let plan = model.plan(for: 0..<(block / 8), access: .movie, nextUncached: false, at: .milliseconds(ms))
            let limit = ms < 180 ? 0 : (ms < 600 ? 3 : (ms < 1500 ? 5 : 20))
            try require(plan.startupLimit == .seconds(limit) && plan.startupBlocks <= RangeModel.maximumMovieLead,
                        "opening time changed the wrong limit")
        }
    }

    static func seekRunway() throws {
        for enabled in [false, true] {
            for length in [1, block / 8] {
                var model = RangeModel(size: 200 * block, playback: enabled)
                for i in 0...5 {
                    model.observe((i * block)..<((i + 1) * block), at: .milliseconds(140 * i), access: .movie)
                }
                let target = 40 * block
                let read = target..<(target + length)
                let first = model.plan(for: read, access: .movie, nextUncached: false)
                let expected = enabled && length >= block / 8 ? RangeModel.requestLimit - 2 : 0
                try require(first.isSeek && first.demandEnd == 40 && first.windowEnd == 40 + expected,
                            "post-seek lead requires a sustained playback history and substantial read")
                model.observe(read, at: .seconds(1), access: .movie)
                let end = 199 * block
                let second = model.plan(for: end..<(end + length), access: .movie, nextUncached: false)
                try require(second.isSeek && second.windowEnd == 199, "repeated jumps issued speculation")
            }
        }
    }

    static func warmedSource(clock: MovieClock, trace: TraceSink, distant: GatedFetch) async throws -> LabSource {
        let source = LabSource(size: 100 * block, access: .movie, fetch: { range in
            if range.lowerBound >= 40 * block { return try await distant.fetch(range) }
            return markedBytes(range)
        }, trace: { trace.record($0) }, now: { clock.now }, playback: true)
        await source.readerOpened()
        for i in 5...11 {
            clock.advance(by: .milliseconds(125))
            _ = try await source.read(offset: i * block, length: block)
            await source.waitForIdle()
        }
        return source
    }

    static func seekFailureSuppression() async throws {
        let gate = GatedFetch(failure: 41)
        let trace = TraceSink()
        let source = try await warmedSource(clock: MovieClock(), trace: trace, distant: gate)
        let demand = Task { try await source.read(offset: 40 * block, length: block / 8) }
        let active = await observed { await gate.calls.sorted() == [40, 41, 43] }
        await gate.release(41)
        let failed = await observed {
            trace.snapshot.contains { event in
                if case let .failed(offset, _) = event { return offset == 41 * block }
                return false
            }
        }
        await gate.releaseAll()
        _ = try await demand.value
        await source.waitForIdle()
        let starts = await gate.calls.sorted()
        try require(active && failed && starts == [40, 41, 43], "failed seek pair was speculatively resubmitted")
        let retry = try await source.read(offset: 41 * block, length: 1)
        try require(retry == Data([41]), "failed seek pair suppressed a later demand")
        await source.readerClosed()
    }

    static func reopenAfterPlayback() async throws {
        let gate = GatedFetch()
        await gate.releaseAll()
        let source = try await warmedSource(clock: MovieClock(), trace: TraceSink(), distant: gate)
        await source.readerClosed()
        await source.readerOpened()
        _ = try await source.read(offset: 40 * block, length: block / 8)
        await source.waitForIdle()
        let ranges = await gate.ranges
        try require(ranges == [40 * block..<41 * block], "reopened reader inherited a different stream's history")
        await source.readerClosed()
    }

    static func startupReadiness() throws {
        let batch = RangeModel.requestLimit
        for n in 0...RangeModel.maximumMovieLead {
            let target = RangeModel.maximumMovieLead
            let early = RangeModel.startupReady(verified: n, target: target, elapsed: .milliseconds(750))
            let late = RangeModel.startupReady(verified: n, target: target, elapsed: .milliseconds(751))
            try require(early == (n >= batch) && late == (n >= target), "unverified or slow partial lead released")
        }
    }

    static func finalClose() async throws {
        let setup = StartupFixture()
        await setup.source.readerOpened()
        await setup.source.readerOpened()
        try await setup.open()
        let read = setup.continuation()
        let demanded = await setup.demanded()
        await setup.fetch.release(StartupFixture.first)
        let waiting = await setup.waiting()
        await setup.source.readerClosed()
        let held = await setup.completion.offsets.isEmpty
        await setup.source.readerClosed()
        let returned = await setup.returned()
        let started = setup.fetchCount
        await setup.releaseAll()
        try await requireStartupBytes(read)
        await setup.source.waitForIdle()
        try require(demanded && waiting && held && returned, "incorrect open reader accounting")
        try require(setup.fetchCount == started, "final close started new speculative work")
        await setup.source.readerOpened()
        let again = try await setup.source.read(offset: 50 * block, length: 1)
        await setup.source.readerClosed()
        try require(again == Data([50]), "read after reopen failed")
    }

    static func startupReservoir() async throws {
        let setup = StartupFixture()
        try await setup.open()
        let continuation = setup.continuation()
        let demanded = await setup.demanded()
        await setup.fetch.release(StartupFixture.first)
        let waiting = await setup.waiting()
        let held = await setup.completion.offsets.isEmpty
        await setup.fetch.releaseAll()
        let returned = await setup.returned()
        let timerStopped = await observed { await setup.timer.finished }
        await setup.timer.expire()
        try require(demanded && waiting && held && returned && timerStopped,
                    "successful continuation did not wait for the held reservoir")
        try await requireStartupBytes(continuation)
        await setup.source.waitForIdle()

        let stored = Set(setup.trace.snapshot.compactMap { event -> Int? in
            if case let .stored(offset, _, _) = event { return offset / block }
            return nil
        })
        let target = StartupFixture.first..<(StartupFixture.first + setup.plan.startupBlocks)
        try require(target.count > 10 && stored.isSuperset(of: target), "startup reservoir was incomplete")
    }

    static func startupDeadline() async throws {
        let setup = StartupFixture()
        try await setup.open()
        let continuation = setup.continuation()
        let demanded = await setup.demanded()
        let demandTime = Duration.milliseconds(700)
        setup.clock.advance(by: demandTime)
        await setup.fetch.release(StartupFixture.first)
        let waiting = await setup.waiting()
        let budget = await setup.timer.remaining
        let before = setup.fetchCount
        setup.clock.advance(by: budget ?? .zero)
        await setup.timer.expire()
        let returned = await setup.returned()
        await setup.releaseAll()
        try require(demanded && waiting && returned && budget == setup.plan.startupLimit - demandTime,
                    "startup deadline did not include the demanded transfer")
        try await requireStartupBytes(continuation)
        await setup.source.waitForIdle()
        try require(setup.fetchCount == before, "expired startup replenished speculative work")
    }

    static func startupCancellation() async throws {
        let setup = StartupFixture()
        try await setup.open()
        let continuation = setup.continuation()
        let demanded = await setup.demanded()
        await setup.fetch.release(StartupFixture.first)
        let waiting = await setup.waiting()
        continuation.cancel()
        let returned = await setup.returned()
        let timerStopped = await observed { await setup.timer.finished }
        await setup.releaseAll()
        try require(demanded && waiting && returned && timerStopped, "canceled startup remained attached")
        do {
            _ = try await continuation.value
            throw TestFailure(message: "canceled startup returned bytes")
        } catch is CancellationError {}
        await setup.source.waitForIdle()
    }

    static func startupFailures() async throws {
        let firstCandidate = StartupFixture.first + 1
        for afterDemand in [false, true] {
            let setup = StartupFixture(failure: firstCandidate)
            try await setup.open()
            let continuation = setup.continuation()
            let candidateStarted = await observed { await setup.fetch.calls.contains(firstCandidate) }
            if afterDemand { await setup.fetch.release(StartupFixture.first) }
            let waiting = afterDemand ? await setup.waiting() : false
            let before = setup.fetchCount
            await setup.fetch.release(firstCandidate)
            let failed = await observed {
                setup.trace.snapshot.contains { if case .failed(firstCandidate * block, _) = $0 { return true }; return false }
            }
            if !afterDemand { await setup.fetch.release(StartupFixture.first) }
            let returned = await setup.returned()
            let timerStarted = await setup.timer.remaining != nil
            await setup.releaseAll()
            try require(candidateStarted && failed && returned && waiting == afterDemand && timerStarted == afterDemand,
                        "failed speculative startup transfer did not release the successful read")
            try await requireStartupBytes(continuation)
            await setup.source.waitForIdle()
            try require(setup.fetchCount == before, "failed startup replenished speculative work")
        }

        let setup = StartupFixture(failure: StartupFixture.first)
        try await setup.open()
        let continuation = setup.continuation()
        let demanded = await setup.demanded()
        await setup.fetch.release(StartupFixture.first)
        let returned = await setup.returned()
        let timerStarted = await setup.timer.remaining != nil
        await setup.releaseAll()
        try require(demanded && returned && !timerStarted,
                    "demanded startup failure went through the optional wait")
        try await expect(.httpStatus(503)) { _ = try await continuation.value }
        await setup.source.waitForIdle()
    }

    static func startupSuperseded() async throws {
        let setup = StartupFixture()
        try await setup.open()
        let continuation = setup.continuation()
        let demanded = await setup.demanded()
        await setup.fetch.release(StartupFixture.first)
        let waiting = await setup.waiting()
        let seek = Task { try await setup.source.read(offset: 50 * block, length: 1) }
        let started = await observed { await setup.fetch.calls.contains(50) }
        let returned = await setup.returned()
        let timerStopped = await observed { await setup.timer.finished }
        await setup.releaseAll()
        try require(demanded && waiting && started && returned && timerStopped,
                    "distant input did not supersede the startup wait")
        try await requireStartupBytes(continuation)
        try require(try await seek.value == Data([50]), "seek returned wrong bytes after startup")
        await setup.source.waitForIdle()
    }

    private static func requireStartupBytes(_ read: Task<Data, Error>) async throws {
        try require(try await read.value == markedBytes(openingEnd..<(openingEnd + StartupFixture.length)),
                    "startup reservoir altered demanded bytes")
    }

    static func coalescingAndLimit() async throws {
        let fixture = GatedFetch()
        let trace = TraceSink()
        let source = LabSource(size: block * 20, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        let reads = [0, 0, 0, 2, 4, 6, 8, 10].map { index in
            Task {
                let bytes = try await source.read(offset: index * block, length: 1)
                try require(Array(bytes) == [UInt8(index)], "concurrent read returned wrong bytes")
            }
        }
        let saturated = await observed {
            let calls = await fixture.calls
            let joins = trace.snapshot.filter { if case .joined(0, _) = $0 { return true }; return false }
            return calls.count == RangeModel.requestLimit && joins.count == 2
        }
        await fixture.releaseAll()
        for read in reads { try await read.value }
        let calls = await fixture.calls
        let maximum = await fixture.maximumActive
        try require(saturated, "coalesced readers failed to fill the request pool")
        try require(calls.filter { $0 == 0 }.count == 1, "same block fetched more than once")
        try require(maximum == RangeModel.requestLimit, "request pool reached \(maximum) instead of six")
    }

    static func eviction() async throws {
        let fixture = FetchFixture()
        let trace = TraceSink()
        let fullBlocks = RangeModel.cacheLimit / block
        let newest = fullBlocks * 2
        let source = LabSource(size: block * (newest + 1), fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        for index in stride(from: 0, through: newest, by: 2) {
            _ = try await source.read(offset: index * block, length: 1)
        }
        _ = try await source.read(offset: newest * block, length: 1)
        _ = try await source.read(offset: 0, length: 1)
        let calls = await fixture.calls
        try require(calls.filter { $0 == 0 }.count == 2, "oldest block survived budget pressure")
        try require(calls.filter { $0 == newest }.count == 1, "latest block was evicted")
        let peaks = trace.snapshot.compactMap { event -> Int? in
            if case .stored(_, _, let cached) = event { return cached }
            return nil
        }
        try require(peaks.max() == RangeModel.cacheLimit, "completed cache exceeded or missed its cap")
    }

    static func failureAndRetry() async throws {
        let fixture = FetchFixture(nextFailure: 0)
        let source = LabSource(size: block, fetch: { try await fixture.fetch($0) })
        try await expect(.httpStatus(503)) { _ = try await source.read(offset: 0, length: 1) }
        let bytes = try await source.read(offset: 0, length: 1)
        let calls = await fixture.calls
        try require(Array(bytes) == [0] && calls == [0, 0], "foreground retry did not fetch")
    }

    static func prefetchFailure() async throws {
        let fixture = FetchFixture(nextFailure: 1)
        let trace = TraceSink()
        let source = LabSource(size: block * 2, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        _ = try await source.read(offset: 0, length: 1)
        _ = try await source.read(offset: 1, length: 1)
        let failed = await observed {
            trace.snapshot.contains { if case .failed = $0 { return true }; return false }
        }
        try require(failed, "failed speculation did not finish")
        _ = try await source.read(offset: 2, length: 1)
        let speculativeStarts = trace.snapshot.filter {
            if case .fetch(block, _, _) = $0 { return true }; return false
        }
        try require(speculativeStarts.count == 1, "failed speculation was immediately attempted again")
        let bytes = try await source.read(offset: block, length: 1)
        let calls = await fixture.calls
        try require(Array(bytes) == [1] && calls == [0, 1, 1], "demand consumed a speculative failure")
    }

    static func joinedPrefetchFailure(_ error: LabRangeError) async throws {
        let fixture = GatedFetch(failure: 1, failureError: error)
        let trace = TraceSink()
        let source = LabSource(size: block * 2, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        let scan = Task { try await source.read(offset: 0, length: block * 2) }
        let filled = await observed { Set(await fixture.calls) == [0, 1] }
        let seek = Task { try await source.read(offset: block, length: 1) }
        let joined = await observed {
            trace.snapshot.contains { if case .joined(block, _) = $0 { return true }; return false }
        }
        await fixture.release(1)
        let failed = await observed {
            trace.snapshot.contains { if case .failed(block, _) = $0 { return true }; return false }
        }
        let starts = trace.snapshot.filter { if case .fetch(block, _, _) = $0 { return true }; return false }
        await fixture.releaseAll()

        try require(filled && joined, "demand did not join the speculative flight")
        try require(failed && starts.count == 1, "joined failure automatically retried")
        try await expect(error) { _ = try await seek.value }
        let scanBytes = try await scan.value
        let calls = await fixture.calls
        try require(calls.filter { $0 == 1 }.count == 2, "new demand did not fetch after a terminal failure")
        try require(scanBytes.count == block * 2 && scanBytes[block] == 1, "new demand returned wrong bytes")
    }

    static func canceledWaiters() async throws {
        let fixture = GatedFetch()
        let trace = TraceSink()
        let probe = CompletionProbe()
        let source = LabSource(size: block * 20, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        let started = (0..<RangeModel.requestLimit).map { index in
            Task { try await source.read(offset: index * 2 * block, length: 1) }
        }
        let saturated = await observed { await fixture.calls.count == RangeModel.requestLimit }
        let shared = watchCancellation(1, source: source, offset: 0, probe: probe)
        let queued = watchCancellation(2, source: source, offset: 18 * block, probe: probe)
        let attached = await observed {
            let events = trace.snapshot
            return events.contains { if case .joined(0, _) = $0 { return true }; return false }
                && events.contains { if case .read(18 * block, 1) = $0 { return true }; return false }
        }

        shared.cancel()
        queued.cancel()
        let prompt = await observed { await probe.canceled == [1, 2] }
        let idle = Task {
            await source.waitForIdle()
            return trace.snapshot
        }
        await fixture.releaseAll()

        try await shared.value
        try await queued.value
        for (index, task) in started.enumerated() {
            let bytes = try await task.value
            try require(Array(bytes) == [UInt8(index * 2)], "cancellation affected another reader")
        }
        let completed = await idle.value.filter { if case .stored = $0 { return true }; return false }
        let calls = await fixture.calls
        try require(saturated && attached && prompt, "canceled waiters did not detach while transfers were gated")
        try require(calls.sorted() == [0, 2, 4, 6, 8, 10], "cancellation re-fetched a shared block or fetched queued demand")
        try require(completed.count == RangeModel.requestLimit, "idle returned before successful transfers finished")
    }

    static func canceledSpeculation() async throws {
        let fixture = GatedFetch(failure: 1)
        let trace = TraceSink()
        let probe = CompletionProbe()
        let source = LabSource(size: block * 2, fetch: { try await fixture.fetch($0) }, trace: { trace.record($0) })
        let scan = Task { try await source.read(offset: 0, length: 1) }
        let started = await observed { await fixture.calls == [0] }
        if !started { await fixture.releaseAll() }
        try require(started, "initial demand did not start")
        await fixture.release(0)
        _ = try await scan.value
        _ = try await source.read(offset: 1, length: 1)
        let prefetched = await observed { await fixture.calls == [0, 1] }
        let seek = watchCancellation(2, source: source, offset: block, probe: probe)
        let joined = await observed {
            trace.snapshot.contains { if case .joined(block, _) = $0 { return true }; return false }
        }

        seek.cancel()
        let prompt = await observed { await probe.canceled.contains(2) }
        let idle = Task {
            await source.waitForIdle()
            return trace.snapshot
        }
        await fixture.releaseAll()
        let eventsAtIdle = await idle.value
        try await seek.value
        let calls = await fixture.calls
        try require(prefetched && joined && prompt, "speculative waiter did not cancel before failure")
        try require(calls == [0, 1], "canceled speculative waiter triggered another transfer")
        try require(eventsAtIdle.contains { if case .failed(block, _) = $0 { return true }; return false },
                    "idle returned before the failed transfer drained")
    }
}
