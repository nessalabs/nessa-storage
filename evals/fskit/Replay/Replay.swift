import Darwin
import Foundation

private let block = RangeModel.blockSize

private struct CheckFailure: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
}

private func require(_ condition: Bool, _ message: String) throws {
    guard condition else { throw CheckFailure(message) }
}

private func expectedByte(at offset: Int, version: Int) -> UInt8 {
    let page = UInt64(offset / 256)
    let position = offset % 256
    let marker = page &* 0x9e3779b97f4a7c15 &+ UInt64(version + 1) &* 0xd1b54a32d192ed03
    if position < 8 {
        return UInt8(truncatingIfNeeded: marker >> (position * 8))
    }
    return UInt8(truncatingIfNeeded: Int(marker >> 56) + position * 31)
}

private func agrees(_ data: Data, offset: Int, length: Int, version: Int = 0) -> Bool {
    guard data.count == length else { return false }
    return data.withUnsafeBytes { (bytes: UnsafeRawBufferPointer) in
        for index in bytes.indices where bytes[index] != expectedByte(at: offset + index, version: version) {
            return false
        }
        return true
    }
}

private func expect(_ expected: LabRangeError, _ operation: () async throws -> Void) async throws {
    do {
        try await operation()
        throw CheckFailure("Expected \(expected)")
    } catch let actual as LabRangeError {
        try require(actual == expected, "Expected \(expected), received \(actual)")
    }
}

private func expectCancellation(_ task: Task<Data, Error>) async throws {
    task.cancel()
    do {
        _ = try await task.value
        throw CheckFailure("Canceled operation returned data")
    } catch is CancellationError {
    }
}

private func until(_ name: String, _ ready: () async throws -> Bool) async throws {
    let clock = ContinuousClock()
    let deadline = clock.now.advanced(by: .seconds(3))
    while clock.now < deadline {
        if try await ready() { return }
        try await Task.sleep(for: .milliseconds(1))
    }
    throw CheckFailure("Timed out waiting for \(name)")
}

private func millis(_ duration: Duration) -> Double {
    let parts = duration.components
    return Double(parts.seconds) * 1_000 + Double(parts.attoseconds) / 1e15
}

private struct Counters: Encodable {
    var cacheHitBytes = 0
    var fetchBytes = 0
    var fetches = 0
    var joins = 0
    var failedFetches = 0
    var peakCacheBytes = 0
    var peakFlights = 0
    var stores = 0
}

private final class Trace: @unchecked Sendable {
    private let lock = NSLock()
    private var counters = Counters()
    private var offsets: [Int] = []

    func record(_ event: LabSource.Trace) {
        lock.withLock {
            switch event {
            case .read:
                break
            case let .cacheHit(_, bytes, cached):
                counters.cacheHitBytes += bytes
                counters.peakCacheBytes = max(counters.peakCacheBytes, cached)
            case .joined:
                counters.joins += 1
            case let .fetch(offset, bytes, active):
                offsets.append(offset)
                counters.fetches += 1
                counters.fetchBytes += bytes
                counters.peakFlights = max(counters.peakFlights, active)
            case let .stored(_, _, cached):
                counters.stores += 1
                counters.peakCacheBytes = max(counters.peakCacheBytes, cached)
            case .failed:
                counters.failedFetches += 1
            }
        }
    }

    var snapshot: Counters { lock.withLock { counters } }
    var starts: [Int] { lock.withLock { offsets } }
}

private actor HeldFetches {
    private var pending: [Int: CheckedContinuation<Void, Never>] = [:]
    private var released = false

    func fetch(_ range: Range<Int>) async -> Data {
        if !released {
            await withCheckedContinuation { pending[range.lowerBound] = $0 }
        }
        return Data(repeating: UInt8(truncatingIfNeeded: range.lowerBound / block), count: range.count)
    }

    func isHolding(_ offset: Int) -> Bool { pending[offset] != nil }

    func release(_ offset: Int) { pending.removeValue(forKey: offset)?.resume() }

    func releaseAll() {
        released = true
        for continuation in pending.values { continuation.resume() }
        pending.removeAll()
    }
}

private actor BackoffProbe {
    private(set) var delay: Duration?

    func sleep(for delay: Duration) async throws {
        self.delay = delay
        try await Task.sleep(for: .seconds(10))
    }
}

private struct SplitMix64 {
    var state: UInt64

    mutating func next() -> UInt64 {
        state &+= 0x9e3779b97f4a7c15
        var result = state
        result = (result ^ (result >> 30)) &* 0xbf58476d1ce4e5b9
        result = (result ^ (result >> 27)) &* 0x94d049bb133111eb
        return result ^ (result >> 31)
    }
}

private struct Workload: Encodable {
    let profile: String
    let workload: String
    let offsets: [Int]
    let requestedBytes: Int
    let elapsedMs: Double
    let p50ReadMs: Double
    let p95ReadMs: Double
    let maxPlaybackLatenessMs: Double?
    let playbackDeadlineMisses: Int?
    let counters: Counters
}

private struct Report: Encodable {
    let checks: [String]
    let workloads: [Workload]
    let processPeakRSSBytes: Int
}

@main
private struct Replay {
    let port: UInt16

    static func main() async {
        do {
            let args = CommandLine.arguments
            if args.dropFirst().first == "--block-size" {
                print(block, block * RangeModel.maximumGroup)
                return
            }
            let replay = Replay(port: UInt16(args[1])!)
            let steps = Int(args[2])!
            let seed = UInt64(args[3])!
            let scale = Double(args[4])!
            try await replay.bounds()
            try await replay.seekPriority()
            try replay.adaptiveTime()
            try await replay.transientFaults()
            try await replay.invalidResponses()
            try await replay.cancellation()
            var workloads: [Workload] = []
            for profile in args.dropFirst(5) {
                workloads.append(try await replay.workload(profile, "playback", steps, seed, scale))
                workloads.append(try await replay.workload(profile, "seek", steps, seed, scale))
            }
            var usage = rusage()
            getrusage(RUSAGE_SELF, &usage)
            let report = Report(
                checks: ["bounds", "seek_priority_and_coalescing", "adaptive_time", "transient_retry", "invalid_responses_and_version_change",
                         "range_digest_validation", "transfer_and_backoff_cancellation"],
                workloads: workloads, processPeakRSSBytes: usage.ru_maxrss)
            print(String(decoding: try JSONEncoder().encode(report), as: UTF8.self))
        } catch {
            fputs("Local replay failed: \(error)\n", stderr)
            exit(1)
        }
    }

    func meter(_ name: String, retry: MeterRangeRetry = MeterRangeRetry()) -> MeterHTTP {
        MeterHTTP(token: "replay-\(name)", port: port, retry: retry)
    }

    func makeSource(_ meter: MeterHTTP, _ movie: MeterHTTP.Movie, _ trace: Trace,
                    access: RangeModel.Access = .general) -> LabSource {
        LabSource(size: movie.size, access: access, streamingFetch: { range, deliver in
            return try await meter.read(movie: movie, range: range, onPrefix: deliver)
        }, trace: { trace.record($0) })
    }

    func bounds() async throws {
        let meter = meter("bounds")
        let movie = try await meter.movie()
        let source = makeSource(meter, movie, Trace())
        let crossing = try await source.read(offset: block - 2, length: 4)
        try require(agrees(crossing, offset: block - 2, length: 4), "Cross-block bytes differ")
        let tail = try await source.read(offset: movie.size - 3, length: Int.max)
        try require(agrees(tail, offset: movie.size - 3, length: 3), "EOF was not clipped")
        let empty = try await source.read(offset: Int.max, length: Int.max)
        try require(empty.isEmpty, "Past EOF returned bytes")
        try await expect(.invalidRead) { _ = try await source.read(offset: -1, length: 3) }
    }

    func seekPriority() async throws {
        let fixture = HeldFetches()
        let trace = Trace()
        let source = LabSource(size: 18 * block, fetch: { range in
            return await fixture.fetch(range)
        }, trace: { trace.record($0) })
        let playback = Task { try await source.read(offset: 0, length: 8 * block) }
        do {
            try await until("five occupied playback slots") { trace.starts.count == 5 }
            let overlapping = Task { try await source.read(offset: 0, length: 1) }
            try await until("overlapping demand to join") { trace.snapshot.joins == 1 }
            let target = 15 * block
            let seek = Task { try await source.read(offset: target, length: 1) }
            try await until("seek to take the reserved slot") { await fixture.isHolding(target) }
            try require(trace.starts == [0, block, 2 * block, 3 * block, 4 * block, target],
                        "Seek did not start sixth while playback was held")
            await fixture.release(target)
            let chosen = try await seek.value
            try require(chosen == Data([15]), "Seek returned wrong bytes")
            await fixture.releaseAll()
            let joined = try await overlapping.value
            try require(joined == Data([0]), "Joined request returned wrong bytes")
            _ = try await playback.value
            try require(trace.snapshot.peakFlights == RangeModel.requestLimit, "Seek did not fill the reserved slot")
        } catch {
            await fixture.releaseAll()
            throw error
        }
    }

    func adaptiveTime() throws {
        var model = RangeModel(size: 20 * block)
        model.recordFetch(bytes: block, elapsed: .seconds(1))
        model.observe(0..<block, at: .zero)
        var fast = model
        model.observe(block..<(2 * block), at: .seconds(10))
        fast.observe(block..<(2 * block), at: .milliseconds(100))
        try require(model.lookahead(after: 1, through: 1) == 2..<3,
                    "Slow playback did not keep the minimum lookahead")
        try require(fast.lookahead(after: 1, through: 1) == 2..<7,
                    "Fast playback did not reach the lookahead cap")
        fast.observe((15 * block)..<(16 * block), at: .milliseconds(101))
        try require(fast.lookahead(after: 15, through: 15).isEmpty,
                    "A seek did not reset predicted lookahead")
    }

    func transientFaults() async throws {
        for name in ["retry", "disconnect"] {
            let meter = meter(name)
            let movie = try await meter.movie()
            let bytes = try await meter.read(movie: movie, range: 0..<4096)
            try require(agrees(bytes, offset: 0, length: 4096), "\(name) retry returned wrong bytes")
        }
        let meter = meter("retry-limit")
        let movie = try await meter.movie()
        try await expect(.httpStatus(503)) { _ = try await meter.read(movie: movie, range: 0..<4096) }
    }

    func invalidResponses() async throws {
        let cases: [(String, LabRangeError)] = [
            ("misrange", .invalidContentRange), ("stale", .versionMismatch), ("replacement", .httpStatus(412)),
            ("missing-digest", .invalidResponse), ("invalid-digest", .invalidResponse),
            ("corrupt", .versionMismatch),
        ]
        for (name, expected) in cases {
            let meter = meter(name)
            let movie = try await meter.movie()
            if name == "replacement" {
                let original = try await meter.read(movie: movie, range: 0..<32)
                try require(agrees(original, offset: 0, length: 32), "Original pin returned wrong bytes")
            }
            let trace = Trace()
            let source = makeSource(meter, movie, trace)
            try await expect(expected) { _ = try await source.read(offset: 0, length: 32) }
            await source.waitForIdle()
            try require(trace.snapshot.stores == 0, "\(name) stored a rejected response")
            if name == "corrupt" {
                let recovered = try await source.read(offset: 0, length: 32)
                await source.waitForIdle()
                try require(agrees(recovered, offset: 0, length: 32), "Corruption recovery returned the wrong bytes")
                try require(trace.snapshot.stores == 1, "Corruption recovery did not store the clean block")
            }
            if name == "replacement" {
                let newMovie = try await meter.movie()
                try require(movie.sha != newMovie.sha, "Replacement reused the pinned version")
                try await expect(.httpStatus(412)) { _ = try await meter.read(movie: movie, range: 0..<32) }
                let updated = try await meter.read(movie: newMovie, range: 0..<32)
                try require(agrees(updated, offset: 0, length: 32, version: 1), "Updated pin returned old bytes")
            }
        }
    }

    func cancellation() async throws {
        let endpoint = URL(string: "http://127.0.0.1:\(port)")!
        let slow = meter("cancel")
        let movie = try await slow.movie()
        let transfer = Task { try await slow.read(movie: movie, range: 0..<4096) }
        let observer = URLSession(configuration: .ephemeral)
        defer { observer.invalidateAndCancel() }
        var probe = URLRequest(url: endpoint.appendingPathComponent("probe"), timeoutInterval: 1)
        probe.setValue("Bearer replay-cancel", forHTTPHeaderField: "Authorization")
        try await until("delayed transfer to reach loopback") {
            let (data, _) = try await observer.data(for: probe)
            return data == Data("1".utf8)
        }
        let clock = ContinuousClock()
        let start = clock.now
        try await expectCancellation(transfer)
        try require(start.duration(to: clock.now) < .seconds(2), "Cancellation waited for the stalled response")

        let signal = BackoffProbe()
        let backoff = meter("backoff", retry: MeterRangeRetry(sleep: { try await signal.sleep(for: $0) }))
        let retryMovie = try await backoff.movie()
        let retry = Task { try await backoff.read(movie: retryMovie, range: 0..<4096) }
        try await until("retry backoff") { await signal.delay != nil }
        let delay = await signal.delay
        try require(delay == .milliseconds(250), "Unexpected retry delay")
        try await expectCancellation(retry)
    }

    func workload(_ profile: String, _ kind: String, _ steps: Int, _ seed: UInt64,
                         _ scale: Double) async throws -> Workload {
        let meter = meter("\(profile):\(kind)")
        let movie = try await meter.movie()
        let trace = Trace()
        let source = makeSource(meter, movie, trace, access: .movie)
        let clock = ContinuousClock()
        let start = clock.now
        let playbackBeat = 0.085 * scale
        let playback = kind == "playback"
        let length = playback ? block : 64 * 1024
        var random = SplitMix64(state: seed)
        var offsets: [Int] = []
        var durations: [Double] = []
        var requested = 0
        var missCount = 0
        var maxLateness = 0.0
        for step in 0..<steps {
            let offset: Int
            if playback {
                offset = step * block % ((movie.size + block - 1) / block * block)
                try await clock.sleep(until: start.advanced(by: .seconds(Double(step) * playbackBeat)))
            } else {
                offset = Int(random.next() % UInt64(movie.size))
            }
            let count = min(length, movie.size - offset)
            offsets.append(offset)
            requested += count
            let began = clock.now
            let bytes = try await source.read(offset: offset, length: length)
            let completed = clock.now
            durations.append(millis(began.duration(to: completed)))
            try require(agrees(bytes, offset: offset, length: count), "\(profile) \(kind) returned wrong bytes at \(offset)")
            if playback {
                let deadline = start.advanced(by: .seconds(Double(step + 1) * playbackBeat))
                let lateness = millis(deadline.duration(to: completed))
                missCount += lateness > 0 ? 1 : 0
                maxLateness = max(maxLateness, lateness)
            }
        }
        let elapsed = millis(start.duration(to: clock.now))
        await source.waitForIdle()
        let counters = trace.snapshot
        try require(counters.peakCacheBytes <= RangeModel.cacheLimit, "Completed cache exceeded its limit")
        try require(counters.peakFlights <= RangeModel.requestLimit, "Request concurrency exceeded its limit")
        let sorted = durations.sorted()
        return Workload(profile: profile, workload: kind, offsets: offsets, requestedBytes: requested,
                        elapsedMs: elapsed, p50ReadMs: sorted[Int(ceil(Double(steps) * 0.50)) - 1],
                        p95ReadMs: sorted[Int(ceil(Double(steps) * 0.95)) - 1],
                        maxPlaybackLatenessMs: playback ? maxLateness : nil,
                        playbackDeadlineMisses: playback ? missCount : nil, counters: counters)
    }
}
