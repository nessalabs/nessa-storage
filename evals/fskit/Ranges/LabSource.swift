import Foundation
import OSLog

actor LabSource: MovieSource {
    private final class ReadCancellation: @unchecked Sendable {
        let id = UUID()
        private let lock = NSLock()
        private var canceled = false

        var isCanceled: Bool { lock.withLock { canceled } }

        func cancel() {
            lock.withLock { canceled = true }
        }
    }

    private struct Waiter {
        let lastBlock: Int
        let coalescingEnd: Int
        let cancellation: ReadCancellation
        let continuation: CheckedContinuation<Data, Error>
    }

    private struct ReadProgress {
        let cancellation: ReadCancellation
        let plan: RangeModel.Plan
        let blocks: ClosedRange<Int>
        var current: Int
        var startup: Startup?
    }

    private struct Startup {
        let blocks: Range<Int>
        let deadline: Duration
        var stopped = false
    }

    private struct StartupWait {
        let cancellation: ReadCancellation
        let continuation: CheckedContinuation<Void, Never>
        let timer: Task<Void, Never>
    }

    enum Trace {
        case read(Int, Int)
        case cacheHit(Int, Int, Int)
        case joined(Int, Int)
        case fetch(Int, Int, Int)
        case stored(Int, Int, Int)
        case failed(Int, Int)
    }

    nonisolated let name: String
    nonisolated let size: Int

    private static let policyLog = Logger(subsystem: "com.nessalabs.StorageKitLab", category: "range-policy")

    private var model: RangeModel
    private let access: RangeModel.Access
    typealias StreamingFetch = @Sendable (Range<Int>, @escaping @Sendable (Data) -> Void) async throws -> Data
    private let fetch: StreamingFetch
    private let trace: @Sendable (Trace) -> Void
    private let now: @Sendable () -> Duration
    private let sleep: @Sendable (Duration) async throws -> Void
    private var cache: [Int: Data] = [:]
    private var lru: [Int] = []
    private var cacheBytes = 0
    private var flights: Set<Int> = []
    private var demands: [UInt64: Int] = [:]
    private var tickets: [Int: UInt64] = [:]
    private var firstTicket: UInt64 = 0
    private var nextTicket: UInt64 = 0
    private var fifoDispatchOwed = false
    private var pendingSeek: ReadCancellation?
    private var waiters: [Int: [UUID: Waiter]] = [:]
    private var waitingBlocks: [UUID: Int] = [:]
    private var failedSpeculation: Set<Int> = []
    private var progress: ReadProgress?
    private var startupWait: StartupWait?
    private var activeReads = 0
    private var openReaders = 0
    private var idleWaiters: [CheckedContinuation<Void, Never>] = []

    static func connect(token: String) async throws -> LabSource {
        try await connect(meter: MeterHTTP(token: token))
    }

    static func connect(meter: MeterHTTP) async throws -> LabSource {
        let movie = try await meter.movie()
        let logger = Logger(subsystem: "com.nessalabs.StorageKitLab", category: "ranges")
        return LabSource(name: movie.name, size: movie.size, access: .movie, streamingFetch: { range, deliver in
            try await meter.read(movie: movie, range: range) { data in
                logger.info("prefix offset=\(range.lowerBound, privacy: .public) size=\(data.count, privacy: .public)")
                deliver(data)
            }
        }, trace: { event in
            switch event {
            case let .read(offset, size):
                logger.info("read offset=\(offset, privacy: .public) size=\(size, privacy: .public)")
            case let .cacheHit(offset, size, cached):
                logger.info("hit offset=\(offset, privacy: .public) size=\(size, privacy: .public) cached=\(cached, privacy: .public)")
            case let .joined(offset, size):
                logger.info("join offset=\(offset, privacy: .public) size=\(size, privacy: .public)")
            case let .fetch(offset, size, active):
                logger.info("fetch offset=\(offset, privacy: .public) size=\(size, privacy: .public) active=\(active, privacy: .public)")
            case let .stored(offset, size, cached):
                logger.info("stored offset=\(offset, privacy: .public) size=\(size, privacy: .public) cached=\(cached, privacy: .public)")
            case let .failed(offset, size):
                logger.error("fetch failed offset=\(offset, privacy: .public) size=\(size, privacy: .public)")
            }
        }, playback: true, proxyDurationSeconds: movie.durationSeconds, keyframes: movie.keyframes,
          indexedProxy: movie.id == MeterHTTP.Representation.proxy.rawValue
              || movie.id == MeterHTTP.Representation.smallProxy.rawValue)
    }

    init(size: Int, access: RangeModel.Access = .general,
         fetch: @escaping @Sendable (Range<Int>) async throws -> Data,
         trace: @escaping @Sendable (Trace) -> Void = { _ in },
         now: (@Sendable () -> Duration)? = nil,
         sleep: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) },
         playback: Bool = false, keyframes: KeyframeIndex? = nil, indexedProxy: Bool = false) {
        self.init(size: size, access: access, streamingFetch: { range, _ in
            try await fetch(range)
        }, trace: trace, now: now, sleep: sleep, playback: playback, keyframes: keyframes, indexedProxy: indexedProxy)
    }

    init(size: Int, access: RangeModel.Access, streamingFetch: @escaping StreamingFetch,
         trace: @escaping @Sendable (Trace) -> Void = { _ in },
         now: (@Sendable () -> Duration)? = nil,
         sleep: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) },
         playback: Bool = false,
         proxyDurationSeconds: Double? = nil, keyframes: KeyframeIndex? = nil, indexedProxy: Bool = false) {
        self.init(name: MeterHTTP.Representation.original.rawValue, size: size, access: access, streamingFetch: streamingFetch,
                  trace: trace, now: now, sleep: sleep, playback: playback, proxyDurationSeconds: proxyDurationSeconds,
                  keyframes: keyframes, indexedProxy: indexedProxy)
    }

    private init(name: String, size: Int, access: RangeModel.Access, streamingFetch: @escaping StreamingFetch,
                 trace: @escaping @Sendable (Trace) -> Void,
                 now: (@Sendable () -> Duration)? = nil,
                 sleep: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) },
                 playback: Bool, proxyDurationSeconds: Double?, keyframes: KeyframeIndex?, indexedProxy: Bool) {
        self.name = name
        self.size = size
        self.access = access
        self.model = RangeModel(size: size, playback: playback, proxyDurationSeconds: proxyDurationSeconds,
                                keyframes: keyframes, indexedProxy: indexedProxy)
        self.fetch = streamingFetch
        self.trace = trace
        let clock = ContinuousClock()
        let start = clock.now
        self.now = now ?? { start.duration(to: clock.now) }
        self.sleep = sleep
    }

    func readerOpened() {
        openReaders += 1
        if access == .movie, model.usesIndexedProxy, openReaders > 1 {
            model.resetProxyMotion()
            progress = nil
        }
    }

    func readerClosed() {
        guard openReaders > 0 else { return }
        openReaders -= 1
        if openReaders == 0 {
            model.endStream()
            progress = nil
            resumeStartup()
        }
    }

    func read(offset: Int, length: Int) async throws -> Data {
        try Task.checkCancellation()
        let read = try model.bounds(offset: offset, length: length)
        trace(.read(read.lowerBound, read.count))
        guard !read.isEmpty else { return Data() }

        let cancellation = ReadCancellation()
        activeReads += 1
        defer {
            activeReads -= 1
            signalIdle()
        }
        return try await withTaskCancellationHandler {
            try await readBytes(read, cancellation: cancellation)
        } onCancel: {
            cancellation.cancel()
            Task { await self.detach(cancellation) }
        }
    }

    func waitForIdle() async {
        guard activeReads != 0 || !flights.isEmpty else { return }
        await withCheckedContinuation { idleWaiters.append($0) }
    }

    private func signalIdle() {
        guard activeReads == 0, flights.isEmpty else { return }
        let completed = idleWaiters
        idleWaiters.removeAll()
        for waiter in completed { waiter.resume() }
    }

    private func readBytes(_ read: Range<Int>, cancellation: ReadCancellation) async throws -> Data {
        try Task.checkCancellation()
        let first = model.block(containing: read.lowerBound)
        let last = model.block(containing: read.upperBound - 1)
        let followsOpening = first == RangeModel.maximumGroup && cache[0] != nil && flights.contains(first - 1)
        let nextUncached = first > 0 && (cache[first - 1] != nil || followsOpening) && cache[first] == nil
        let started = now()
        if access == .movie, progress?.cancellation.isCanceled == true { model.resetProxyMotion() }
        let plan = model.plan(for: read, access: access, nextUncached: nextUncached, at: started,
                              firstCached: cache[first] != nil, singleReader: openReaders <= 1 && activeReads == 1)
        if let policy = plan.proxyPolicy {
            Self.policyLog.info("policy=\(policy.rawValue, privacy: .public) offset=\(read.lowerBound, privacy: .public) size=\(read.count, privacy: .public)")
        } else {
            model.observe(read, at: started, access: access)
        }
        let startup = plan.startupBlocks > 0 && plan.startupLimit > .zero
            ? Startup(blocks: first..<(first + plan.startupBlocks), deadline: started + plan.startupLimit) : nil
        resumeStartup()
        progress = ReadProgress(cancellation: cancellation, plan: plan, blocks: first...last, current: first,
                                startup: startup)
        if plan.isSeek { pendingSeek = cancellation }
        defer {
            if pendingSeek === cancellation { pendingSeek = nil }
        }

        var output = Data()
        for block in first...last {
            try Task.checkCancellation()
            if progress?.cancellation === cancellation { progress?.current = block }
            let data = try await acquire(block, through: last, coalescingEnd: plan.demandEnd,
                                         cancellation: cancellation)
            try Task.checkCancellation()
            let start = model.bounds(ofBlock: block).lowerBound
            let lower = max(0, read.lowerBound - start)
            let upper = min(data.count, read.upperBound - start)
            output.append(data[(data.startIndex + lower)..<(data.startIndex + upper)])
        }
        if startup != nil { try await waitForStartup(cancellation) }
        return output
    }

    private func waitForStartup(_ cancellation: ReadCancellation) async throws {
        try Task.checkCancellation()
        guard let progress, progress.cancellation === cancellation,
              let startup = progress.startup, !startup.stopped, startup.deadline > now(),
              !startupReady(startup) else { return }
        await withCheckedContinuation { continuation in
            let timer = Task {
                let remaining = startup.deadline - now()
                if remaining > .zero { try? await sleep(remaining) }
                guard startupWait?.cancellation === cancellation, !Task.isCancelled else { return }
                stopStartup()
            }
            startupWait = StartupWait(cancellation: cancellation, continuation: continuation, timer: timer)
        }
        try Task.checkCancellation()
    }

    private func startupReady(_ startup: Startup) -> Bool {
        let verified = startup.blocks.prefix { cache[$0] != nil && !flights.contains($0) }.count
        guard let progress else { return false }
        let elapsed = progress.plan.startupLimit - (startup.deadline - now())
        return RangeModel.startupReady(verified: verified, target: startup.blocks.count, elapsed: elapsed)
    }

    private func stopStartup() {
        progress?.startup?.stopped = true
        resumeStartup()
    }

    private func resumeStartup() {
        guard let waiting = startupWait else { return }
        startupWait = nil
        waiting.timer.cancel()
        waiting.continuation.resume()
    }

    private func acquire(_ block: Int, through last: Int, coalescingEnd: Int,
                         cancellation: ReadCancellation) async throws -> Data {
        let bounds = model.bounds(ofBlock: block)
        if let data = cache[block], block == last || !flights.contains(block) {
            touch(block)
            trace(.cacheHit(bounds.lowerBound, data.count, cacheBytes))
            schedule()
            return data
        }
        return try await withCheckedThrowingContinuation { continuation in
            guard !cancellation.isCanceled else {
                continuation.resume(throwing: CancellationError())
                return
            }
            if waiters[block] != nil || flights.contains(block) {
                trace(.joined(bounds.lowerBound, bounds.count))
            } else {
                enqueue(block)
            }
            waiters[block, default: [:]][cancellation.id] = Waiter(lastBlock: last, coalescingEnd: coalescingEnd,
                                                                  cancellation: cancellation,
                                                                  continuation: continuation)
            waitingBlocks[cancellation.id] = block
            schedule()
        }
    }

    private func detach(_ cancellation: ReadCancellation) {
        if progress?.cancellation === cancellation {
            if access == .movie { model.resetProxyMotion() }
            progress = nil
        }
        if pendingSeek === cancellation { pendingSeek = nil }
        if startupWait?.cancellation === cancellation { resumeStartup() }
        guard let block = waitingBlocks[cancellation.id] else { return }
        removeCanceledWaiters(for: block)
        schedule()
    }

    private func removeCanceledWaiters(for block: Int) {
        guard let pending = waiters[block] else { return }
        for (id, waiter) in pending where waiter.cancellation.isCanceled {
            waiters[block]?.removeValue(forKey: id)
            waitingBlocks.removeValue(forKey: id)
            waiter.continuation.resume(throwing: CancellationError())
        }
        if waiters[block]?.isEmpty == true {
            waiters.removeValue(forKey: block)
            if let ticket = tickets.removeValue(forKey: block) {
                demands.removeValue(forKey: ticket)
            }
        }
    }

    private func enqueue(_ block: Int) {
        if demands.isEmpty { firstTicket = nextTicket }
        demands[nextTicket] = block
        tickets[block] = nextTicket
        nextTicket &+= 1
    }

    private func schedule() {
        while flights.count < RangeModel.requestLimit, !demands.isEmpty {
            if dispatchSeek() { continue }
            let block = demands.removeValue(forKey: firstTicket)
            firstTicket &+= 1
            guard let block else { continue }
            tickets.removeValue(forKey: block)
            removeCanceledWaiters(for: block)
            if startDemand(block) { fifoDispatchOwed = false }
        }
        if demands.isEmpty { fifoDispatchOwed = false }
        let window = lookahead
        failedSpeculation = failedSpeculation.filter { window.contains($0) }
        for block in window {
            guard flights.count < RangeModel.requestLimit - 1 else { break }
            if let progress, let gopLast = progress.plan.indexedPairEnd,
               block == window.upperBound - 1, block == progress.blocks.upperBound + 2, block < gopLast,
               cache[block - 1] != nil || flights.contains(block - 1) { break }
            if model.deferForPair(block: block, window: window, demandEnd: progress?.plan.windowEnd ?? block,
                                  active: flights.count, access: access, available: available) { break }
            if available(block) { start(block, through: window.upperBound - 1, speculative: true) }
        }
    }

    private func dispatchSeek() -> Bool {
        guard !fifoDispatchOwed, demands.count > 1, let seek = pendingSeek,
              let block = waitingBlocks[seek.id], let ticket = tickets[block],
              ticket != firstTicket else { return false }
        removeCanceledWaiters(for: block)
        guard waiters[block]?[seek.id] != nil else { return false }
        demands.removeValue(forKey: ticket)
        tickets.removeValue(forKey: block)
        fifoDispatchOwed = startDemand(block)
        return fifoDispatchOwed
    }

    private func startDemand(_ block: Int) -> Bool {
        guard let pending = waiters[block] else { return false }
        if let seek = pendingSeek, pending[seek.id] != nil { pendingSeek = nil }
        let through = pending.values.lazy.map(\.coalescingEnd).max() ?? block
        start(block, through: through)
        return true
    }

    private var lookahead: Range<Int> {
        guard let progress, !progress.cancellation.isCanceled else { return 0..<0 }
        if let hint = progress.plan.scrubHint {
            guard now() < hint.deadline, openReaders <= 1, activeReads <= 1,
                  progress.current == progress.blocks.upperBound, !progress.blocks.contains(hint.block) else { return 0..<0 }
            return hint.block..<(hint.block + 1)
        }
        let window = model.lookahead(after: progress.current, through: progress.plan.windowEnd,
                                     demandEnd: progress.blocks.upperBound, access: access,
                                     indexedSeekEnd: progress.plan.indexedSeekEnd)
        let planned = progress.blocks.lowerBound...progress.plan.windowEnd
        let seeking = (progress.plan.isSeek || progress.plan.indexedSeekEnd != nil)
            && flights.contains { !planned.contains($0) }
        let stoppedStartup = progress.startup.map { $0.stopped || $0.deadline <= now() } ?? false
        guard seeking || stoppedStartup else { return window }
        return window.lowerBound..<min(window.upperBound, progress.blocks.upperBound + 1)
    }

    private func available(_ block: Int) -> Bool {
        cache[block] == nil && !flights.contains(block) && tickets[block] == nil
            && !failedSpeculation.contains(block)
    }

    private func start(_ first: Int, through: Int, speculative: Bool = false) {
        let capacity = RangeModel.requestLimit - flights.count - (speculative ? 1 : 0)
        let candidates = model.candidates(start: first, through: through,
                                         capacity: access == .movie ? capacity : 1)
        var end = first + 1
        while end < candidates.upperBound && available(end) { end += 1 }
        let group = first..<end
        let bounds = model.bounds(ofBlock: first).lowerBound..<model.bounds(ofBlock: end - 1).upperBound
        flights.formUnion(group)
        let started = now()
        trace(.fetch(bounds.lowerBound, bounds.count, flights.count))
        Task(priority: .userInitiated) {
            do {
                let data = try await transfer(bounds, group: group)
                guard data.count == bounds.count else { throw LabRangeError.invalidLength }
                self.model.recordFetch(bytes: data.count, elapsed: now() - started)
                for block in group {
                    if let verified = cache[block] {
                        flights.remove(block)
                        resolve(block, result: .success(verified))
                        continue
                    }
                    let span = model.bounds(ofBlock: block)
                    let offset = data.startIndex + (span.lowerBound - bounds.lowerBound)
                    let part = group.count == 1 ? data : data.subdata(in: offset..<(offset + span.count))
                    finish(block, result: .success(part))
                }
            } catch {
                trace(.failed(bounds.lowerBound, bounds.count))
                if let startup = progress?.startup, startup.blocks.overlaps(group) { stopStartup() }
                for block in group {
                    finish(block, result: .failure(error))
                }
            }
            if startupWait != nil, let startup = progress?.startup, startupReady(startup) { resumeStartup() }
            schedule()
            signalIdle()
        }
    }

    private func transfer(_ bounds: Range<Int>, group: Range<Int>) async throws -> Data {
        guard group.count > 1 else { return try await fetch(bounds) { _ in } }
        let (prefixes, channel) = AsyncStream.makeStream(of: Data.self, bufferingPolicy: .bufferingOldest(1))
        let delivery = Task {
            for await data in prefixes {
                guard data.count == RangeModel.blockSize else { return }
                let first = group.lowerBound
                if waiters[first] != nil || retain(first) {
                    store(data, block: first, offset: bounds.lowerBound)
                    resolve(first, result: .success(data), prefixOnly: true)
                }
                return
            }
        }
        let result: Result<Data, Error>
        do {
            result = .success(try await fetch(bounds) { data in channel.yield(data) })
        } catch {
            result = .failure(error)
        }
        channel.finish()
        await delivery.value
        return try result.get()
    }

    private func retain(_ block: Int) -> Bool {
        guard let progress, !progress.cancellation.isCanceled else { return false }
        if access == .movie {
            return block <= progress.current + RangeModel.maximumMovieLead
                && block > progress.current - RangeModel.maximumLookahead * 2
        }
        return lookahead.contains(block)
    }

    private func finish(_ block: Int, result: Result<Data, Error>) {
        flights.remove(block)
        let bounds = model.bounds(ofBlock: block)
        switch result {
        case .success(let data):
            if waiters[block] != nil || retain(block) {
                store(data, block: block, offset: bounds.lowerBound)
            }
        case .failure:
            if cache[block] == nil && lookahead.contains(block) { failedSpeculation.insert(block) }
            if let current = progress, current.current == block,
               waiters[block]?[current.cancellation.id] != nil {
                if access == .movie { model.resetProxyMotion() }
                progress = nil
            }
        }
        resolve(block, result: result)
    }

    private func resolve(_ block: Int, result: Result<Data, Error>, prefixOnly: Bool = false) {
        if let completed = waiters.removeValue(forKey: block) {
            for (id, waiter) in completed {
                if prefixOnly && waiter.lastBlock > block && !waiter.cancellation.isCanceled {
                    waiters[block, default: [:]][id] = waiter
                    continue
                }
                waitingBlocks.removeValue(forKey: id)
                if waiter.cancellation.isCanceled {
                    waiter.continuation.resume(throwing: CancellationError())
                } else {
                    waiter.continuation.resume(with: result)
                }
            }
        }
    }

    private func store(_ data: Data, block: Int, offset: Int) {
        while cacheBytes + data.count > RangeModel.cacheLimit {
            guard let victim = lru.firstIndex(where: { !flights.contains($0) }) else { return }
            let oldest = lru.remove(at: victim)
            cacheBytes -= cache.removeValue(forKey: oldest)?.count ?? 0
        }
        cache[block] = data
        cacheBytes += data.count
        touch(block)
        trace(.stored(offset, data.count, cacheBytes))
    }

    private func touch(_ block: Int) {
        lru.removeAll { $0 == block }
        lru.append(block)
    }
}
