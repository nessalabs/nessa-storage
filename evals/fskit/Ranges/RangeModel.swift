enum LabRangeError: Error, Equatable {
    case invalidRead
    case invalidCatalog
    case invalidResponse
    case invalidContentRange
    case invalidLength
    case versionMismatch
    case httpStatus(Int)
    case transport(Int)
}

struct KeyframeIndex: Sendable {
    private let size: Int
    private let offsets: [Int]

    init?(size: Int, offsets: [Int], frames: [Int], frameCount: Int?) {
        guard size > 0, !offsets.isEmpty, offsets.count <= size,
              offsets.count == frames.count, frames.first == 0, let finalFrame = frames.last,
              frameCount.map({ frames.count <= $0 && finalFrame < $0 }) ?? true else { return nil }
        var priorOffset = -1
        var priorFrame = -1
        for (offset, frame) in zip(offsets, frames) {
            guard offset > priorOffset, offset < size, frame > priorFrame else { return nil }
            priorOffset = offset
            priorFrame = frame
        }
        self.size = size
        self.offsets = offsets
    }

    func gopEnd(for read: Range<Int>, alignedDemand: Range<Int>? = nil) -> Int? {
        let exact = firstIndex(atOrAfter: read.lowerBound)
        if exact < offsets.count, offsets[exact] < read.upperBound {
            return end(after: exact)
        }
        guard let alignedDemand else { return nil }
        let aligned = firstIndex(atOrAfter: alignedDemand.lowerBound)
        guard aligned < offsets.count, offsets[aligned] < alignedDemand.upperBound else { return nil }
        return end(after: aligned)
    }

    private func firstIndex(atOrAfter offset: Int) -> Int {
        var lower = 0
        var upper = offsets.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if offsets[middle] < offset {
                lower = middle + 1
            } else {
                upper = middle
            }
        }
        return lower
    }

    private func end(after index: Int) -> Int {
        index + 1 < offsets.count ? offsets[index + 1] : size
    }
}

struct RangeModel {
    enum Access {
        case general
        case movie
    }

    static let maximumGroup = 2

    enum ProxyPolicy: String {
        case opening, seek, playback, scrubForward, scrubReverse, shared
    }

    struct ScrubHint {
        let block: Int
        let deadline: Duration
        let policy: ProxyPolicy
    }

    private struct ProxyMotion {
        var anchor: Range<Int>
        var anchorTime: Duration
        var frontier: Range<Int>
        var direction: Int?
        var extensions = 0
        var hint: ScrubHint?

        var playing: Bool {
            extensions == 2 && (direction == nil || frontier.upperBound - anchor.upperBound >= blockSize / 8)
        }
    }

    struct Plan {
        let demandEnd: Int
        let windowEnd: Int
        var isSeek = false
        var indexedSeekEnd: Int?
        var indexedPairEnd: Int?
        var scrubHint: ScrubHint?
        var proxyPolicy: ProxyPolicy?
        var startupBlocks = 0
        var startupLimit: Duration = .zero
    }

    static func startupReady(verified: Int, target: Int, elapsed: Duration) -> Bool {
        if verified >= target { return true }
        return verified >= requestLimit && elapsed >= .zero && elapsed <= .milliseconds(750)
    }

    func deferForPair(block: Int, window: Range<Int>, demandEnd: Int, active: Int,
                      access: Access, available: (Int) -> Bool) -> Bool {
        guard access == .movie && block > demandEnd else { return false }
        if window.count >= Self.maximumGroup * 2 && block == window.upperBound - 1 { return true }
        let closeGap = movieRate != nil && block - window.lowerBound < Self.maximumMovieLead / 2
        return !closeGap && active == Self.requestLimit - 2 && block + 1 < window.upperBound
            && available(block) && available(block + 1)
    }

    private var opening = false
    private var openingTime: Duration?
    private let playback: Bool
    private let proxyLead: Int?
    private let keyframes: KeyframeIndex?
    let usesIndexedProxy: Bool
    private var motion: ProxyMotion?
    private var latestProxyDemandEnd: Int?
    private static let scrubInterval: Duration = .milliseconds(450)
    private static let scrubDistance = 2 * blockSize

    init(size: Int, playback: Bool = false, proxyDurationSeconds: Double? = nil,
         keyframes: KeyframeIndex? = nil, indexedProxy: Bool = false) {
        self.init(size: size, playback: playback, proxyLead: playback
                  ? Self.proxyLead(size: size, durationSeconds: proxyDurationSeconds) : nil, keyframes: keyframes,
                  indexedProxy: indexedProxy && playback && keyframes != nil)
    }

    private init(size: Int, playback: Bool, proxyLead: Int?, keyframes: KeyframeIndex?, indexedProxy: Bool) {
        self.size = size
        self.playback = playback
        self.proxyLead = proxyLead
        self.keyframes = keyframes
        usesIndexedProxy = indexedProxy
    }

    private static func proxyLead(size: Int, durationSeconds: Double?) -> Int? {
        guard size > 0, let durationSeconds, durationSeconds.isFinite, durationSeconds >= 2 else { return nil }
        let pairsPerSecond = Double(size) / Double(blockSize * maximumGroup) / durationSeconds
        guard pairsPerSecond <= 0.5 else { return nil }
        let pairs = Int((3 * pairsPerSecond).rounded(.up))
        return min(maximumMovieLead, max(1, pairs) * maximumGroup)
    }

    mutating func endStream() {
        self = RangeModel(size: size, playback: playback, proxyLead: proxyLead, keyframes: keyframes,
                          indexedProxy: usesIndexedProxy)
    }

    mutating func plan(for read: Range<Int>, access: Access, nextUncached: Bool, at time: Duration? = nil,
                       firstCached: Bool = false, singleReader: Bool = true) -> Plan {
        let last = block(containing: read.upperBound - 1)
        if access == .movie, usesIndexedProxy, let time {
            let first = block(containing: read.lowerBound)
            let startsAtOpening = latestProxyDemandEnd == nil && read.lowerBound == 0
            let seek = latestProxyDemandEnd.map { abs(first - $0) > Self.maximumMovieLead } ?? false
            latestProxyDemandEnd = last
            guard singleReader else {
                resetProxyMotion()
                return Plan(demandEnd: last, windowEnd: last, isSeek: seek, indexedSeekEnd: last,
                            proxyPolicy: .shared)
            }
            if startsAtOpening { opening = last < Self.maximumGroup }
            let atEdge = nextUncached && first == Self.maximumGroup
            let openingEdge = finishOpening(from: first, through: last, atEdge: atEdge, policy: .opening)
            let plan = planIndexedProxy(for: read, last: last, at: time, firstCached: firstCached, seek: seek)
            return openingEdge ?? plan
        }
        if access == .movie {
            if previous == nil && read.lowerBound == 0 {
                opening = last < Self.maximumGroup
                openingTime = time
                let end = max(last, Self.maximumGroup - 1)
                return Plan(demandEnd: end, windowEnd: end)
            }
            let first = block(containing: read.lowerBound)
            let growsHeader = read.lowerBound == 0 && previous?.read.lowerBound == 0
                && read.count > (previous?.read.count ?? read.count)
            let atEdge = nextUncached && first == Self.maximumGroup
            if opening, playback, proxyLead == nil, growsHeader || atEdge, read.count >= Self.blockSize / 8,
               size / Self.blockSize > Self.maximumMovieLead * 2,
               let elapsed = completionTime ?? openingTime.flatMap({ origin in time.map { seconds($0 - origin) } }),
               elapsed >= 0.18 {
                opening = false
                let blocks = elapsed >= 0.6 ? Self.maximumMovieLead : 12
                let limit: Duration
                if elapsed >= 1.5 {
                    limit = .seconds(20)
                } else {
                    limit = elapsed >= 0.6 ? .seconds(5) : .seconds(3)
                }
                return Plan(demandEnd: last, windowEnd: max(last, first + blocks - 1),
                            startupBlocks: blocks, startupLimit: limit)
            }
            if let edge = finishOpening(from: first, through: last, atEdge: atEdge) { return edge }
        }
        let seek = access == .movie && previous.map {
            let prior = block(containing: $0.read.upperBound - 1)
            return abs(block(containing: read.lowerBound) - prior) > Self.maximumMovieLead
        } == true
        if access == .movie, playback, keyframes != nil, let previous,
           read.lowerBound > previous.read.upperBound || read.upperBound <= previous.read.lowerBound {
            return indexedSeek(for: read, last: last, seek: seek, firstCached: firstCached)
        }
        if access == .movie, let indexedGop, let previous {
            let continues = read.lowerBound >= previous.read.lowerBound && read.upperBound >= previous.read.upperBound
            if continues, read.upperBound <= indexedGop.end {
                let gopLast = block(containing: indexedGop.end - 1)
                let end = proxyLead == nil
                    ? min(last + Self.maximumIndexedSeekLead, gopLast) : max(last, indexedGop.lookaheadEnd)
                return Plan(demandEnd: last, windowEnd: end, indexedSeekEnd: end,
                            indexedPairEnd: proxyLead == nil ? gopLast : nil)
            }
            self.indexedGop = nil
            if !continues {
                return Plan(demandEnd: last, windowEnd: last, isSeek: seek, indexedSeekEnd: last)
            }
        }
        if seek, playback, movieRate != nil, mediaProgress >= 4 * Self.blockSize,
           read.count >= Self.blockSize / 8 {
            let first = block(containing: read.lowerBound)
            let end = first + Self.requestLimit - 2
            return Plan(demandEnd: last, windowEnd: movieWindowEnd(from: first, demandEnd: last, target: end), isSeek: true)
        }
        return Plan(demandEnd: last, windowEnd: last, isSeek: seek)
    }

    private mutating func finishOpening(from first: Int, through last: Int, atEdge: Bool,
                                        policy: ProxyPolicy? = nil) -> Plan? {
        guard opening, last >= Self.maximumGroup else { return nil }
        opening = false
        guard atEdge else { return nil }
        let target = Self.maximumGroup + Self.requestLimit - 2
        return Plan(demandEnd: last, windowEnd: movieWindowEnd(from: first, demandEnd: last, target: target),
                    proxyPolicy: policy)
    }

    mutating func resetProxyMotion(preservingOpening: Bool = false) {
        guard usesIndexedProxy else { return }
        if !preservingOpening { opening = false }
        motion = nil
        indexedGop = nil
        previous = nil
        movieAnchor = nil
        resetConsumption()
    }

    private mutating func planIndexedProxy(for read: Range<Int>, last: Int, at time: Duration,
                                           firstCached: Bool, seek: Bool) -> Plan {
        let prior = motion
        if var prior {
            if time - prior.anchorTime >= Self.scrubInterval, prior.direction != nil {
                prior.direction = nil
                prior.hint = nil
                prior.extensions = 0
                motion = prior
            }
            let repeatsAnchor = !prior.playing && read == prior.anchor
            let withinFrontier = read.lowerBound >= prior.frontier.lowerBound && read.upperBound <= prior.frontier.upperBound
            if !seek, repeatsAnchor || withinFrontier {
                return proxyContinuation(last: last, at: time)
            }
            if read.lowerBound >= prior.frontier.lowerBound, read.lowerBound <= prior.frontier.upperBound,
               read.upperBound > prior.frontier.upperBound {
                prior.extensions = min(2, prior.extensions + 1)
                prior.frontier = read
                if prior.playing {
                    prior.direction = nil
                    prior.hint = nil
                    indexedGop = nil
                }
                motion = prior
                observe(read, at: time, access: .movie)
                return proxyContinuation(last: last, at: time)
            }
        }

        let direction = prior.flatMap { scrubDirection(from: $0, to: read, at: time) }
        resetProxyMotion(preservingOpening: true)
        observe(read, at: time, access: .movie)
        motion = ProxyMotion(anchor: read, anchorTime: time, frontier: read, direction: direction)
        if let prior, let direction, direction == prior.direction {
            let first = block(containing: read.lowerBound)
            let predicted = direction > 0 ? last + 1 : first - 1
            let stride = abs(read.lowerBound - prior.anchor.lowerBound)
            let edgeDistance = direction > 0 ? bounds(ofBlock: last).upperBound - read.upperBound
                : read.lowerBound - bounds(ofBlock: first).lowerBound
            if 2 * stride > edgeDistance, predicted >= 0, predicted <= block(containing: size - 1) {
                let policy: ProxyPolicy = direction > 0 ? .scrubForward : .scrubReverse
                motion?.hint = ScrubHint(block: predicted, deadline: time + Self.scrubInterval, policy: policy)
            }
            return proxyContinuation(last: last, at: time)
        }
        guard prior != nil else {
            let end = read.lowerBound == 0 ? max(last, Self.maximumGroup - 1) : last
            return Plan(demandEnd: end, windowEnd: end, isSeek: seek, indexedSeekEnd: end,
                        proxyPolicy: read.lowerBound == 0 ? .opening : .seek)
        }

        return indexedSeek(for: read, last: last, seek: seek, firstCached: firstCached, policy: .seek)
    }

    private mutating func indexedSeek(for read: Range<Int>, last: Int, seek: Bool,
                                      firstCached: Bool, policy: ProxyPolicy? = nil) -> Plan {
        let first = block(containing: read.lowerBound)
        let aligned = seek ? bounds(ofBlock: first).lowerBound..<bounds(ofBlock: last).upperBound : nil
        indexedGop = nil
        if !firstCached, let end = keyframes?.gopEnd(for: read, alignedDemand: aligned), read.upperBound <= end {
            let cap = min(last + (proxyLead == nil ? Self.maximumIndexedSeekLead : 1), block(containing: end - 1))
            indexedGop = (end, cap)
            return Plan(demandEnd: last, windowEnd: cap, isSeek: seek, indexedSeekEnd: cap,
                        indexedPairEnd: proxyLead == nil ? block(containing: end - 1) : nil, proxyPolicy: policy)
        }
        return Plan(demandEnd: last, windowEnd: last, isSeek: seek, indexedSeekEnd: last, proxyPolicy: policy)
    }

    private func scrubDirection(from prior: ProxyMotion, to read: Range<Int>, at time: Duration) -> Int? {
        guard !prior.playing, time - prior.anchorTime < Self.scrubInterval else { return nil }
        let delta = read.lowerBound - prior.anchor.lowerBound
        guard abs(delta) <= Self.scrubDistance else { return nil }
        if delta > 0, read.lowerBound >= prior.anchor.upperBound { return 1 }
        if delta < 0, read.upperBound <= prior.anchor.lowerBound { return -1 }
        return nil
    }

    private func proxyContinuation(last: Int, at time: Duration) -> Plan {
        if motion?.playing == true { return Plan(demandEnd: last, windowEnd: last, proxyPolicy: .playback) }
        let hint = motion?.hint.flatMap { time < $0.deadline ? $0 : nil }
        let cap = max(last, indexedGop?.lookaheadEnd ?? last)
        return Plan(demandEnd: last, windowEnd: cap, indexedSeekEnd: cap,
                    indexedPairEnd: proxyLead == nil ? indexedGop.map { block(containing: $0.end - 1) } : nil,
                    scrubHint: hint, proxyPolicy: hint?.policy ?? .seek)
    }

    private func movieWindowEnd(from first: Int, demandEnd: Int, target: Int) -> Int {
        let limited = proxyLead.map { min(target, first + $0) } ?? target
        return max(demandEnd, limited)
    }

    func candidates(start: Int, through last: Int, capacity: Int) -> Range<Int> {
        let end = block(containing: size - 1) + 1
        let limit = min(Self.maximumGroup, max(1, last - start + 1))
        return start..<min(end, start + min(capacity, limit))
    }

    static let blockSize = 512 * 1024
    static let cacheLimit = 20 * 1024 * 1024
    static let requestLimit = 6
    static let maximumLookahead = 5
    static let maximumMovieLead = 18
    private static let maximumIndexedSeekLead = 2

    let size: Int
    private var previous: (read: Range<Int>, time: Duration)?
    private var consumption: Double?
    private var completionTime: Double?
    private var throughput: Double?
    private var sequential = false
    private var movieAnchor: (end: Int, time: Duration)?
    private var mediaProgress = 0
    private var variation = 0.0
    private var movieRate: Double?
    private var indexedGop: (end: Int, lookaheadEnd: Int)?

    func bounds(offset: Int, length: Int) throws -> Range<Int> {
        guard offset >= 0, length >= 0 else { throw LabRangeError.invalidRead }
        let start = min(offset, size)
        return start..<(start + min(length, size - start))
    }

    func block(containing offset: Int) -> Int {
        offset / Self.blockSize
    }

    func bounds(ofBlock block: Int) -> Range<Int> {
        let start = block * Self.blockSize
        return start..<(start + min(Self.blockSize, size - start))
    }

    mutating func observe(_ read: Range<Int>, at time: Duration, access: Access = .general) {
        if access == .movie, let previous, movieRate != nil,
           read.upperBound <= previous.read.upperBound,
           read.lowerBound >= previous.read.upperBound - Self.blockSize,
           time - previous.time < .milliseconds(100) {
            return
        }
        defer { previous = (read, time) }
        guard let previous,
              read.lowerBound > previous.read.lowerBound,
              read.lowerBound <= previous.read.upperBound,
              read.upperBound > previous.read.upperBound else {
            movieAnchor = access == .movie ? (read.upperBound, time) : nil
            resetConsumption()
            return
        }
        sequential = true
        if access == .movie {
            mediaProgress = min(4 * Self.blockSize, mediaProgress + min(4 * Self.blockSize, read.upperBound - previous.read.upperBound))
        }
        if let anchor = movieAnchor, time - anchor.time >= .milliseconds(100) {
            let rate = Double(read.upperBound - anchor.end) / seconds(time - anchor.time)
            movieRate = average(movieRate, sample: rate)
            movieAnchor = (read.upperBound, time)
        }
        let elapsed = seconds(time - previous.time)
        if elapsed > 0 {
            let advanced = read.upperBound - previous.read.upperBound
            consumption = average(consumption, sample: Double(advanced) / elapsed)
        }
    }

    private mutating func resetConsumption() {
        mediaProgress = 0
        movieRate = nil
        sequential = false
        consumption = nil
    }

    mutating func recordFetch(bytes: Int, elapsed: Duration) {
        let time = seconds(elapsed)
        guard time > 0 else { return }
        if let completionTime {
            variation = average(variation, sample: abs(time - completionTime))
        }
        completionTime = average(completionTime, sample: time)
        throughput = average(throughput, sample: Double(bytes) / time)
    }

    func lookahead(after current: Int, through last: Int, demandEnd: Int? = nil, access: Access = .general,
                   indexedSeekEnd: Int? = nil) -> Range<Int> {
        let first = current + 1
        let end = block(containing: size - 1) + 1
        let ceiling = movieRate == nil && !playback ? Self.maximumLookahead : Self.maximumMovieLead
        let target = min(first + ceiling, last + 1 + predictedBlocks, end, indexedSeekEnd.map { $0 + 1 } ?? end) - 1
        guard access == .movie, proxyLead != nil else { return first..<(target + 1) }
        let limited = movieWindowEnd(from: current, demandEnd: min(demandEnd ?? current, target), target: target)
        return first..<(limited + 1)
    }

    private var predictedBlocks: Int {
        guard sequential else { return 0 }
        guard let consumption, let completionTime, let throughput else { return 1 }
        let blockSize = Double(Self.blockSize)
        if let movieRate {
            let noisy = variation >= 0.2 && variation * 3 > completionTime
            if noisy { return Self.maximumMovieLead }
            let shelter = mediaProgress >= 4 * Self.blockSize ? min(2.5, 5 * completionTime) : 0
            let secondsAhead = max(shelter, completionTime + 2 * variation)
            let lead = (movieRate * secondsAhead / blockSize).rounded(.up) + Double(Self.maximumGroup)
            return Int(min(Double(Self.maximumMovieLead), lead))
        }
        let coverage = consumption * max(completionTime, blockSize / throughput) / blockSize
        return Int(min(Double(Self.maximumLookahead), max(1, coverage.rounded(.up))))
    }

    private func seconds(_ duration: Duration) -> Double {
        let parts = duration.components
        return Double(parts.seconds) + Double(parts.attoseconds) / 1e18
    }

    private func average(_ previous: Double?, sample: Double) -> Double {
        guard let previous else { return sample }
        return previous * 0.75 + sample * 0.25
    }
}
