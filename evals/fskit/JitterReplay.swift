import Foundation

private struct Pause: Decodable {
    let offset_B: Int
    let milliseconds: Int
}

private struct Profile: Decodable {
    let in_body: Bool
    let pauses: [Pause]
}

private struct ReplayFailure: Error, CustomStringConvertible {
    let description: String
}

private func require(_ condition: Bool, _ message: String) throws {
    guard condition else { throw ReplayFailure(description: message) }
}

private let mib = 1024 * 1024
private let assetBytes = 256 * mib + 77
private let fps = 24
private let microseconds = 1_000_000

private struct Frame {
    let time: Int
    let bytes: Range<Int>
}

private struct Replay {
    struct Transfer {
        let blocks: Range<Int>
        let bytes: Range<Int>
        let start: Int
        let end: Int
    }

    struct Demand {
        let frame: Frame
        let blocks: ClosedRange<Int>
        let plan: RangeModel.Plan
    }

    let access: RangeModel.Access
    let fast: Bool
    let profile: Profile
    let predict: Bool
    var model = RangeModel(size: assetBytes)
    var now = 0
    var cache: [Int] = []
    var cachedBytes = 0
    var flights: [Transfer] = []
    var pending: [Demand] = []
    var latest: Demand?
    var claimed: Set<Int> = []
    var held: [Int: Transfer] = [:]
    var peakCachedBytes = 0
    var peakActiveBlocks = 0
    var peakPayloadBytes = 0
    var fetchedBytes = 0
    var duplicateBytes = 0
    var fetchedBlocks: Set<Int> = []
    var transfers = 0
    var ready: [Int: Int] = [:]
    var warmLead: [Int] = []

    private func isFlying(_ block: Int) -> Bool {
        flights.contains { $0.blocks.contains(block) }
    }

    private func missing(_ demand: Demand) -> Int? {
        demand.blocks.first { !cache.contains($0) }
    }

    mutating func read(_ frame: Frame) throws -> RangeModel.Plan {
        try advance(to: frame.time)
        let read = try model.bounds(offset: frame.bytes.lowerBound, length: frame.bytes.count)
        try require(read == frame.bytes && !read.isEmpty, "invalid timed read")
        let first = model.block(containing: read.lowerBound)
        let last = model.block(containing: read.upperBound - 1)
        let nextUncached = first > 0 && cache.contains(first - 1) && !cache.contains(first)
        let plan = model.plan(for: read, access: access, nextUncached: nextUncached)
        model.observe(read, at: .microseconds(now), access: access)
        let demand = Demand(frame: frame, blocks: first...last, plan: plan)
        latest = demand
        pending.append(demand)
        resolveReads()
        try dispatch()
        if read.lowerBound >= 2 * mib && read.lowerBound < 6 * mib {
            warmLead.append(model.lookahead(after: last, through: last).count)
        }
        return plan
    }

    mutating func finish() throws {
        while let end = flights.map(\.end).min() {
            try advance(to: end)
        }
        try require(pending.isEmpty, "virtual dispatch stranded a read")
    }

    private mutating func advance(to time: Int) throws {
        while let end = flights.map(\.end).min(), end <= time {
            now = end
            // Transfers at the same timestamp record completions in dispatch order.
            let completed = flights.filter { $0.end == now }
            for transfer in completed {
                flights.removeAll { $0.blocks == transfer.blocks }
                model.recordFetch(bytes: transfer.bytes.count, elapsed: .microseconds(now - transfer.start))
                for block in transfer.blocks {
                    insert(block)
                }
            }
            resolveReads()
            try dispatch()
        }
        now = time
    }

    private mutating func resolveReads() {
        var waiting: [Demand] = []
        for demand in pending {
            if missing(demand) == nil {
                ready[demand.frame.time] = now
                for block in demand.blocks { touch(block) }
            } else {
                waiting.append(demand)
            }
        }
        pending = waiting
    }

    private mutating func touch(_ block: Int) {
        cache.removeAll { $0 == block }
        cache.append(block)
    }

    private mutating func insert(_ block: Int) {
        let bytes = model.bounds(ofBlock: block).count
        while cachedBytes + bytes > RangeModel.cacheLimit {
            cachedBytes -= model.bounds(ofBlock: cache.removeFirst()).count
        }
        cachedBytes += bytes
        touch(block)
        peakCachedBytes = max(peakCachedBytes, cachedBytes)
        peakPayloadBytes = max(peakPayloadBytes, cachedBytes + flights.reduce(0) { $0 + $1.bytes.count })
    }

    private var activeBlocks: Int {
        flights.reduce(0) { $0 + $1.blocks.count }
    }

    private mutating func dispatch() throws {
        for demand in pending {
            for block in demand.blocks where !cache.contains(block) && !isFlying(block) {
                guard activeBlocks < RangeModel.requestLimit else { return }
                try start(block, through: demand.plan.demandEnd, reserve: 0)
            }
        }
        guard predict, let latest else { return }
        let current = missing(latest) ?? latest.blocks.upperBound
        let window = model.lookahead(after: current, through: latest.plan.windowEnd)
        for block in window where !cache.contains(block) && !isFlying(block) {
            guard activeBlocks < RangeModel.requestLimit - 1 else { return }
            if model.deferForPair(block: block, window: window, demandEnd: latest.plan.windowEnd,
                                  active: activeBlocks, access: access,
                                  available: { !cache.contains($0) && !isFlying($0) }) { break }
            try start(block, through: window.upperBound - 1, reserve: 1)
        }
    }

    private mutating func start(_ first: Int, through last: Int, reserve: Int) throws {
        let capacity = RangeModel.requestLimit - activeBlocks - reserve
        let candidates = model.candidates(start: first, through: last, capacity: access == .movie ? capacity : 1)
        let blocks = candidates.prefix { !cache.contains($0) && !isFlying($0) }
        try require(!blocks.isEmpty && blocks.count <= capacity && blocks.count <= RangeModel.maximumGroup,
                    "model returned an invalid transfer group")
        let bytes = model.bounds(ofBlock: first).lowerBound..<model.bounds(ofBlock: blocks.upperBound - 1).upperBound
        var elapsed = fast ? 24_000 + 3_000 * blocks.count : 350_000 + 50_000 * blocks.count
        var pauses: [Int] = []
        for pause in profile.pauses where bytes.contains(pause.offset_B) {
            if !profile.in_body || claimed.insert(pause.offset_B).inserted {
                elapsed += pause.milliseconds * 1_000
                pauses.append(pause.offset_B)
            }
        }
        let transfer = Transfer(blocks: blocks, bytes: bytes, start: now, end: now + elapsed)
        for offset in pauses where held[offset] == nil {
            held[offset] = transfer
        }
        for block in blocks where !fetchedBlocks.insert(block).inserted {
            duplicateBytes += model.bounds(ofBlock: block).count
        }
        fetchedBytes += bytes.count
        transfers += 1
        flights.append(transfer)
        peakActiveBlocks = max(peakActiveBlocks, activeBlocks)
        peakPayloadBytes = max(peakPayloadBytes, cachedBytes + flights.reduce(0) { $0 + $1.bytes.count })
    }
}

private func frames(rate: Int, through end: Int) -> [Frame] {
    var result: [Frame] = []
    var index = 0
    while index * rate / fps < end {
        let lower = index * rate / fps
        let upper = min((index + 1) * rate / fps, end)
        result.append(Frame(time: index * microseconds / fps, bytes: lower..<upper))
        index += 1
    }
    return result
}

private func median(_ values: [Int]) -> Int {
    values.sorted()[values.count / 2]
}

private func milliseconds(_ microseconds: Int) -> Int {
    Int((Double(microseconds) / 1_000).rounded())
}

private struct Summary: Encodable {
    struct Hold: Encodable {
        let offset_B: Int
        let dispatch_lead_ms: Int
        let completion_slack_ms: Int
    }

    let frames: Int
    let first_frame_ms: Int
    let first_on_time_second_ms: Int?
    let late_frames_after_first_second: Int
    let max_late_ms_after_first_second: Int
    let minimum_playout_offset_ms: Int
    let late_with_1s_offset: Int
    let warm_planned_lead_blocks: Int
    let demand_only_late_frames_after_first_second: Int?
    let holds: [Hold]
    let completed_cache_peak_B: Int
    let active_blocks_peak: Int
    let cache_plus_active_payload_peak_B: Int
    let requests: Int
    let egress_B: Int
    let overfetch_B: Int
}

private func stream(rate: Int, fast: Bool, profile: Profile, predict: Bool = true,
                    demandOnlyLate: Int? = nil) throws -> Summary {
    let end = 242 * mib
    let timeline = frames(rate: rate, through: end)
    var replay = Replay(access: .movie, fast: fast, profile: profile, predict: predict)
    for frame in timeline {
        _ = try replay.read(frame)
    }
    try replay.finish()
    try require(replay.ready.count == timeline.count, "replay did not complete every frame")
    try require(replay.duplicateBytes == 0, "a forward-only stream refetched completed bytes")
    let overfetch = replay.fetchedBytes - end
    try require(overfetch >= 0 && overfetch <= RangeModel.maximumMovieLead * RangeModel.blockSize,
                "forward playback egress exceeded requested bytes and the final window")
    try require(replay.peakCachedBytes <= RangeModel.cacheLimit && replay.peakActiveBlocks <= RangeModel.requestLimit,
                "replay exceeded the cache or reservation limit")
    try require(replay.peakPayloadBytes <= RangeModel.cacheLimit + RangeModel.requestLimit * RangeModel.blockSize,
                "replay exceeded its aggregate logical payload limit")

    let delays = timeline.map { (replay.ready[$0.time] ?? $0.time) - $0.time }
    let afterStartup = delays.dropFirst(fps)
    let offset = (max(0, delays.max() ?? 0) + 999) / 1000
    try require(delays.allSatisfy { $0 <= offset * 1000 }
                && (offset == 0 || delays.contains { $0 > (offset - 1) * 1000 }),
                "playout bound is insufficient or not minimal")
    var consecutive = 0
    var firstSecond: Int?
    for (i, delay) in delays.enumerated() {
        consecutive = delay == 0 ? consecutive + 1 : 0
        if consecutive == fps {
            firstSecond = timeline[i - fps + 1].time
            break
        }
    }
    try require(!predict || firstSecond != nil, "no full second of on-time frames")
    let holds = try profile.pauses.map { pause in
        guard let transfer = replay.held[pause.offset_B],
              let first = timeline.first(where: { $0.bytes.overlaps(transfer.bytes) }) else {
            throw ReplayFailure(description: "profile pause was never exercised")
        }
        return Summary.Hold(offset_B: pause.offset_B,
                            dispatch_lead_ms: milliseconds(first.time - transfer.start),
                            completion_slack_ms: milliseconds(first.time - transfer.end))
    }
    return Summary(frames: timeline.count, first_frame_ms: milliseconds(delays[0]),
                   first_on_time_second_ms: firstSecond.map(milliseconds),
                   late_frames_after_first_second: afterStartup.count { $0 > 0 },
                   max_late_ms_after_first_second: milliseconds(afterStartup.max() ?? 0),
                   minimum_playout_offset_ms: offset, late_with_1s_offset: delays.count { $0 > 1_000_000 },
                   warm_planned_lead_blocks: median(replay.warmLead),
                   demand_only_late_frames_after_first_second: demandOnlyLate, holds: holds,
                   completed_cache_peak_B: replay.peakCachedBytes, active_blocks_peak: replay.peakActiveBlocks,
                   cache_plus_active_payload_peak_B: replay.peakPayloadBytes, requests: replay.transfers,
                   egress_B: replay.fetchedBytes, overfetch_B: overfetch)
}

private func edges(profile: Profile) throws -> [String: Int] {
    let blockSize = RangeModel.blockSize
    var movie = Replay(access: .movie, fast: false, profile: profile, predict: true)
    let timeline = frames(rate: 4 * mib, through: 7 * mib)
    guard let initial = timeline.first else { throw ReplayFailure(description: "missing opening frame") }
    let opening = try movie.read(initial)
    try require(opening.demandEnd == RangeModel.maximumGroup - 1
                && movie.flights.count == 1 && movie.flights.first?.blocks.count == RangeModel.maximumGroup,
                "opening no longer coalesces the bounded demand group")
    for frame in timeline.dropFirst() {
        _ = try movie.read(frame)
    }
    guard let last = timeline.last else { throw ReplayFailure(description: "missing warm frame") }
    let current = movie.model.block(containing: last.bytes.upperBound - 1)
    let warm = movie.model.lookahead(after: current, through: current)
    let probeTime = last.time + 5_000
    let probe = (last.bytes.upperBound - 12)..<last.bytes.upperBound
    var model = movie.model
    _ = model.plan(for: probe, access: .movie, nextUncached: false)
    model.observe(probe, at: .microseconds(probeTime), access: .movie)
    try require(!warm.isEmpty && model.lookahead(after: current, through: current) == warm,
                "a contained probe changed the warmed prediction")
    movie.model = model
    let distant = current + 2 * RangeModel.maximumMovieLead + 1
    let seekTime = probeTime + 1_000
    try require(!movie.flights.isEmpty, "seek fixture did not overlap earlier transfers")
    let seek = try movie.read(Frame(time: seekTime, bytes: distant * blockSize..<(distant * blockSize + 1)))
    try require(seek.isSeek && seek.demandEnd == distant && seek.windowEnd == distant
                && movie.model.lookahead(after: distant, through: distant).isEmpty,
                "distant seek carried over the old prediction")
    guard let seekTransfer = movie.flights.first(where: { $0.blocks.contains(distant) }) else {
        throw ReplayFailure(description: "seek did not get a demand reservation")
    }
    try require(seekTransfer.start == seekTime, "seek waited for speculation")
    try movie.finish()

    var sparse = Replay(access: .general, fast: true, profile: profile, predict: true)
    let offsets = [0, blockSize * 27 + 11, blockSize * 3, assetBytes - 1, blockSize * 143]
    for (i, offset) in offsets.enumerated() {
        let plan = try sparse.read(Frame(time: i * microseconds, bytes: offset..<(offset + 1)))
        let block = sparse.model.block(containing: offset)
        try require(plan.windowEnd == block && sparse.model.lookahead(after: block, through: block).isEmpty,
                    "a sparse general read started speculation")
    }
    try sparse.finish()
    let sparseBytes = offsets.reduce(0) { sum, offset in
        sum + sparse.model.bounds(ofBlock: sparse.model.block(containing: offset)).count
    }
    try require(sparse.transfers == offsets.count && sparse.fetchedBytes == sparseBytes,
                "sparse general playback fetched outside the demand blocks")
    return ["opening_blocks": opening.demandEnd + 1, "probe_lead_blocks": warm.count,
            "seek_lead_blocks": 0, "seek_fetch_ms": milliseconds(seekTransfer.end - seekTime),
            "sparse_requests": sparse.transfers, "sparse_egress_B": sparse.fetchedBytes]
}

private struct Report: Encodable {
    let fps: Int
    let rates_Bps: [Int]
    let streams: [String: [String: Summary]]
    let edges: [String: Int]
}

@main
private enum JitterReplay {
    static func main() {
        do {
            let profiles = try JSONDecoder().decode([String: Profile].self,
                                                   from: FileHandle.standardInput.readDataToEndOfFile())
            try require(Set(profiles.keys) == ["short", "long", "burst"], "expected short, long and burst profiles")
            for (name, profile) in profiles {
                let offsets = profile.pauses.map(\.offset_B)
                try require(!profile.pauses.isEmpty && offsets == Array(Set(offsets)).sorted()
                            && offsets.allSatisfy { $0 >= 0 && $0 < 242 * mib }
                            && profile.pauses.allSatisfy { (1...60_000).contains($0.milliseconds) },
                            "invalid \(name) profile")
            }
            let clean = Profile(in_body: false, pauses: [])
            let rates = [2 * mib, 4 * mib]
            var streams: [String: [String: Summary]] = [:]
            for rate in rates {
                let fast = try stream(rate: rate, fast: true, profile: clean)
                let slow = try stream(rate: rate, fast: false, profile: clean)
                try require(fast.first_frame_ms < slow.first_frame_ms
                            && fast.warm_planned_lead_blocks < slow.warm_planned_lead_blocks,
                            "fast service did not have a shorter startup and warm prediction")
                var links = ["fast": fast, "slow": slow]
                for (name, profile) in profiles {
                    let demandOnly = try stream(rate: rate, fast: false, profile: profile, predict: false)
                    let paced = try stream(rate: rate, fast: false, profile: profile,
                                           demandOnlyLate: demandOnly.late_frames_after_first_second)
                    try require(paced.late_frames_after_first_second < demandOnly.late_frames_after_first_second,
                                "\(name) prediction did not reduce late frames at \(rate) B/s")
                    if rate == rates.first {
                        try require(paced.late_frames_after_first_second == 0
                                    && paced.holds.allSatisfy { $0.completion_slack_ms >= 0 },
                                    "\(name) missed steady deadlines at \(rate) B/s")
                    }
                    links[name] = paced
                }
                streams[String(rate)] = links
            }
            let report = Report(fps: fps, rates_Bps: rates, streams: streams, edges: try edges(profile: clean))
            let encoder = JSONEncoder()
            encoder.outputFormatting = [.sortedKeys]
            print(String(decoding: try encoder.encode(report), as: UTF8.self))
        } catch {
            FileHandle.standardError.write(Data("jitter replay failed: \(error)\n".utf8))
            exit(1)
        }
    }
}
