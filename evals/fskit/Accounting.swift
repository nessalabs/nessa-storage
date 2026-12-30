import Foundation

final class Accounting: @unchecked Sendable {
    private let lock = NSLock()
    private var largest = 0
    private var calls = 0
    private var received = 0
    private var dispatched = 0
    private var scheduled = 0
    private var cachePeak = 0

    func fetched(_ span: Range<Int>) {
        lock.withLock {
            calls += 1
            largest = max(largest, span.count)
            received += span.count
        }
    }

    func record(_ event: LabSource.Trace) {
        lock.withLock {
            switch event {
            case .fetch(_, let count, _):
                dispatched += 1
                scheduled += count
            case .stored(_, _, let bytes):
                cachePeak = max(cachePeak, bytes)
            default:
                break
            }
        }
    }

    func totals() throws -> [String: Int] {
        try lock.withLock {
            guard calls == dispatched, received == scheduled,
                  cachePeak <= min(RangeModel.cacheLimit, received),
                  largest <= RangeModel.maximumGroup * RangeModel.blockSize else {
                throw LabRangeError.invalidLength
            }
            return ["fetched_B": received, "range_GETs": calls, "cache_peak_B": cachePeak]
        }
    }
}
