import Foundation

private struct Capture: Decodable {
    struct Trial: Decodable {
        let reads: [[Int]]
    }
    let size_B: Int
    let trials: [String: Trial]
}

private func payload(_ span: Range<Int>) -> Data {
    let first = span.lowerBound / 8
    let words = (span.upperBound + 7) / 8 - first
    var result = Data(count: words * 8)
    result.withUnsafeMutableBytes { (buffer: UnsafeMutableRawBufferPointer) in
        for i in 0..<words {
            let value = UInt64(first + i) &* 0x9e3779b97f4a7c15
            buffer.storeBytes(of: value.littleEndian, toByteOffset: 8 * i, as: UInt64.self)
        }
    }
    let start = span.lowerBound % 8
    return result.subdata(in: start..<(start + span.count))
}

@main
private enum TraceReplay {
    static func main() async throws {
        let reference = payload(0..<4096)
        for offset in [1, 1 << 28] {
            guard reference != payload(offset..<(offset + reference.count)) else {
                throw LabRangeError.invalidResponse
            }
        }
        let input = try Data(contentsOf: URL(fileURLWithPath: "capture.json"))
        let fixture = try JSONDecoder().decode(Capture.self, from: input)
        var samples: [String: [String: Int]] = [:]
        for name in ["verified", "verified2", "qt", "ql", "blender"] {
            guard let reads = fixture.trials[name]?.reads, !reads.isEmpty else {
                throw LabRangeError.invalidCatalog
            }
            let accounting = Accounting()
            let source = LabSource(size: fixture.size_B, access: .movie, fetch: { range in
                accounting.fetched(range)
                return payload(range)
            },
               trace: { accounting.record($0) }, now: { .zero })
            var requested = 0
            for request in reads {
                guard request.count == 2, request[0] >= 0, request[1] > 0,
                      request[0] <= fixture.size_B - request[1] else {
                    throw LabRangeError.invalidRead
                }
                let bytes = try await source.read(offset: request[0], length: request[1])
                await source.waitForIdle()
                guard bytes == payload(request[0]..<(request[0] + request[1])) else {
                    throw LabRangeError.invalidResponse
                }
                requested += request[1]
            }
            var result = try accounting.totals()
            result["reads"] = reads.count
            result["requested_B"] = requested
            samples[name] = result
        }
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        print(String(decoding: try encoder.encode(samples), as: UTF8.self))
    }
}
