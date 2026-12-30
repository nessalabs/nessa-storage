import Foundation

@main
private enum Scale {
    static func main() async throws {
        let block = RangeModel.blockSize
        let reads = 128
        let length = 4096
        var samples = [[String: Int]]()
        for size in [1 << 30, 1 << 40, 1 << 50] {
            let accounting = Accounting()
            let source = LabSource(size: size, fetch: { span in
                accounting.fetched(span)
                var marker = UInt64(span.lowerBound).littleEndian
                var buffer = Data(count: span.count)
                withUnsafeBytes(of: &marker) { buffer.replaceSubrange(0..<8, with: $0) }
                return buffer
            }, trace: { accounting.record($0) }, now: { .zero })
            for i in 0..<reads {
                let position = ((i * 73) % reads) * (size / reads)
                for _ in 0..<2 {
                    let data = try await source.read(offset: position, length: length)
                    let actual = data.withUnsafeBytes { $0.loadUnaligned(as: UInt64.self) }
                    guard actual.littleEndian == UInt64(position), data.count == length else {
                        throw LabRangeError.invalidResponse
                    }
                }
            }
            await source.waitForIdle()
            var sample = try accounting.totals()
            guard sample["range_GETs"] == reads, sample["fetched_B"] == reads * block,
                  sample["cache_peak_B"] == min(reads * block, RangeModel.cacheLimit) else {
                throw LabRangeError.invalidLength
            }
            sample["virtual_B"] = size
            sample["requested_B"] = reads * 2 * length
            sample["reads"] = reads * 2
            samples.append(sample)
        }
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.sortedKeys]
        print(String(decoding: try encoder.encode(samples), as: UTF8.self))
    }
}
