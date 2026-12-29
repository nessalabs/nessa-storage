import json
import re
import sys
from dataclasses import dataclass, field

MAX_REQUESTS = 500_000
MAX_OPCODES = 256
MAX_LINE_BYTES = 4096
BUCKET_COUNT = 64

U32_MAX = (1 << 32) - 1
U64_MAX = (1 << 64) - 1
I32_MIN = -(1 << 31)
I32_MAX = (1 << 31) - 1

HEADER = re.compile(
    rb"# entries-in-buffer/entries-written: (\d{1,9})/(\d{1,9})(?:[ \t]+#P:[ \t]*\d+)?\s*"
)
TRACE_ROW = re.compile(rb"\[\d{3,6}\][ \t]+\S+[ \t]+(\d{1,10})\.(\d{1,9}): (.+)")
EVENT = re.compile(rb"fuse_request_(send|end): connection (\d{1,10}) req (\d{1,20}) (.+)")
SEND = re.compile(rb"opcode (\d{1,10})(?: \([A-Za-z0-9_ ]+\))? len (\d{1,10})\s*")
END = re.compile(rb"len (\d{1,10}) error (-?\d{1,10})\s*")



class TraceError(ValueError):
    pass


@dataclass
class Histogram:
    count: int = 0
    errors: int = 0
    total: int = 0
    minimum: int = (1 << BUCKET_COUNT) - 1
    maximum: int = 0
    buckets: list[int] = field(default_factory=lambda: [0] * BUCKET_COUNT)

    def add(self, nanos, error):
        self.count += 1
        self.errors += int(error != 0)
        self.total += nanos
        self.minimum = min(self.minimum, nanos)
        self.maximum = max(self.maximum, nanos)
        self.buckets[max(0, nanos.bit_length() - 1)] += 1

    def percentile(self, percentile):
        rank = (self.count * percentile + 99) // 100
        for bucket, count in enumerate(self.buckets):
            rank -= count
            if rank <= 0:
                return (1 << (bucket + 1)) - 1
        raise AssertionError("percentile exceeds sample count")

    def report(self):
        return {
            "count": self.count,
            "error_count": self.errors,
            "total_ns": self.total,
            "min_ns": self.minimum,
            "max_ns": self.maximum,
            "p50_le_ns": self.percentile(50),
            "p95_le_ns": self.percentile(95),
            "p99_le_ns": self.percentile(99),
        }


def summarize(source, *, max_requests=MAX_REQUESTS):
    requests = {}
    histograms = {}
    entries = None
    matched = 0
    line_number = 0
    while line := source.readline(MAX_LINE_BYTES + 1):
        line_number += 1
        if len(line) > MAX_LINE_BYTES or not line.endswith(b"\n"):
            raise TraceError(f"line {line_number}: oversized or incomplete record")
        if line.startswith(b"# entries-in-buffer/entries-written:"):
            header = HEADER.fullmatch(line)
            if header is None or entries is not None:
                raise TraceError(f"line {line_number}: invalid trace counters")
            entries, written = map(int, header.groups())
            if entries > written:
                raise TraceError(f"line {line_number}: invalid trace counters")
            if entries < written:
                raise TraceError(f"line {line_number}: trace buffer lost entries")
        elif line.startswith(b"#") or not line.strip():
            continue
        else:
            row = TRACE_ROW.search(line)
            event = EVENT.fullmatch(row[3]) if row is not None else None
            if event is None:
                raise TraceError(f"line {line_number}: invalid FUSE event")
            kind, raw_connection, raw_unique, body = event.groups()
            connection, unique = int(raw_connection), int(raw_unique)
            if connection > U32_MAX or unique > U64_MAX:
                raise TraceError(f"line {line_number}: request key out of range")
            timestamp = int(row[1]) * 1_000_000_000 + int(row[2].ljust(9, b"0"))
            key = (connection, unique)
            if kind == b"send":
                send = SEND.fullmatch(body)
                if send is None or key in requests:
                    raise TraceError(f"line {line_number}: invalid or duplicate send")
                opcode, length = map(int, send.groups())
                if opcode > U32_MAX or length > U32_MAX:
                    raise TraceError(f"line {line_number}: send field out of range")
                if len(requests) >= max_requests:
                    raise TraceError(f"line {line_number}: request limit exceeded")
                requests[key] = (timestamp, opcode)
                continue
            end = END.fullmatch(body)
            pending = requests.get(key)
            if end is None or pending is None:
                raise TraceError(f"line {line_number}: invalid, unmatched or duplicate end")
            length, error = map(int, end.groups())
            if length > U32_MAX or not I32_MIN <= error <= I32_MAX:
                raise TraceError(f"line {line_number}: end field out of range")
            started, opcode = pending
            if timestamp < started:
                raise TraceError(f"line {line_number}: end timestamp precedes send")
            if opcode not in histograms:
                if len(histograms) >= MAX_OPCODES:
                    raise TraceError(f"line {line_number}: opcode limit exceeded")
                histograms[opcode] = Histogram()
            histograms[opcode].add(timestamp - started, error)
            requests[key] = None
            matched += 1
    if matched != len(requests):
        raise TraceError("trace has sends without an end")
    if entries != 2 * matched:
        raise TraceError("trace counters missing or inconsistent with FUSE event count")
    return {
        "matched_requests": matched,
        "opcodes": {opcode: histograms[opcode].report() for opcode in sorted(histograms)},
    }


def main():
    try:
        report = summarize(sys.stdin.buffer)
    except OSError:
        print("fuse-profile: could not read trace input", file=sys.stderr)
        return 1
    except TraceError as error:
        print(f"fuse-profile: {error}", file=sys.stderr)
        return 1
    json.dump(report, sys.stdout, indent=2)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
