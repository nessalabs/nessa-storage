import io
import json
import subprocess
import sys
import unittest
from pathlib import Path

from fuse_profile import MAX_LINE_BYTES, TraceError, summarize


def header(entries, written=None):
    if written is None:
        written = entries
    return f"# entries-in-buffer/entries-written: {entries}/{written}   #P:4\n".encode()


def send(connection, request, timestamp="1036.696022", opcode=3):
    return (
        f"         stat-31512 [002] ...1. {timestamp}: fuse_request_send: "
        f"connection {connection} req {request} opcode {opcode} (FUSE_GETATTR) len 56 \n"
    ).encode()


def end(connection, request, timestamp="1036.696158", error=0):
    return (
        f"    fuser-2-19732 [000] ..... {timestamp}: fuse_request_end: "
        f"connection {connection} req {request} len 120 error {error}\n"
    ).encode()


def trace(*events):
    return io.BytesIO(b"# tracer: nop\n" + header(len(events)) + b"".join(events))


class FuseProfileTests(unittest.TestCase):
    def test_interleaved_connections_and_histogram(self):
        report = summarize(trace(
            send(65, 12350602), send(66, 12350602), send(65, 12350604, opcode=15),
            end(65, 12350602), end(66, 12350602, "1036.696526", error=-2),
            end(65, 12350604, "1036.696022001"),
        ))
        self.assertEqual(report["matched_requests"], 3)
        self.assertEqual(report["opcodes"][3], {
            "count": 2, "error_count": 1, "total_ns": 640_000,
            "min_ns": 136_000, "max_ns": 504_000,
            "p50_le_ns": 262_143, "p95_le_ns": 524_287, "p99_le_ns": 524_287,
        })
        self.assertEqual(report["opcodes"][15]["total_ns"], 1)
        self.assertEqual(report["opcodes"][15]["count"], 1)

    def test_incomplete_duplicate_or_invalid_event(self):
        first, last = send(65, 12350602), end(65, 12350602)
        for events, diagnostic in [
            ((first,), "sends without an end"),
            ((last,), "unmatched or duplicate end"),
            ((first, first, last), "duplicate send"),
            ((first, last, last), "duplicate end"),
            ((first, last, first, last), "duplicate send"),
            ((first, end(66, 12350602)), "unmatched or duplicate end"),
            ((first, end(65, 12350602, "1036.696021")), "precedes send"),
            ((first, last.replace(b"error 0", b"path_file_payload")), "invalid"),
        ]:
            with self.subTest(diagnostic=diagnostic, count=len(events)):
                with self.assertRaisesRegex(TraceError, diagnostic):
                    summarize(trace(*events))

    def test_trace_counters_and_truncated_line(self):
        first, last = send(65, 1), end(65, 1)
        for contents, diagnostic in [
            (header(2, 4) + first + last, "lost entries"),
            (header(4, 2) + first + last, "invalid trace counters"),
            (header(2).replace(b"#P:4", b"unexpected") + first + last, "invalid trace counters"),
            (header(4) + first + last, "inconsistent"),
            (first + last, "missing"),
            (header(0) + header(2) + first + last, "invalid trace counters"),
            (header(2) + first + last.rstrip(b"\n"), "incomplete record"),
        ]:
            with self.subTest(diagnostic=diagnostic):
                with self.assertRaisesRegex(TraceError, diagnostic):
                    summarize(io.BytesIO(contents))
        self.assertEqual(summarize(trace()), {"matched_requests": 0, "opcodes": {}})

    def test_numeric_field_limits(self):
        u32 = 4_294_967_295
        u64 = 18_446_744_073_709_551_615
        minimum_error, maximum_error = -2_147_483_648, 2_147_483_647
        first = send(u32, u64, opcode=u32).replace(b"len 56", b"len 4294967295")
        last = end(u32, u64, error=minimum_error).replace(b"len 120", b"len 4294967295")
        report = summarize(trace(first, last, send(u32, 1), end(u32, 1, error=maximum_error)))
        self.assertEqual(report["matched_requests"], 2)
        self.assertEqual(report["opcodes"][u32]["error_count"], 1)

        for first, last in [
            (send(u32 + 1, 1), end(u32 + 1, 1)),
            (send(65, u64 + 1), end(65, u64 + 1)),
            (send(65, 1, opcode=u32 + 1), end(65, 1)),
            (send(65, 1).replace(b"len 56", b"len 4294967296"), end(65, 1)),
            (send(65, 1), end(65, 1).replace(b"len 120", b"len 4294967296")),
            (send(65, 1), end(65, 1, error=minimum_error - 1)),
            (send(65, 1), end(65, 1, error=maximum_error + 1)),
        ]:
            with self.assertRaisesRegex(TraceError, "out of range"):
                summarize(trace(first, last))

    def test_bounded_input(self):
        with self.assertRaisesRegex(TraceError, "request limit"):
            summarize(trace(send(65, 1), end(65, 1), send(65, 2), end(65, 2)), max_requests=1)
        with self.assertRaisesRegex(TraceError, "opcode limit"):
            summarize(trace(*(
                event for opcode in range(257)
                for event in (send(65, opcode, opcode=opcode), end(65, opcode))
            )))
        with self.assertRaisesRegex(TraceError, "oversized"):
            summarize(io.BytesIO(b"#" + b" " * MAX_LINE_BYTES + b"\n"))

    def test_cli_output_and_failure_redaction(self):
        parser = Path(__file__).with_name("fuse_profile.py")
        complete = trace(send(65, 12350602), end(65, 12350602)).getvalue()
        command = [sys.executable, parser]
        success = subprocess.run(command, input=complete, capture_output=True, check=True)
        self.assertEqual(success.stderr, b"")
        report = json.loads(success.stdout)
        self.assertEqual(report["opcodes"]["3"]["count"], 1)
        self.assertNotIn(b"12350602", success.stdout)
        for malformed, diagnostic in [
            (complete.replace(b"error 0", b"private-file"), b"invalid"),
            (complete.replace(b"fuse_request_end", b"sched_switch"), b"invalid FUSE event"),
            (complete.replace(b"fuse_request_end: ", b"sched_switch: [001] ..... 0.1: fuse_request_end: "),
             b"invalid FUSE event"),
            (complete.replace(header(2), header(2, 4)), b"lost entries"),
            (complete.replace(header(2), header(4, 2)), b"invalid trace counters"),
        ]:
            failure = subprocess.run(command, input=malformed, capture_output=True)
            self.assertEqual(failure.returncode, 1)
            self.assertEqual(failure.stdout, b"")
            self.assertIn(diagnostic, failure.stderr)
            self.assertNotIn(b"private-file", failure.stderr)
            self.assertNotIn(b"12350602", failure.stderr)
