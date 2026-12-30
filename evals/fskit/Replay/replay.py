"""Run the Swift replay against a synthetic, ephemeral loopback range server."""

import argparse
from collections import Counter
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
from pathlib import Path
import re
import select
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit


MIB = 1024 * 1024
PAGE = 256
MASK = (1 << 64) - 1
CHUNK = 64 * 1024
PROFILES = {
    "loopback": (0, None),
    "constrained": (0.025, 8 * MIB),
    "high-latency": (0.160, 64 * MIB),
}
TESTS = {"bounds", "retry", "retry-limit", "disconnect", "misrange", "stale",
         "replacement", "corrupt", "missing-digest", "invalid-digest", "cancel", "backoff"}
RANGE = re.compile(r"bytes=([0-9]{1,15})-([0-9]{1,15})")


class Fixture(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, size, max_span, scale):
        self.size = size
        self.max_span = max_span
        self.scale = scale
        self.lock = threading.Lock()
        self.requests = Counter()
        self.replacement_version = 0
        self.metrics = {}
        self.page_bodies = tuple(
            bytes((salt + offset * 31) % 256 for offset in range(8, PAGE))
            for salt in range(256)
        )
        self.versions = [self.digest(version) for version in (0, 1)]
        super().__init__(("127.0.0.1", 0), Handler)

    def page(self, version, index):
        marker = (index * 0x9E3779B97F4A7C15 + (version + 1) * 0xD1B54A32D192ED03) & MASK
        return struct.pack("<Q", marker) + self.page_bodies[marker >> 56]

    def bytes_at(self, version, offset, length):
        while length:
            page, position = divmod(offset, PAGE)
            count = min(length, CHUNK - position)
            pages = (position + count + PAGE - 1) // PAGE
            data = b"".join(self.page(version, index) for index in range(page, page + pages))
            yield data[position:position + count]
            offset += count
            length -= count

    def digest(self, version):
        digest = hashlib.sha256()
        for segment in self.bytes_at(version, 0, self.size):
            digest.update(segment)
        return digest.hexdigest()

    def count(self, case, resource):
        with self.lock:
            self.requests[case, resource] += 1
            count = self.requests[case, resource]
            if case == "replacement" and resource == 0 and count == 2:
                self.replacement_version = 1
            version = self.replacement_version if case == "replacement" else 0
            return count, version

    def attempts(self, case, resource):
        with self.lock:
            return self.requests[case, resource]

    def record(self, case, status, sent, elapsed, fault):
        with self.lock:
            summary = self.metrics.setdefault(case, {
                "responses": 0, "range_bytes_written": 0, "handler_ms": 0,
                "status": Counter(), "faults": Counter(),
            })
            summary["responses"] += 1
            summary["range_bytes_written"] += sent
            summary["handler_ms"] += round(elapsed * 1000, 3)
            summary["status"][status] += 1
            if fault:
                summary["faults"][fault] += 1


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def reply(self, status, body=b"", **headers):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self):
        auth = self.headers.get("Authorization", "")
        case = auth.removeprefix("Bearer replay-")
        profile, _, workload = case.partition(":")
        simulated = profile in PROFILES and workload in {"playback", "seek"}
        if not auth.startswith("Bearer replay-") or (case not in TESTS and not simulated):
            self.reply(401)
            return
        request = urlsplit(self.path)
        if request.path == "/catalog" and not request.query:
            _, version = self.server.count(case, "catalog")
            body = json.dumps({"items": [{"id": "stream.mp4", "name": "stream.mp4",
                                         "size": self.server.size,
                                         "sha": self.server.versions[version]}]}).encode()
            self.reply(200, body, Content_Type="application/json")
            return
        if request.path == "/probe" and not request.query and case == "cancel":
            reached = self.server.attempts(case, 0)
            self.reply(200, str(reached).encode())
            return
        if request.path != "/content/stream.mp4":
            self.reply(404)
            return
        match = RANGE.fullmatch(self.headers.get("Range", ""))
        if not match:
            self.reply(416, Content_Range=f"bytes */{self.server.size}")
            return
        low, high = map(int, match.groups())
        if not 0 <= low <= high < self.server.size or high - low + 1 > self.server.max_span:
            self.reply(416, Content_Range=f"bytes */{self.server.size}")
            return
        self.serve_range(case, profile, low, high, request.query)

    def serve_range(self, case, profile, low, high, query):
        started = time.monotonic()
        attempt, version = self.server.count(case, low)
        length = high - low + 1
        sent = 0
        sha = self.server.versions[version]
        status = 206
        fault = None
        delay, rate = PROFILES.get(profile, (0, None))
        try:
            if case == "cancel":
                readable, _, _ = select.select([self.connection], [], [], 4)
                if readable and not self.connection.recv(1, socket.MSG_PEEK):
                    status = 0
                    fault = "client_closed"
                    self.close_connection = True
                    return
            elif delay:
                time.sleep(delay * self.server.scale)
            if query != f"sha={sha}":
                status = 412
                fault = "version_changed"
                self.reply(status)
                return
            if (case == "retry" and attempt == 1) or case in {"retry-limit", "backoff"}:
                status = 503
                fault = "unavailable"
                self.reply(status)
                return
            content_range = f"bytes {low}-{high}/{self.server.size}"
            if case == "misrange":
                fault = "wrong_content_range"
                content_range = f"bytes {low}-{high}/{self.server.size + 1}"
            if case == "stale":
                fault = "wrong_etag"
                sha = self.server.versions[1]
            if case == "corrupt" and attempt == 1:
                fault = "changed_body"
            if case in {"missing-digest", "invalid-digest"}:
                fault = case
            if case == "disconnect" and attempt == 1:
                fault = "disconnect"
            chunks = tuple(self.server.bytes_at(version, low, length))
            digest = hashlib.sha256()
            for chunk in chunks:
                digest.update(chunk)
            self.send_response(status)
            self.send_header("Content-Range", content_range)
            self.send_header("Content-Length", str(length))
            self.send_header("Content-Encoding", "identity")
            self.send_header("ETag", f'"{sha}"')
            if fault != "missing-digest":
                self.send_header("X-Lab-SHA256", "x" * 64 if fault == "invalid-digest" else digest.hexdigest())
            if length > self.server.max_span // 2 and profile in PROFILES:
                first = b"".join(chunks)[:self.server.max_span // 2]
                self.send_header("X-Lab-Prefix-SHA256", hashlib.sha256(first).hexdigest())
            self.end_headers()
            if fault == "disconnect":
                self.wfile.write(b"\x00")
                sent = 1
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_WR)
                return
            body_start = time.monotonic()
            for segment in chunks:
                if rate:
                    due = body_start + (sent + len(segment)) / rate * self.server.scale
                    remaining = due - time.monotonic()
                    if remaining > 0:
                        time.sleep(remaining)
                if fault == "changed_body" and sent == 0:
                    segment = bytes([segment[0] ^ 1]) + segment[1:]
                self.wfile.write(segment)
                sent += len(segment)
        except (BrokenPipeError, ConnectionResetError):
            fault = fault or "client_closed"
            self.close_connection = True
        finally:
            self.server.record(case, status, sent, time.monotonic() - started, fault)


def compile_driver(replay, directory):
    ranges = replay.parent / "Ranges"
    binary = directory / "local-replay"
    subprocess.run([
        "xcrun", "swiftc", "-O", "-swift-version", "5", "-warnings-as-errors",
        str(ranges / "RangeModel.swift"), str(ranges / "LabSource.swift"),
        str(ranges / "MovieSource.swift"), str(ranges / "MeterHTTP.swift"), str(replay / "Replay.swift"),
        "-o", str(binary),
    ], check=True, cwd=directory)
    return binary


def run(args):
    replay = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory(prefix="nessa-range-replay-") as scratch:
        directory = Path(scratch)
        binary = compile_driver(replay, directory)
        block_size, max_span = map(int, subprocess.check_output(
            [str(binary), "--block-size"], cwd=directory, text=True).split())
        virtual_size = args.blocks * block_size + 37
        with Fixture(virtual_size, max_span, args.time_scale) as fixture:
            port = fixture.server_address[1]
            thread = threading.Thread(target=fixture.serve_forever, daemon=True)
            thread.start()
            try:
                timeout = 30 + args.steps * (2 + args.time_scale)
                result = subprocess.run([
                    str(binary), str(port), str(args.steps), str(args.seed), str(args.time_scale),
                    *args.profiles,
                ], cwd=directory, capture_output=True, text=True, timeout=timeout)
                if result.stderr:
                    print(result.stderr, file=sys.stderr, end="")
                result.check_returncode()
                report = json.loads(result.stdout)
                for case, expected in {"retry": 2, "retry-limit": 2, "misrange": 1, "stale": 1,
                                       "backoff": 1, "cancel": 1, "corrupt": 2,
                                       "missing-digest": 1, "invalid-digest": 1}.items():
                    actual = fixture.attempts(case, 0)
                    if actual != expected:
                        raise RuntimeError(f"{case}: expected {expected} range attempts, saw {actual}")
                if fixture.attempts("disconnect", 0) != 2:
                    raise RuntimeError("Disconnect recovery should produce two requests")
                with fixture.lock:
                    report["server"] = json.loads(json.dumps(fixture.metrics))
                    report["server_range_attempts"] = {
                        case: sum(count for (name, offset), count in fixture.requests.items()
                                  if name == case and isinstance(offset, int))
                        for case in sorted({name for name, _ in fixture.requests})
                    }
                report["virtual_bytes"] = virtual_size
                report["block_bytes"] = block_size
                report["max_range_bytes"] = max_span
                report["time_scale"] = args.time_scale
                report["seed"] = args.seed
                report["profiles"] = {
                    name: {"latency_ms": PROFILES[name][0] * 1000,
                           "per_response_bytes_per_second": PROFILES[name][1]}
                    for name in args.profiles
                }
                print(json.dumps(report, indent=2, sort_keys=True))
            finally:
                fixture.shutdown()
                thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--blocks", type=int, default=24, help="virtual full reader blocks plus 37 bytes")
    parser.add_argument("--steps", type=int, default=14, help="reads in each playback or seek workload")
    parser.add_argument("--seed", type=int, default=771, help="seed for random seeks")
    parser.add_argument("--time-scale", type=float, default=0.25, help="multiplier for network and playback delays")
    parser.add_argument("--profiles", nargs="+", choices=PROFILES, default=list(PROFILES))
    args = parser.parse_args()
    if not 12 <= args.blocks <= 512 or not 1 <= args.steps <= 512 or not 0 <= args.seed < 2**64:
        parser.error("require 12–512 blocks, 1–512 reads and an unsigned 64-bit seed")
    if not math.isfinite(args.time_scale) or not 0.01 <= args.time_scale <= 4:
        parser.error("require a time scale from 0.01 to 4")
    if len(set(args.profiles)) != len(args.profiles):
        parser.error("choose each profile at most once")
    run(args)


if __name__ == "__main__":
    main()
