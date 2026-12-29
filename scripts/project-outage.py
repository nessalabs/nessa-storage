import json
import os
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from queue import SimpleQueue
from threading import Event, Thread
from urllib.parse import urlsplit

FILENAME = "scene.bin"
BASELINE = b"baseline\x00\xff"
ONLINE_RECOVERY = b"recovered in place\x00\x80"
RESTART_RECOVERY = b"recovered after remount\xff\x00"
STATUSES = {"attached", "connected", "retrying"}
HOP_HEADERS = {"connection", "expect", "transfer-encoding"}


@contextmanager
def outage_relay(endpoint):
    upstream = urlsplit(endpoint)
    assert upstream.scheme == "http" and upstream.hostname == "127.0.0.1" and upstream.port, endpoint
    offline = Event()
    refused = Event()
    errors = SimpleQueue()

    class Relay(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 5

        def log_message(self, *_):
            pass

        def forward(self):
            if offline.is_set():
                refused.set()
                self.send_error(503, "Service Unavailable")
                return
            assert self.path.startswith("/"), self.path
            assert not self.headers.get("Transfer-Encoding"), self.headers.get("Transfer-Encoding")
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            headers = {
                key: value for key, value in self.headers.items() if key.lower() not in HOP_HEADERS
            }
            with closing(HTTPConnection(upstream.hostname, upstream.port, timeout=5)) as connection:
                connection.request(self.command, self.path, body=body or None, headers=headers)
                with connection.getresponse() as response:
                    data = response.read()
                    self.send_response_only(response.status)
                    for key, value in response.getheaders():
                        if key.lower() not in HOP_HEADERS | {"content-length"}:
                            self.send_header(key, value)
                    size = response.getheader("Content-Length", "0") if self.command == "HEAD" else len(data)
                    self.send_header("Content-Length", str(size))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(data)
                    self.close_connection = True

        do_GET = do_HEAD = do_PUT = forward

    class Server(ThreadingHTTPServer):
        def handle_error(self, _request, _address):
            errors.put(sys.exception())

    with Server(("127.0.0.1", 0), Relay) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", offline, refused
        finally:
            server.shutdown()
            worker.join(timeout=5)
            assert not worker.is_alive(), "Outage relay did not stop"
            if not errors.empty():
                raise errors.get()


def is_mounted(directory):
    result = subprocess.run(["mountpoint", "-q", "--", directory], timeout=3)
    assert result.returncode in (0, 32), result
    return result.returncode == 0


class Mount:
    def __init__(self, process, directory, events):
        self.process = process
        self.directory = directory
        self.events = events
        self.saw_attachment = False

    def next_status(self, finished=False):
        offset = self.events.tell()
        line = self.events.readline()
        if not line:
            return None
        if not line.endswith("\n"):
            assert not finished, f"Incomplete sync event: {line!r}"
            self.events.seek(offset)
            return None
        event = json.loads(line)
        assert event in ({"sync": status} for status in STATUSES), f"Unexpected sync event: {event!r}"
        status = event["sync"]
        if status == "attached":
            assert not self.saw_attachment, "Repeated attachment event"
            self.saw_attachment = True
        else:
            assert self.saw_attachment, f"Sync event before attachment: {event!r}"
        return status

    def wait_status(self, expected):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            assert self.process.poll() is None, f"Mount exited waiting for {expected}: {self.process.returncode}"
            observed = self.next_status()
            if observed is not None:
                assert observed == expected, f"Expected sync event {expected!r}, got {observed!r}"
                return
            time.sleep(0.05)
        raise AssertionError(f"Mount did not report {expected}")

    def stop(self, expected_exit):
        subprocess.run(["fusermount3", "-u", "--", self.directory], timeout=10, check=True)
        code = self.process.wait(timeout=45)
        assert code == expected_exit, f"Expected unmount exit {expected_exit}, got {code}"
        assert not is_mounted(self.directory), "Project remained mounted after exit"
        while self.next_status(finished=True) is not None:
            pass


@contextmanager
def mount(binary, uri, work, journal, endpoint, cache_mib):
    directory = work / "outage"
    events = work / "outage.events"
    with events.open("w") as stdout, events.open() as reader, (work / "outage.log").open("a") as stderr:
        process = subprocess.Popen(
            [binary, "project", "mount", uri, directory, "--agent", "outage",
             "--journal", journal, "--cache-mib", str(cache_mib), "--sync-events", "--poll-ms", "100"],
            env={**os.environ, "AWS_ENDPOINT_URL": endpoint}, stdout=stdout, stderr=stderr,
        )
        try:
            deadline = time.monotonic() + 20
            while not is_mounted(directory):
                assert process.poll() is None, f"Mount exited before startup: {process.returncode}"
                assert time.monotonic() < deadline, "Outage project did not mount"
                time.sleep(0.05)
            project = Mount(process, directory, reader)
            project.wait_status("attached")
            yield project
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def remote(binary, uri, command, *args):
    return subprocess.run(
        [binary, "project", command, uri, *args], stdout=subprocess.PIPE, check=True, timeout=12,
    ).stdout


def expect_history(binary, uri, count, wait=False):
    expected = list(range(count, 0, -1))
    deadline = time.monotonic() + 15
    while True:
        history = json.loads(remote(binary, uri, "log"))
        revisions = [item["revision"] for item in history]
        assert all(item["author"] == "outage" for item in history), history
        if revisions == expected:
            return
        assert wait and revisions == expected[1:] and time.monotonic() < deadline, history
        time.sleep(0.1)


def offline_edit(project, journal, offline, refused, payload):
    path = project.directory / FILENAME
    with path.open("r+b", buffering=0) as writer:
        refused.clear()
        offline.set()
        project.wait_status("retrying")
        assert refused.is_set(), "No S3 request was refused during outage"
        writer.truncate(0)
        assert writer.write(payload) == len(payload)
    assert journal.stat().st_size > 0, "Close did not retain pending work"
    assert path.read_bytes() == payload
    refused.clear()
    assert refused.wait(timeout=12), "Offline mount stopped issuing S3 requests after close"


def exercise(binary, uri, work):
    journal = work / "outage.pending"

    with outage_relay(os.environ["AWS_ENDPOINT_URL"]) as (endpoint, offline, refused):
        with mount(binary, uri, work, journal, endpoint, cache_mib=0) as project:
            project.wait_status("connected")
            expect_history(binary, uri, 0)
            with (project.directory / FILENAME).open("wb", buffering=0) as writer:
                assert writer.write(BASELINE) == len(BASELINE)
                os.fsync(writer.fileno())
            expect_history(binary, uri, 1)

            offline_edit(project, journal, offline, refused, ONLINE_RECOVERY)
            expect_history(binary, uri, 1)
            assert remote(binary, uri, "cat", FILENAME) == BASELINE
            offline.clear()
            project.wait_status("connected")
            expect_history(binary, uri, 2, wait=True)
            assert remote(binary, uri, "cat", FILENAME) == ONLINE_RECOVERY

            offline_edit(project, journal, offline, refused, RESTART_RECOVERY)
            expect_history(binary, uri, 2)
            assert remote(binary, uri, "cat", FILENAME) == ONLINE_RECOVERY
            project.stop(expected_exit=3)
            assert journal.stat().st_size > 0, "Failed final sync discarded the pending journal"
            expect_history(binary, uri, 2)
            assert remote(binary, uri, "cat", FILENAME) == ONLINE_RECOVERY

        offline.clear()
        with mount(binary, uri, work, journal, endpoint, cache_mib=1) as project:
            project.wait_status("connected")
            expect_history(binary, uri, 3, wait=True)
            assert (project.directory / FILENAME).read_bytes() == RESTART_RECOVERY
            assert remote(binary, uri, "cat", FILENAME) == RESTART_RECOVERY
            project.stop(expected_exit=0)
        expect_history(binary, uri, 3)
        for revision, payload in enumerate((BASELINE, ONLINE_RECOVERY, RESTART_RECOVERY), 1):
            assert remote(binary, uri, "cat", FILENAME, "--revision", str(revision)) == payload


if __name__ == "__main__":
    executable, location, directory = sys.argv[1:]
    exercise(executable, location, Path(directory))
    print("The writable mount published offline edits exactly once after reconnect and after journal replay.")
