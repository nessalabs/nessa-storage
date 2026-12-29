import json
import os
import stat
import subprocess
import sys
import time
from collections import Counter
from contextlib import ExitStack, contextmanager
from functools import partial
from pathlib import Path

from coordinated import direct

PROJECT = "shared-project"
FILE = "private-scope-fixture.bin"
MISSING = "private-scope-missing.bin"
TENANTS = ("tenant-a", "tenant-b")
QUERIES = ("scope-first-literal", "scope-second-literal")
PAYLOAD_MARKER = "private-payload-fixture"
PAYLOADS = tuple(b"\x00" + PAYLOAD_MARKER.encode() + query.encode() + b"\xff" for query in QUERIES)


def serve_command(binary, root, tenant, state):
    return [
        binary, "project", "serve-tenant", "--root", root, "--tenant", tenant,
        "--project", PROJECT, "--state-dir", state, "--agent", "scope-smoke",
    ]


@contextmanager
def coordinator(command, socket, log):
    output = log.with_suffix(".out")
    with log.open("wb") as stderr, output.open("wb") as stdout:
        process = subprocess.Popen(command, stdout=stdout, stderr=stderr)
        try:
            deadline = time.monotonic() + 20
            while True:
                assert process.poll() is None, f"{log.name} coordinator exited before startup"
                try:
                    mode = socket.lstat().st_mode
                except FileNotFoundError:
                    mode = 0
                if stat.S_ISSOCK(mode) and stat.S_IMODE(mode) == 0o600:
                    break
                assert time.monotonic() < deadline, f"{log.name} private socket did not become ready"
                time.sleep(0.1)
            yield
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
                raise
        assert process.returncode == 0, (log.name, process.returncode)
        assert not socket.exists(), socket
    assert not output.read_bytes(), output.name


def check_audit(log, tenant, root, create):
    expected = Counter({("cat", "succeeded"): 1, ("cat", "fault"): 1, ("search", "succeeded"): 2})
    if create:
        expected["put", "succeeded"] += 1
    count = sum(expected.values())
    deadline = time.monotonic() + 5
    while True:
        data = log.read_text(encoding="utf-8")
        if data.count("\n") >= 2 * count:
            break
        assert time.monotonic() < deadline, f"{log.name} did not record all requests"
        time.sleep(0.05)
    for private in (FILE, MISSING, root, root.rsplit("/", 1)[-1], PAYLOAD_MARKER, *QUERIES):
        assert private not in data, (log.name, private)

    records = [json.loads(line) for line in data.splitlines()]
    starts = [record for record in records if record["event"] == "scoped_request_started"]
    finishes = [record for record in records if record["event"] == "scoped_request_finished"]
    assert len(records) == len(starts) + len(finishes), log.name
    assert len(starts) == len(finishes) == count, log.name
    assert len({record["session"] for record in starts}) == count, log.name
    assert all(record["dropped_events"] == 0 for record in records), log.name
    by_request = {record["request_id"]: record for record in starts}
    assert len(by_request) == len(starts), log.name

    [server] = {record["server"] for record in records}
    assert Counter((record["operation"], record["outcome"]) for record in finishes) == expected, log.name
    for finish in finishes:
        request_id = finish["request_id"]
        assert request_id == f'{server}-{finish["request"]}', (log.name, request_id)
        start = by_request.pop(request_id)
        for field in ("scope", "server", "session", "request", "protocol", "operation", "started_ns"):
            assert start[field] == finish[field], (log.name, field, request_id)
        assert finish["scope"] == {"tenant": tenant, "project": PROJECT, "fork": None, "base": None}
        assert finish["protocol"] == "direct" and finish["delivery"] == "delivered", log.name
        assert finish["duration_ns"] >= 0, log.name
        assert finish["fault"] == ("missing" if finish["outcome"] == "fault" else None), log.name
    return server


def smoke(binary, root, work):
    environment = {name: value for name, value in os.environ.items() if not name.startswith("AWS_")}
    client = partial(direct, binary, environment=environment)
    states = [work / tenant for tenant in TENANTS]
    for state in states:
        state.mkdir(mode=0o700)
    sockets = [state / "project.sock" for state in states]
    commands = [serve_command(binary, root, tenant, state) for tenant, state in zip(TENANTS, states)]
    servers = set()

    for create in (True, False):
        phase = "first" if create else "restart"
        logs = [work / f"scoped-{tenant}-{phase}.log" for tenant in TENANTS]
        with ExitStack() as stack:
            for command, socket, log in zip(commands, sockets, logs):
                stack.enter_context(coordinator(command, socket, log))
            if create:
                for socket, payload in zip(sockets, PAYLOADS):
                    assert client(socket, "put", FILE, "--create-only", data=payload) == b""
            for index, socket in enumerate(sockets):
                assert client(socket, "cat", FILE) == PAYLOADS[index]
                result = client(socket, "search", QUERIES[index], "--json")
                assert [json.loads(line) for line in result.splitlines()] == [{"path": FILE}]
                client(socket, "search", QUERIES[1 - index], status=1)
                client(socket, "cat", MISSING, status=2)
            for tenant, log in zip(TENANTS, logs):
                server = check_audit(log, tenant, root, create)
                assert server not in servers, log.name
                servers.add(server)

        if create:
            refused = subprocess.run(
                serve_command(binary, root, TENANTS[1], states[0]),
                capture_output=True, timeout=20,
            )
            assert refused.returncode == 1 and not refused.stdout, refused
            assert b"belongs to another journal" in refused.stderr, refused.stderr
            assert not sockets[0].exists(), sockets[0]

    print("Scoped coordinators passed separation, restart, foreign state refusal and audit checks.")


if __name__ == "__main__":
    executable, location, directory = sys.argv[1:]
    smoke(executable, location, Path(directory))
