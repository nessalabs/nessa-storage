import errno
import fcntl
import json
import math
import os
import signal
import stat
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SEED = b"0000000000000000"
PATCHES = (b"\x00AB\xff", b"CD\x80\x00")
OVERWRITE = b"ZZ"
DISJOINT = b"".join(PATCHES) + SEED[8:]
EDITED = DISJOINT[:4] + OVERWRITE + DISJOINT[6:]
RECOVERED = b"\x00journal\xff"
RECOVERY_BASE = b"0" * len(RECOVERED)
REPLACEMENT = b"\xffreplacement\x00"
RECORDS_PER_WRITER = 32
READ_SIZE = 4096
DELEGATED_FILE = "delegated.bin"
DIRECTORY = "metadata"
DIRECTORY_ENTRIES = 280
METADATA_CHECKPOINT = "metadata-journal"
METADATA_BEFORE = "before.bin"
METADATA_AFTER = "after.bin"
METADATA_BASE = b"metadata checkpoint"
METADATA_RECOVERED = b"metadata"
STREAM_BLOCKS = 256
STREAM_DEMAND = 32 * 1024
STREAM_TAIL = b"\xff" * 137


@contextmanager
def descriptor(path, flags):
    fd = os.open(path, flags, 0o600)
    try:
        yield fd
    finally:
        os.close(fd)


def paired(operation):
    ready = threading.Barrier(2, timeout=5)

    def run(writer):
        ready.wait()
        return operation(writer)

    with ThreadPoolExecutor(max_workers=2) as threads:
        return list(threads.map(run, range(2)))


def expect_error(codes, operation, *args):
    try:
        operation(*args)
    except OSError as error:
        if error.errno not in codes:
            raise
    else:
        raise AssertionError(f"{operation.__name__} unexpectedly succeeded")


def write_at(fd, data, offset):
    assert os.pwrite(fd, data, offset) == len(data)


def cli(binary, uri, command, *args):
    return subprocess.run(
        [binary, "project", command, uri, *args],
        check=True, stdout=subprocess.PIPE, timeout=20,
    ).stdout


def direct(binary, socket, command, *args, data=None, status=0, explicit_socket=False, environment=None):
    invocation = [binary, command, *args]
    if explicit_socket:
        invocation.extend(("--socket", socket))
    environment = os.environ if environment is None else environment
    result = subprocess.run(
        invocation, env={**environment, "NESSA_SOCKET": socket}, input=data,
        capture_output=True, timeout=20,
    )
    assert result.returncode == status, (invocation, result.returncode, result.stderr)
    if status:
        assert result.stdout == b"", (invocation, result.stdout)
        assert bool(result.stderr) == (status == 2), (invocation, result.stderr)
    return result.stdout


def direct_files(alice, bob, binary, uri, socket):
    directory = alice / "direct-smoke"
    directory.mkdir()
    path = directory / "binary sample.bin"
    relative = str(path.relative_to(alice))
    peer = bob / relative
    offset = 64 * 1024 - 2
    seed = b"\x00\xff" + b"x" * (offset - 2) + b"needle\x80\x00"
    updated = seed.replace(b"needle", b"Noodle")
    path.write_bytes(seed)
    path.chmod(0o700)

    for _ in range(2):
        assert peer.read_bytes() == seed
    listing_data = direct(binary, socket, "ls", directory.name, "--json")
    assert [json.loads(line) for line in listing_data.splitlines()] == [
        {"path": relative, "kind": "file", "size": len(seed), "executable": True},
    ]
    assert direct(
        binary, socket, "cat", relative, "--offset", str(offset - 1), "--length", "8",
        explicit_socket=True,
    ) == b"xneedle\x80"
    matches = direct(binary, socket, "search", "needle", directory.name, relative, "--json")
    assert [json.loads(line) for line in matches.splitlines()] == [{"path": relative}]
    assert direct(binary, socket, "search", "needle", relative, "--null") == (
        relative.encode() + b"\0"
    )

    assert direct(binary, socket, "put", relative, data=updated) == b""
    assert cli(binary, uri, "cat", relative) == updated
    assert peer.read_bytes() == updated
    check_attributes(peer, len(updated), True)
    direct(binary, socket, "search", "needle", directory.name, status=1)

    with descriptor(peer, os.O_RDWR) as writer:
        write_at(writer, b"needle", offset)
        assert direct(binary, socket, "cat", relative) == seed
        assert direct(binary, socket, "search", "needle", relative, "--null") == (
            relative.encode() + b"\0"
        )
        os.fsync(writer)

    created = directory / "created.bin"
    created_relative = str(created.relative_to(alice))
    payload = b"\x00direct-created\xff"
    assert direct(binary, socket, "put", created_relative, "--create-only", data=payload) == b""
    direct(binary, socket, "put", created_relative, "--create-only", data=b"refused", status=2)
    assert created.read_bytes() == payload
    assert cli(binary, uri, "cat", created_relative) == payload

    missing = f"{directory.name}/missing"
    direct(binary, socket, "cat", missing, status=2)
    direct(binary, socket, "ls", missing, status=2)
    direct(binary, socket, "search", "needle", missing, status=2)
    direct(binary, socket, "put", f"{missing}/file", data=payload, status=2)

    created.unlink()
    path.unlink()
    directory.rmdir()
    print("Direct commands verified live edits, published writes, binary search and cache reopens.", flush=True)


def offsets(alice, bob, project):
    paths = [root / "offsets.bin" for root in (alice, bob)]
    with descriptor(paths[0], os.O_CREAT | os.O_EXCL | os.O_RDWR) as first:
        write_at(first, SEED, 0)
        os.fsync(first)
        if project:
            binary, uri = project
            [base] = json.loads(cli(binary, uri, "log", "--limit", "1"))
            assert base["author"] == "coordinator", base
            assert cli(binary, uri, "cat", paths[0].name) == SEED
        with descriptor(paths[1], os.O_RDWR) as second:
            assert os.pread(first, len(SEED), 0) == os.pread(second, len(SEED), 0) == SEED
            handles = (first, second)
            paired(lambda writer: write_at(handles[writer], PATCHES[writer], 4 * writer))
            assert os.pread(first, len(SEED), 0) == os.pread(second, len(SEED), 0) == DISJOINT
            write_at(second, OVERWRITE, 4)
            assert os.pread(first, len(SEED), 0) == EDITED
            assert paths[0].read_bytes() == EDITED
            os.ftruncate(first, 8)
            assert os.pread(second, len(SEED), 0) == EDITED[:8]
            os.ftruncate(second, len(SEED))
            assert os.pread(first, len(SEED), 0) == EDITED[:8] + bytes(8)
            write_at(first, EDITED, 0)
            os.fsync(second)
    if project:
        assert cli(binary, uri, "cat", paths[0].name) == EDITED
        return base["revision"]
    return None


def record(writer, sequence):
    return struct.pack(">II", writer, sequence) + b"\x00\xfe\xff\n" * 6


def check_records(path):
    data = path.read_bytes()
    size = len(record(0, 0))
    expected = {
        record(writer, sequence)
        for writer in range(2)
        for sequence in range(RECORDS_PER_WRITER)
    }
    assert len(data) == len(expected) * size, (path, len(data))
    assert {data[start : start + size] for start in range(0, len(data), size)} == expected, path


def appends(alice, bob):
    paths = [root / "records.bin" for root in (alice, bob)]
    paths[0].touch(exist_ok=False)
    flags = os.O_WRONLY | os.O_APPEND

    with descriptor(paths[0], flags) as first, descriptor(paths[1], flags) as second:
        handles = (first, second)

        def append(writer):
            samples = []
            for sequence in range(RECORDS_PER_WRITER):
                data = record(writer, sequence)
                start = time.perf_counter_ns()
                count = os.write(handles[writer], data)
                samples.append(time.perf_counter_ns() - start)
                assert count == len(data)
            return samples

        first_samples, second_samples = paired(append)
        for path in paths:
            check_records(path)
        os.fsync(second)
    return first_samples + second_samples


def append_flag_changes(alice, bob):
    path = alice / "append-flags.bin"
    with descriptor(path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_APPEND) as writer:
        write_at(writer, b"seed", 0)
        with descriptor(bob / path.name, os.O_RDWR) as peer:
            flags = fcntl.fcntl(writer, fcntl.F_GETFL)
            fcntl.fcntl(writer, fcntl.F_SETFL, flags & ~os.O_APPEND)
            write_at(writer, b"\x00", 0)
            assert os.pread(peer, 32, 0) == b"\x00eed"

            fcntl.fcntl(writer, fcntl.F_SETFL, flags)
            write_at(peer, b"\xff", 4)
            write_at(writer, b"\x80", 0)
            assert os.pread(peer, 32, 0) == b"\x00eed\xff\x80"

            fcntl.fcntl(writer, fcntl.F_SETFL, flags & ~os.O_APPEND)
            write_at(writer, b"\x01", 1)
            assert os.pread(peer, 32, 0) == b"\x00\x01ed\xff\x80"


def exclusive_creation(alice, bob):
    paths = [root / "exclusive.lock" for root in (alice, bob)]

    def create(writer):
        data = bytes([writer, 0, 255])
        try:
            with descriptor(paths[writer], os.O_CREAT | os.O_EXCL | os.O_WRONLY) as fd:
                write_at(fd, data, 0)
        except FileExistsError:
            return None
        return data

    winners = [result for result in paired(create) if result is not None]
    assert len(winners) == 1, winners
    assert paths[0].read_bytes() == paths[1].read_bytes() == winners[0]
    paths[1].unlink()
    expect_error({errno.ENOENT}, paths[0].stat)


def rename_and_unlink(alice, bob):
    (alice / "before").mkdir()
    original = alice / "before" / "source.bin"
    target = bob / "after" / "target.bin"
    with descriptor(original, os.O_CREAT | os.O_EXCL | os.O_RDWR) as source:
        write_at(source, SEED, 0)
        (bob / "before").rename(bob / "after")
        expect_error({errno.ENOENT}, original.stat)
        renamed = bob / "after" / original.name
        assert renamed.read_bytes() == SEED
        with descriptor(target, os.O_CREAT | os.O_EXCL | os.O_RDWR) as replaced:
            write_at(replaced, REPLACEMENT, 0)
            renamed.replace(target)
            assert os.pread(replaced, 64, 0) == REPLACEMENT
            write_at(source, EDITED, 0)
            assert (alice / "after" / target.name).read_bytes() == EDITED
            target.unlink()
            expect_error({errno.ENOENT}, (alice / "after" / target.name).stat)
            with descriptor(target, os.O_CREAT | os.O_EXCL | os.O_RDWR) as reused:
                write_at(reused, REPLACEMENT, 0)
                write_at(source, SEED, 0)
                assert os.pread(source, 64, 0) == SEED
                assert os.pread(reused, 64, 0) == REPLACEMENT
                assert (alice / "after" / target.name).read_bytes() == REPLACEMENT
                assert {entry.name for entry in (alice / "after").iterdir()} == {target.name}
                os.fsync(reused)


def listing(path):
    with os.scandir(path) as entries:
        return [entry.name for entry in entries]


def check_listing(names, expected):
    observed = set(names)
    assert len(names) == len(expected) and observed == expected, (
        len(names), len(expected), sorted(expected - observed)[:3], sorted(observed - expected)[:3],
    )


def check_attributes(path, size, executable):
    attributes = path.stat()
    assert attributes.st_size == size, (path, attributes.st_size, size)
    assert bool(attributes.st_mode & stat.S_IXUSR) == executable, (path, attributes.st_mode)


def warm_attributes(path, size, executable):
    for _ in range(3):
        check_attributes(path, size, executable)


def metadata_edits(alice, bob):
    view, peer = (root / DIRECTORY for root in (alice, bob))
    peer.mkdir()
    names = {f"row-{index:03d}-{'x' * 148}" for index in range(DIRECTORY_ENTRIES)}
    for name in sorted(names):
        (peer / name).touch(exist_ok=False)
    source, removed, created, target = "zz-source.bin", "zz-removed.bin", "zz-created.bin", "zz-target.bin"
    (peer / source).write_bytes(SEED)
    (peer / removed).touch(exist_ok=False)
    original = names | {source, removed}
    final = names | {created, target}
    check_listing(listing(view), original)
    for _ in range(3):
        check_attributes(view / source, len(SEED), False)
        check_attributes(view / removed, 0, False)
        expect_error({errno.ENOENT}, (view / created).stat)
        expect_error({errno.ENOENT}, (view / target).stat)

    with os.scandir(view) as held:
        first = next(held).name

        (peer / created).touch(exist_ok=False)
        check_attributes(view / created, 0, False)
        check_listing(listing(view), original | {created})

        warm_attributes(view / source, len(SEED), False)
        (peer / source).chmod(0o700)
        with descriptor(peer / source, os.O_WRONLY) as writer:
            warm_attributes(view / source, len(SEED), True)
            os.ftruncate(writer, 7)

        warm_attributes(view / source, 7, True)
        (peer / source).rename(peer / target)
        expect_error({errno.ENOENT}, (view / source).stat)
        check_attributes(view / target, 7, True)
        check_listing(listing(view), final | {removed})

        replacement = peer / source
        replacement.write_bytes(REPLACEMENT)
        warm_attributes(view / source, len(REPLACEMENT), False)
        warm_attributes(view / target, 7, True)
        replacement.replace(peer / target)
        expect_error({errno.ENOENT}, (view / source).stat)
        check_attributes(view / target, len(REPLACEMENT), False)
        check_listing(listing(view), final | {removed})

        warm_attributes(view / removed, 0, False)
        (peer / removed).unlink()
        expect_error({errno.ENOENT}, (view / removed).stat)
        check_listing(listing(view), final)
        if alice != bob:
            check_listing([first, *(entry.name for entry in held)], original)
    with descriptor(peer / target, os.O_RDONLY) as fd:
        os.fsync(fd)
    assert (view / target).read_bytes() == REPLACEMENT
    return final


def live_permissions(alice, bob):
    directory = bob / "live-permissions"
    view = alice / directory.name
    source, target = directory / "probe", directory / "renamed"
    visible, renamed = view / source.name, view / target.name
    script = b"#!/bin/sh\nprintf 'live permissions\\n'\n"
    directory.mkdir()
    try:
        with descriptor(".", os.O_RDONLY | os.O_DIRECTORY) as current:
            try:
                os.chdir(view)
                assert os.getcwd() == str(view)
            finally:
                os.fchdir(current)

        for _ in range(3):
            for path in (visible, renamed):
                assert not os.access(path, os.F_OK), path
                expect_error({errno.ENOENT}, path.stat)

        source.write_bytes(script)
        assert os.access(visible, os.R_OK | os.W_OK), visible
        assert not os.access(visible, os.X_OK), visible
        expect_error({errno.EACCES}, subprocess.run, [visible])

        source.chmod(0o700)
        assert os.access(visible, os.R_OK | os.W_OK | os.X_OK), visible
        check_attributes(visible, len(script), True)
        assert subprocess.check_output([visible], timeout=5) == b"live permissions\n"

        source.chmod(0o600)
        assert not os.access(visible, os.X_OK), visible
        check_attributes(visible, len(script), False)
        expect_error({errno.EACCES}, subprocess.run, [visible])

        source.rename(target)
        assert not os.access(visible, os.F_OK), visible
        expect_error({errno.ENOENT}, visible.stat)
        assert os.access(renamed, os.R_OK | os.W_OK), renamed
        assert renamed.read_bytes() == script
        target.unlink()
        assert not os.access(renamed, os.F_OK), renamed
    finally:
        source.unlink(missing_ok=True)
        target.unlink(missing_ok=True)
        directory.rmdir()
    print("Live mounts checked owner access, chdir, exec and names after peer changes.", flush=True)


def stream_bytes(blocks):
    return b"".join(struct.pack(">I", block) * (READ_SIZE // 4) for block in range(blocks))


def check_sequence(fd, expected, demand):
    for offset in range(0, len(expected), demand):
        assert os.pread(fd, demand, offset) == expected[offset : offset + demand], offset
    assert os.pread(fd, demand, len(expected)) == b""


def sequential_changes(alice, bob):
    path = alice / "sequence-edits.bin"
    before = stream_bytes(8) + STREAM_TAIL
    with descriptor(path, os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, before, 0)
        with descriptor(bob / path.name, os.O_RDONLY) as reader:
            for offset in range(0, 3 * READ_SIZE, READ_SIZE):
                assert os.pread(reader, READ_SIZE, offset) == before[offset : offset + READ_SIZE]
            overwrite = b"\x00" * READ_SIZE
            offset = 3 * READ_SIZE
            write_at(writer, overwrite, offset)
            edited = before[:offset] + overwrite + before[offset + READ_SIZE:]
            for offset in range(offset, len(edited), READ_SIZE):
                assert os.pread(reader, READ_SIZE, offset) == edited[offset : offset + READ_SIZE], offset
            assert os.pread(reader, READ_SIZE, len(edited)) == b""

            appended = b"\x80" * (READ_SIZE + 41)
            with descriptor(path, os.O_WRONLY | os.O_APPEND) as appender:
                assert os.write(appender, appended) == len(appended)
            assert os.pread(reader, READ_SIZE, len(edited)) == appended[:READ_SIZE]
            assert os.pread(reader, READ_SIZE, len(edited) + READ_SIZE) == appended[READ_SIZE:]
            assert os.pread(reader, READ_SIZE, 0) == edited[:READ_SIZE]
            check_sequence(reader, edited + appended, READ_SIZE)
        os.fsync(writer)


def advisory_locks(alice, bob):
    flags = os.O_RDWR
    shared = fcntl.LOCK_SH | fcntl.LOCK_NB
    exclusive = fcntl.LOCK_EX | fcntl.LOCK_NB
    contention = {errno.EAGAIN, errno.EWOULDBLOCK}
    unlock = fcntl.LOCK_UN

    path = alice / "advisory.lock"
    rename = bob / "renamed.lock"
    with descriptor(path, flags | os.O_CREAT | os.O_EXCL) as first:
        with descriptor(bob / path.name, flags) as second:
            fcntl.flock(first, shared)
            fcntl.flock(second, shared)
            with descriptor(bob / path.name, flags) as probe:
                expect_error(contention, fcntl.flock, probe, exclusive)
            fcntl.flock(second, unlock)
            expect_error(contention, fcntl.flock, second, exclusive)
            fcntl.flock(first, unlock)
            fcntl.flock(first, exclusive)
            expect_error(contention, fcntl.flock, second, shared)
            path.rename(alice / rename.name)
            duplicate = os.dup(first)
    try:
        with descriptor(rename, flags) as probe:
            expect_error(contention, fcntl.flock, probe, exclusive)
            expect_error(contention, fcntl.flock, probe, shared)
    finally:
        os.close(duplicate)
    with descriptor(rename, flags) as probe:
        deadline = time.monotonic() + 5
        while True:
            try:
                fcntl.flock(probe, exclusive)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.01)
        fcntl.flock(probe, unlock)
        fcntl.flock(probe, shared)
        fcntl.flock(probe, unlock)


def report(label, operation, samples):
    samples = sorted(sample / 1_000_000 for sample in samples)
    p50 = samples[math.ceil(len(samples) * 0.50) - 1]
    p95 = samples[math.ceil(len(samples) * 0.95) - 1]
    print(f"{label} {operation}, n={len(samples)}, p50={p50:.4f} ms, p95={p95:.4f} ms",
          flush=True)


def warm_read(fd, expected, size=READ_SIZE, offset=0):
    for _ in range(3):
        assert os.pread(fd, size, offset) == expected


def delegated_reads(alice, bob):
    peer = bob / DELEGATED_FILE
    with descriptor(peer, os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, SEED, 0)
        with (descriptor(alice / peer.name, os.O_RDONLY) as reader,
              descriptor(peer, os.O_WRONLY | os.O_APPEND) as appender):
            warm_read(reader, SEED)
            write_at(writer, EDITED, 0)
            warm_read(reader, EDITED)
            os.ftruncate(writer, 8)
            warm_read(reader, EDITED[:8])
            warm_read(reader, b"", offset=8)
            assert os.write(appender, OVERWRITE) == len(OVERWRITE)
            warm_read(reader, OVERWRITE, offset=8)
            replacement = bob / "lease-replacement.bin"
            with descriptor(replacement, os.O_CREAT | os.O_EXCL | os.O_WRONLY) as fd:
                write_at(fd, REPLACEMENT, 0)
                warm_read(reader, EDITED[:8] + OVERWRITE)
                replacement.replace(peer)
                warm_read(reader, EDITED[:8] + OVERWRITE)
                with descriptor(alice / peer.name, os.O_RDONLY) as rebound:
                    warm_read(rebound, REPLACEMENT)
                    warm_read(reader, EDITED[:8] + OVERWRITE)
                os.fsync(fd)


def hot_read_timings(path, label, data):
    samples = []
    with descriptor(path, os.O_RDONLY) as fd:
        warm_read(fd, data)
        for _ in range(128):
            start = time.perf_counter_ns()
            observed = os.pread(fd, READ_SIZE, 0)
            samples.append(time.perf_counter_ns() - start)
            assert observed == data
    report(label, "4 KiB repeated pread on one descriptor", samples)


def conflict_write_timings(reader_path, writer_path, label, data):
    samples = []
    with (descriptor(writer_path, os.O_WRONLY) as writer,
          descriptor(reader_path, os.O_RDONLY) as reader):
        for sequence in range(12):
            updated = bytes([sequence]) * READ_SIZE
            warm_read(reader, data)
            start = time.perf_counter_ns()
            write_at(writer, updated, 0)
            samples.append(time.perf_counter_ns() - start)
            assert os.pread(reader, READ_SIZE, 0) == updated
            data = updated
    report(label, "4 KiB peer pwrite after repeated pread", samples)


def content_matches(root, marker):
    matches = {}
    for directory, _, filenames in os.walk(root):
        for filename in filenames:
            path = Path(directory) / filename
            data = path.read_bytes()
            matches[path.relative_to(root)] = (
                () if b"\x00" in data else
                tuple(line for line, text in enumerate(data.splitlines(), 1) if marker in text)
            )
    return matches


def browse_timings(alice, bob, label):
    marker = b"coordinated browse sample"
    background = b"Repeated synthetic filesystem search input.\n"
    fixture = bob / "browse"
    payloads = (
        (background * 80 + marker + b"\n" + background * 79 + marker + b"\n", (81, 161)),
        (background * 160, ()),
        (bytes(range(256)) * 24 + marker, ()),
        (bytes(range(255, -1, -1)) * 24, ()),
    )
    expected = {}
    for shelf in range(4):
        for group in range(3):
            branch = Path(f"shelf-{shelf}") / f"group-{group}" / "items"
            (fixture / branch).mkdir(parents=True)
            for number, (payload, lines) in enumerate(payloads):
                name = branch / f"entry-{number}.dat"
                (fixture / name).write_bytes(payload)
                expected[name] = lines
    with descriptor(fixture, os.O_RDONLY | os.O_DIRECTORY) as fd:
        os.fsync(fd)

    stat_target = next(iter(expected))
    expected_size = len(payloads[0][0])
    match_count = sum(len(lines) for lines in expected.values())
    roots = [(bob, label)]
    if alice != bob:
        roots = [(bob, f"{label} (validating)"), (alice, f"{label} (delegated)")]
    for root, name in roots:
        path = root / fixture.name / stat_target
        warm_attributes(path, expected_size, False)
        samples = []
        for _ in range(128):
            start = time.perf_counter_ns()
            attributes = path.stat()
            samples.append(time.perf_counter_ns() - start)
            assert stat.S_ISREG(attributes.st_mode) and attributes.st_size == expected_size, path
            assert not attributes.st_mode & stat.S_IXUSR, path
        report(name, "repeated stat of one nested file", samples)

        search_root = root / fixture.name
        assert content_matches(search_root, marker) == expected
        samples = []
        for _ in range(12):
            start = time.perf_counter_ns()
            observed = content_matches(search_root, marker)
            samples.append(time.perf_counter_ns() - start)
            assert observed == expected
        report(name, f"recursive content search of {len(expected)} files, {match_count} matches", samples)


def discovery_timings(alice, bob, label, names):
    path = bob / DIRECTORY
    check_listing(listing(path), names)
    scans = []
    for _ in range(24):
        start = time.perf_counter_ns()
        observed = listing(path)
        scans.append(time.perf_counter_ns() - start)
        check_listing(observed, names)
    report(label, f"open and list {len(names)} directory entries", scans)

    expected = stream_bytes(STREAM_BLOCKS) + STREAM_TAIL
    path = alice / "sequence-timing.bin"
    with descriptor(path, os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, expected, 0)
        os.fsync(writer)
    if alice == bob:
        sequential_timings(path, label, expected, STREAM_DEMAND)
        sequential_timings(path, label, expected, READ_SIZE)
    else:
        sequential_timings(bob / path.name, f"{label} (validating)", expected, STREAM_DEMAND)
        sequential_timings(path, f"{label} (delegated)", expected, READ_SIZE)


def sequential_timings(path, label, expected, demand):
    reads = []
    with descriptor(path, os.O_RDONLY) as reader:
        check_sequence(reader, expected, demand)
    for _ in range(24):
        with descriptor(path, os.O_RDONLY) as reader:
            start = time.perf_counter_ns()
            observed = b"".join(
                os.pread(reader, demand, offset) for offset in range(0, len(expected), demand)
            )
            reads.append(time.perf_counter_ns() - start)
            assert observed == expected
            assert os.pread(reader, demand, len(expected)) == b""
    report(label, f"1 MiB plus 137-byte sequential read via {demand // 1024} KiB pread", reads)


def timings(alice, bob, label, append_samples):
    writes, reads, syncs = [], [], []
    path = alice / "timing.bin"
    with descriptor(path, os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, bytes(READ_SIZE), 0)
        os.fsync(writer)
        with descriptor(bob / path.name, os.O_RDONLY) as peer:
            for sequence in range(1, 33):
                data = bytes([sequence]) * READ_SIZE
                start = time.perf_counter_ns()
                write_at(writer, data, 0)
                writes.append(time.perf_counter_ns() - start)
                start = time.perf_counter_ns()
                observed = os.pread(peer, len(data), 0)
                reads.append(time.perf_counter_ns() - start)
                assert observed == data
                start = time.perf_counter_ns()
                os.fsync(writer)
                syncs.append(time.perf_counter_ns() - start)
    report(label, "4 KiB pwrite", writes)
    report(label, "4 KiB peer pread after write", reads)
    report(label, "4 KiB fsync after write", syncs)
    report(label, "32-byte concurrent O_APPEND write", append_samples)
    if alice != bob:
        hot_read_timings(bob / path.name, f"{label} (validating)", data)
        label = f"{label} (delegated)"
    hot_read_timings(path, label, data)
    conflict_write_timings(path, bob / path.name, label, data)


def exercise(alice, bob, label=None, project=None):
    revision = offsets(alice, bob, project)
    append_samples = appends(alice, bob)
    append_flag_changes(alice, bob)
    exclusive_creation(alice, bob)
    rename_and_unlink(alice, bob)
    advisory_locks(alice, bob)
    names = metadata_edits(alice, bob)
    if project:
        live_permissions(alice, bob)
    sequential_changes(alice, bob)
    if label:
        discovery_timings(alice, bob, label, names)
        browse_timings(alice, bob, label)
        timings(alice, bob, label, append_samples)
    return revision


def initialize(bucket):
    import boto3
    from botocore.config import Config

    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["AWS_ENDPOINT_URL"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=3, read_timeout=10),
    )
    s3.create_bucket(Bucket=bucket)


def publication_relay(upstream_port, work):
    upstream_url = f"http://127.0.0.1:{upstream_port}"

    class Relay(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        timeout = 5

        def log_message(self, *_):
            pass

        def forward(self):
            if not self.path.startswith(f"{upstream_url}/"):
                self.send_error(400, "Unexpected publication relay destination")
                return
            path = self.path.removeprefix(upstream_url)
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            if self.command == "PUT" and (work / "refuse-publications").exists():
                self.send_error(403, "Publication refused")
                (work / "publication-refused").touch()
                return

            headers = {
                key: value for key, value in self.headers.items()
                if key.lower() not in {"connection", "expect"}
            }
            with closing(HTTPConnection("127.0.0.1", upstream_port, timeout=5)) as upstream:
                upstream.request(self.command, path, body=body or None, headers=headers)
                with upstream.getresponse() as response:
                    data = response.read()
                    self.send_response_only(response.status)
                    for key, value in response.getheaders():
                        if key.lower() not in {"connection", "content-length", "transfer-encoding"}:
                            self.send_header(key, value)
                    size = response.getheader("Content-Length", "0") if self.command == "HEAD" else len(data)
                    self.send_header("Content-Length", str(size))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(data)
                    self.close_connection = True

        do_GET = do_HEAD = do_PUT = forward

    with ThreadingHTTPServer(("127.0.0.1", 0), Relay) as server:
        print(f"http://127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()


def restart_checkpoint(alice, bob, coordinator, work):
    directory = bob / METADATA_CHECKPOINT
    directory.mkdir()
    before, after = (directory / name for name in (METADATA_BEFORE, METADATA_AFTER))
    before.write_bytes(METADATA_BASE)
    with descriptor(directory, os.O_RDONLY | os.O_DIRECTORY) as fd:
        os.fsync(fd)
    peer = alice / METADATA_CHECKPOINT
    assert (peer / before.name).read_bytes() == METADATA_BASE
    check_attributes(peer / before.name, len(METADATA_BASE), False)
    expect_error({errno.ENOENT}, (peer / after.name).stat)
    with descriptor(alice / "recovered.bin", os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, RECOVERY_BASE, 0)
        os.fsync(writer)
        assert (bob / "recovered.bin").read_bytes() == RECOVERY_BASE
        (work / "refuse-publications").touch()
        write_at(writer, RECOVERED, 0)
        warm_attributes(peer / before.name, len(METADATA_BASE), False)
        before.rename(after)
        expect_error({errno.ENOENT}, (peer / before.name).stat)
        warm_attributes(peer / after.name, len(METADATA_BASE), False)
        after.chmod(0o700)
        with descriptor(after, os.O_WRONLY) as fd:
            warm_attributes(peer / after.name, len(METADATA_BASE), True)
            os.ftruncate(fd, 0)
            write_at(fd, METADATA_RECOVERED, 0)
        check_checkpoint_metadata(alice)
    deadline = time.monotonic() + 10
    while not (work / "publication-refused").exists():
        if time.monotonic() >= deadline:
            raise AssertionError("Coordinator never attempted publication after the checkpoint")
        time.sleep(0.01)
    print("Observed a refused publication before coordinator SIGKILL.", flush=True)
    os.kill(coordinator, signal.SIGKILL)


def check_checkpoint_metadata(root):
    directory = root / METADATA_CHECKPOINT
    check_listing(listing(directory), {METADATA_AFTER})
    expect_error({errno.ENOENT}, (directory / METADATA_BEFORE).stat)
    path = directory / METADATA_AFTER
    check_attributes(path, len(METADATA_RECOVERED), True)
    assert path.read_bytes() == METADATA_RECOVERED


def verify_publication(binary, uri):
    assert cli(binary, uri, "cat", "recovered.bin") == RECOVERY_BASE
    assert cli(binary, uri, "cat", f"{METADATA_CHECKPOINT}/{METADATA_BEFORE}") == METADATA_BASE


def verify_restart(alice, bob, binary, uri, first_revision):
    for root in (alice, bob):
        assert (root / "offsets.bin").read_bytes() == EDITED
        assert (root / "after" / "target.bin").read_bytes() == REPLACEMENT
        assert (root / "recovered.bin").read_bytes() == RECOVERED
        check_records(root / "records.bin")
        check_checkpoint_metadata(root)
    with descriptor(alice / METADATA_CHECKPOINT, os.O_RDONLY | os.O_DIRECTORY) as fd:
        os.fsync(fd)
    assert cli(binary, uri, "cat", f"{METADATA_CHECKPOINT}/{METADATA_AFTER}") == METADATA_RECOVERED
    with descriptor(bob / "recovered.bin", os.O_RDONLY) as fd:
        os.fsync(fd)
    assert cli(binary, uri, "cat", "recovered.bin") == RECOVERED
    assert cli(binary, uri, "cat", "offsets.bin", "--revision", first_revision) == SEED
    history = json.loads(cli(binary, uri, "log"))
    revisions = [entry["revision"] for entry in history]
    assert revisions == sorted(set(revisions), reverse=True) and revisions[0] > int(first_revision)


def disconnect_delegation(alice, coordinator):
    disconnected = {errno.EIO, errno.ENOTCONN}
    reader = os.open(alice / DELEGATED_FILE, os.O_RDONLY)
    try:
        warm_read(reader, REPLACEMENT)
        os.kill(coordinator, signal.SIGKILL)
        while True:
            try:
                assert os.pread(reader, READ_SIZE, 0) == REPLACEMENT
            except OSError as error:
                if error.errno not in disconnected:
                    raise
                break
            time.sleep(0.01)
        expect_error(disconnected, os.pread, reader, READ_SIZE, 0)
    finally:
        try:
            os.close(reader)
        except OSError as error:
            if error.errno not in disconnected:
                raise


def verify_delegation_restart(alice, bob):
    for root in (alice, bob):
        check_checkpoint_metadata(root)
    with descriptor(bob / DELEGATED_FILE, os.O_RDWR) as writer:
        assert os.pread(writer, READ_SIZE, 0) == REPLACEMENT
        write_at(writer, OVERWRITE, 0)
    with descriptor(alice / DELEGATED_FILE, os.O_RDONLY) as reader:
        warm_read(reader, OVERWRITE + REPLACEMENT[len(OVERWRITE):])


if __name__ == "__main__":
    phase, *args = sys.argv[1:]
    if phase == "init":
        initialize(*args)
    elif phase == "publication-relay":
        publication_relay(int(args[0]), Path(args[1]))
    elif phase == "native":
        root = Path(args[0])
        exercise(root, root, "Native ext4")
    else:
        alice, bob = (Path(root) for root in args[:2])
        match phase:
            case "exercise":
                binary, uri, mode, checkpoint = args[2:]
                label = "Local coordinated FUSE" if mode == "bench" else None
                revision = exercise(alice, bob, label, (binary, uri))
                Path(checkpoint).write_text(str(revision), encoding="ascii")
            case "direct":
                direct_files(alice, bob, *args[2:])
            case "direct-unavailable":
                binary, socket = args[2:]
                direct(binary, socket, "cat", "offsets.bin", status=2)
                direct(binary, socket, "search", "journal", status=2)
            case "checkpoint":
                restart_checkpoint(alice, bob, int(args[2]), Path(args[3]))
            case "published":
                verify_publication(*args[2:])
            case "fenced":
                for root in (alice, bob):
                    path = root / "offsets.bin"
                    assert not os.access(path, os.R_OK), path
                    expect_error({errno.EIO, errno.ENOTCONN}, path.read_bytes)
            case "verify":
                verify_restart(alice, bob, *args[2:])
            case "delegated-reads":
                delegated_reads(alice, bob)
            case "disconnect-delegation":
                disconnect_delegation(alice, int(args[2]))
            case "verify-delegation-restart":
                verify_delegation_restart(alice, bob)
            case _:
                raise ValueError(f"Unknown phase {phase!r}")
