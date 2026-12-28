import errno
import fcntl
import json
import math
import os
import signal
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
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
    if label:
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


def restart_checkpoint(alice, bob, coordinator, container):
    with descriptor(alice / "recovered.bin", os.O_CREAT | os.O_EXCL | os.O_RDWR) as writer:
        write_at(writer, RECOVERY_BASE, 0)
        os.fsync(writer)
        assert (bob / "recovered.bin").read_bytes() == RECOVERY_BASE
        subprocess.run(["docker", "pause", container], check=True, stdout=subprocess.DEVNULL, timeout=10)
        write_at(writer, RECOVERED, 0)
    os.kill(coordinator, signal.SIGKILL)


def verify_restart(alice, bob, binary, uri, first_revision):
    for root in (alice, bob):
        assert (root / "offsets.bin").read_bytes() == EDITED
        assert (root / "after" / "target.bin").read_bytes() == REPLACEMENT
        assert (root / "recovered.bin").read_bytes() == RECOVERED
        check_records(root / "records.bin")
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
    with descriptor(bob / DELEGATED_FILE, os.O_RDWR) as writer:
        assert os.pread(writer, READ_SIZE, 0) == REPLACEMENT
        write_at(writer, OVERWRITE, 0)
    with descriptor(alice / DELEGATED_FILE, os.O_RDONLY) as reader:
        warm_read(reader, OVERWRITE + REPLACEMENT[len(OVERWRITE):])


if __name__ == "__main__":
    phase, *args = sys.argv[1:]
    if phase == "init":
        initialize(*args)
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
            case "checkpoint":
                restart_checkpoint(alice, bob, int(args[2]), args[3])
            case "published":
                assert cli(*args[2:], "cat", "recovered.bin") == RECOVERY_BASE
            case "fenced":
                expect_error({errno.EIO, errno.ENOTCONN}, (alice / "offsets.bin").read_bytes)
                expect_error({errno.EIO, errno.ENOTCONN}, (bob / "offsets.bin").read_bytes)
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
