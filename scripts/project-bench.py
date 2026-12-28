import math
import os
import random
import subprocess
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

PAGE = 4096
SEED_BYTES = 8 * 1024 * 1024
EDIT_COUNT = 24
FILE_COUNT = 256
READ_COUNT = 128
READ_OFFSET = 113 * PAGE
LARGE_FILE = "large.bin"


def fixtures():
    random_bytes = random.Random(2981)
    seed = random_bytes.randbytes(SEED_BYTES)
    edits = [
        (page * PAGE, random_bytes.randbytes(PAGE))
        for page in random_bytes.sample(range(SEED_BYTES // PAGE), 1 + 2 * EDIT_COUNT)
    ]
    files = {
        f"{mode}-{index:03}.bin": random_bytes.randbytes(PAGE)
        for mode in ("close", "fsync")
        for index in range(FILE_COUNT)
    }
    return seed, edits, files


def elapsed(start):
    return (time.perf_counter_ns() - start) / 1_000_000


def report(label, samples):
    ordered = sorted(samples)
    p50 = ordered[math.ceil(0.50 * len(ordered)) - 1]
    p95 = ordered[math.ceil(0.95 * len(ordered)) - 1]
    print(f"{label} (n={len(ordered)}): p50={p50:.4f} ms p95={p95:.4f} ms", flush=True)


def measure_reads(path, expected, label, reads=1, warm=False, fadvise=False):
    target = expected[READ_OFFSET:READ_OFFSET + PAGE]
    samples = []
    with path.open("rb", buffering=0) as file:
        fd = file.fileno()
        if fadvise:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        if warm:
            assert os.pread(fd, PAGE, READ_OFFSET) == target, path
        for _ in range(reads):
            start = time.perf_counter_ns()
            observed = os.pread(fd, PAGE, READ_OFFSET)
            samples.append(elapsed(start))
            assert observed == target, path
    report(label, samples)


def measure_edits(path, edits, expected, label, durable=False, journal=None):
    totals = []
    syncs = []
    previous = None
    growth_bytes = 0
    if journal is not None:
        assert not journal.exists(), f"{journal} must be clear before the close burst"
    for offset, data in edits:
        start = time.perf_counter_ns()
        with path.open("r+b", buffering=0) as file:
            assert os.pwrite(file.fileno(), data, offset) == PAGE, path
            if durable:
                sync_start = time.perf_counter_ns()
                os.fsync(file.fileno())
                syncs.append(elapsed(sync_start))
        totals.append(elapsed(start))
        if journal is not None:
            current = journal.stat()
            if previous is not None and current.st_ino == previous.st_ino:
                assert current.st_size >= previous.st_size, journal
                growth_bytes += current.st_size - previous.st_size
            else:
                growth_bytes += current.st_size
            previous = current
        expected[offset:offset + PAGE] = data
    report(label, totals)
    if durable:
        report(f"{label} (fsync only)", syncs)
    if previous is not None:
        print(
            f"{label} journal logical growth: {growth_bytes} bytes cumulative, "
            f"{previous.st_size} bytes final",
            flush=True,
        )


def sync_directory(root):
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def measure_creates(root, files, mode, label):
    durable = mode == "fsync"
    samples = []
    start = time.perf_counter_ns()
    for name, data in files.items():
        if not name.startswith(f"{mode}-"):
            continue
        file_start = time.perf_counter_ns()
        with (root / name).open("xb", buffering=0) as file:
            assert file.write(data) == PAGE, name
            if durable:
                os.fsync(file.fileno())
        samples.append(elapsed(file_start))
    burst = elapsed(start)
    report(f"{label} 4 KiB create + write + {mode}", samples)
    print(f"{label} {mode} create burst: {burst:.3f} ms", flush=True)
    sync_directory(root)


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["AWS_ENDPOINT_URL"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=3, read_timeout=10),
    )


def cli(binary, uri, command, *args):
    return subprocess.run(
        [binary, "project", command, uri, *args],
        check=True, stdout=subprocess.PIPE, timeout=30,
    ).stdout


def revision_size(s3, bucket, prefix, revision):
    key = f"{prefix}/.nessa/revisions/{2**64 - 1 - revision:020}"
    return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]


def verify_tree(root, expected, files):
    assert {path.name for path in root.iterdir()} == files.keys() | {LARGE_FILE}, root
    assert (root / LARGE_FILE).read_bytes() == expected, root
    for name, data in files.items():
        assert (root / name).read_bytes() == data, root / name


def exercise(root, label, remote=None, journal=None):
    seed, edits, files = fixtures()
    expected = bytearray(seed)
    path = root / LARGE_FILE
    with path.open("xb", buffering=0) as file:
        assert file.write(seed) == len(seed), path
        os.fsync(file.fileno())
    measure_reads(path, seed, f"{label} hot 4 KiB pread", READ_COUNT, warm=True)

    measure_edits(path, edits[:1], expected, f"{label} first 4 KiB patch + fsync", durable=True)
    if remote is not None:
        s3, bucket, prefix = remote
        print(f"Project seed revision object: {revision_size(s3, bucket, prefix, 1)} bytes", flush=True)
        print(f"Project first patch revision object: {revision_size(s3, bucket, prefix, 2)} bytes", flush=True)

    measure_edits(
        path, edits[1:1 + EDIT_COUNT], expected, f"{label} 4 KiB patch + close", journal=journal,
    )
    with path.open("r+b", buffering=0) as file:
        os.fsync(file.fileno())
    measure_edits(path, edits[1 + EDIT_COUNT:], expected, f"{label} 4 KiB patch + fsync", durable=True)

    for mode in ("close", "fsync"):
        measure_creates(root, files, mode, label)
    if remote is None:
        measure_reads(path, expected, f"{label} first 4 KiB pread after page-cache eviction hint", fadvise=True)
        verify_tree(root, expected, files)


def remount(root, binary, uri):
    seed, edits, files = fixtures()
    expected = bytearray(seed)
    for offset, data in edits:
        expected[offset:offset + PAGE] = data
    measure_reads(root / LARGE_FILE, expected, "Project first 4 KiB pread after remount")
    verify_tree(root, expected, files)
    assert cli(binary, uri, "cat", LARGE_FILE, "--revision", "1") == seed
    offset, data = edits[0]
    assert cli(binary, uri, "cat", LARGE_FILE, "--revision", "2") == (
        seed[:offset] + data + seed[offset + len(data):]
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("The project benchmark requires Python assertions")
    phase, directory, binary, uri = sys.argv[1:]
    work = Path(directory)
    bucket, prefix = uri.removeprefix("s3://").split("/", 1)
    if phase == "init":
        s3_client().create_bucket(Bucket=bucket)
    elif phase == "native":
        exercise(work / "native", "Native")
    elif phase == "project":
        exercise(
            work / "project", "Project", remote=(s3_client(), bucket, prefix),
            journal=work / "bench.pending",
        )
    elif phase == "remount":
        remount(work / "project", binary, uri)
    else:
        raise ValueError(f"Unknown phase {phase!r}")
