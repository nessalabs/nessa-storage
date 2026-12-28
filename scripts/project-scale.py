import argparse
import json
import math
import os
from pathlib import Path
import random
import stat
import struct
import subprocess
from time import perf_counter_ns

U64 = struct.Struct("<Q")
OPEN_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
OPEN_WRITE = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK


def report(phase, **values):
    print(json.dumps({"phase": phase, **values}), flush=True)


def elapsed(start):
    return (perf_counter_ns() - start) / 1_000_000


def timings(phase, samples):
    ordered = sorted(samples)
    count = len(ordered)
    report(phase, count=count, p50_ms=ordered[math.ceil(0.5 * count) - 1],
           p95_ms=ordered[math.ceil(0.95 * count) - 1])


def name(index):
    return f"f{index:06d}"


def fixture_path(args):
    path = args.path
    work = path.parent
    expected = "project" if args.mode == "fuse" else "native"
    assert path.name == expected and path == path.resolve(), path
    assert work.name.startswith("nessa-storage-scale."), work
    info = work.stat()
    assert stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid(), work
    assert stat.S_IMODE(info.st_mode) == 0o700, work
    if args.mode == "fuse":
        filesystem = subprocess.check_output(
            ["findmnt", "-n", "-o", "FSTYPE,SOURCE", "--mountpoint", str(path)],
            text=True,
        ).split()
        assert (len(filesystem) == 2 and filesystem[0].split(".")[0] == "fuse"
                and filesystem[1] == "nessa-storage-project"), filesystem
    else:
        target = work if args.action == "setup-native" else path
        filesystem = subprocess.check_output(
            ["findmnt", "-n", "-o", "FSTYPE", "--target", str(target)], text=True,
        ).split()
        assert len(filesystem) == 1 and not filesystem[0].startswith("fuse"), filesystem
    if args.journal is not None:
        assert args.mode == "fuse" and args.journal.parent == work, args.journal
    if args.pid is not None:
        assert args.mode == "fuse" and args.pid > 0, args.pid
    report("filesystem", mode=args.mode, fstype=filesystem[0], files=args.count)
    return path


def setup_native(path, count):
    path.mkdir(mode=0o700)
    start = perf_counter_ns()
    for index in range(count):
        with (path / name(index)).open("xb", buffering=0) as file:
            assert file.write(U64.pack(index)) == U64.size, index
    report("setup_native", files=count, bytes_per_file=U64.size, ms=elapsed(start))


def enumerate_directory(path, count):
    start = perf_counter_ns()
    with os.scandir(path) as entries:
        next(entries)
        first = elapsed(start)
    report("directory_first_entry", ms=first)

    seen = bytearray((count + 7) // 8)
    total = 0
    start = perf_counter_ns()
    with os.scandir(path) as entries:
        for entry in entries:
            filename = entry.name
            assert (len(filename) == 7 and filename[0] == "f"
                    and filename.isascii() and filename[1:].isdigit()), filename
            index = int(filename[1:])
            assert index < count, filename
            byte_index, bit_index = divmod(index, 8)
            mask = 1 << bit_index
            assert not seen[byte_index] & mask, filename
            seen[byte_index] |= mask
            total += 1
    assert total == count, (total, count)
    report("directory_full_verified", files=total, ms=elapsed(start))


def read_file(directory, index, for_edit=False):
    fd = os.open(name(index), OPEN_READ, dir_fd=directory)
    try:
        if for_edit:
            info = os.fstat(fd)
            assert stat.S_ISREG(info.st_mode) and info.st_nlink == 1, name(index)
        return os.read(fd, U64.size + 1)
    finally:
        os.close(fd)


def measure_reads(directory, indices, hot):
    samples = []
    for index in indices:
        start = perf_counter_ns()
        observed = read_file(directory, index)
        samples.append(elapsed(start))
        assert observed == U64.pack(index), name(index)
    timings("random_open_read_close", samples)

    expected = U64.pack(hot)
    samples = []
    fd = os.open(name(hot), OPEN_READ, dir_fd=directory)
    try:
        assert os.pread(fd, U64.size, 0) == expected, name(hot)
        for _ in range(1000):
            start = perf_counter_ns()
            observed = os.pread(fd, U64.size, 0)
            samples.append(elapsed(start))
            assert observed == expected, name(hot)
    finally:
        os.close(fd)
    timings("hot_pread", samples)


def measure_edits(directory, indices, count, sync, phase):
    samples = []
    for index in indices:
        contents = U64.pack(count + index)
        start = perf_counter_ns()
        fd = os.open(name(index), OPEN_WRITE, dir_fd=directory)
        try:
            assert os.pwrite(fd, contents, 0) == U64.size, name(index)
            if sync is not None:
                sync(fd)
        finally:
            os.close(fd)
        samples.append(elapsed(start))
    timings(phase, samples)


def metrics(args, phase):
    values = {}
    if args.journal is not None:
        try:
            info = args.journal.lstat()
        except FileNotFoundError:
            values["journal_bytes"] = 0
        else:
            assert stat.S_ISREG(info.st_mode), args.journal
            values["journal_bytes"] = info.st_size
    if args.pid is not None:
        status = Path("/proc") / str(args.pid) / "status"
        peak = next(line.split() for line in status.read_text().splitlines()
                    if line.startswith("VmHWM:"))
        assert peak[2] == "kB", peak
        values["daemon_peak_rss_kib"] = int(peak[1])
    if values:
        report(phase, **values)


def run(args, path, directory):
    chosen = random.Random(0xF5B3).sample(range(args.count), 80)
    serial, durable = chosen[65:77], chosen[77:]
    if args.action == "verify":
        for index in serial + durable:
            assert read_file(directory, index) == U64.pack(args.count + index), name(index)
        report("changed_content_verified", files=len(serial) + len(durable))
        return

    metrics(args, "before_reads")
    measure_reads(directory, chosen[:64], chosen[64])
    enumerate_directory(path, args.count)
    for index in serial + durable:
        assert read_file(directory, index, for_edit=True) == U64.pack(index), name(index)
    metrics(args, "before_edits")
    if args.mode == "native":
        measure_edits(directory, serial, args.count, os.fdatasync, "edit_fdatasync_close")
    else:
        measure_edits(directory, serial, args.count, None, "edit_journal_close")
    metrics(args, "after_serial_edits")
    fd = os.open(name(serial[-1]), OPEN_WRITE, dir_fd=directory)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    metrics(args, "after_off_timed_fsync")
    measure_edits(directory, durable, args.count, os.fsync, "edit_fsync_close")
    metrics(args, "after_timed_fsyncs")


def main():
    if not __debug__:
        raise SystemExit("The project scale benchmark requires Python assertions")
    parser = argparse.ArgumentParser(description="Measure a disposable wide project fixture.")
    parser.add_argument("action", choices=("setup-native", "measure", "verify"))
    parser.add_argument("--mode", choices=("native", "fuse"))
    parser.add_argument("--path", required=True, type=Path)
    parser.add_argument("--count", required=True, type=int)
    parser.add_argument("--journal", type=Path)
    parser.add_argument("--pid", type=int)
    args = parser.parse_args()
    if not 1000 <= args.count <= 1_000_000:
        parser.error("--count must be between 1000 and 1000000")
    if args.action == "setup-native":
        if args.mode not in (None, "native"):
            parser.error("setup-native requires native mode")
        args.mode = "native"
    elif args.mode is None:
        parser.error("--mode is required for measure and verify")
    path = fixture_path(args)
    if args.action == "setup-native":
        setup_native(path, args.count)
        return
    directory = os.open(path, OPEN_READ | os.O_DIRECTORY)
    try:
        run(args, path, directory)
    finally:
        os.close(directory)


if __name__ == "__main__":
    main()
