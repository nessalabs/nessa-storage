import errno
import json
import math
import os
import random
import subprocess
import sys
import time
from pathlib import Path

COVER = "scene/cards/cover.bin"
CONFLICT = f"{COVER}.conflict-bob"
ALICE_CARD = "scene/cards/alice.bin"
BOB_CARD = "scene/cards/bob.bin"
EMPTY = "scene/empty"
SNAPSHOT_CREATED = "scene/cards/new-revision.bin"
SEED = b"original\x00\xff"
ALICE_EDIT = b"alice!\x00\x01\x02\x03"
BOB_EDIT = b"bob!!!\xff\xfe\xfd\xfc"
REPLACEMENT = b"replacement\x00\xff\n"
FORK_EDIT = b"fork build\x00\x80"
PARENT_EDIT = b"new parent\x00\xff"


def eventually(description, condition):
    deadline = time.monotonic() + 5
    while True:
        try:
            if condition():
                return
        except FileNotFoundError:
            pass
        if time.monotonic() >= deadline:
            raise AssertionError(f"Timed out waiting for {description}")
        time.sleep(0.005)


def expect_bytes(root, relative_path, data):
    path = root / relative_path
    eventually(f"{path} to contain {data[:32]!r} ({len(data)} bytes)",
               lambda: path.read_bytes() == data)


def expect_absent(root, relative_path):
    path = root / relative_path
    eventually(f"{path} to be deleted", lambda: not path.exists())


def run_cli(binary, command, uri, *args):
    return subprocess.run(
        [binary, "project", command, uri, *args],
        stdout=subprocess.PIPE, check=True, timeout=12,
    ).stdout


def report(label, samples):
    ordered = sorted(samples)
    p50 = ordered[math.ceil(len(ordered) * 0.50) - 1]
    p95 = ordered[math.ceil(len(ordered) * 0.95) - 1]
    print(f"{label} (n={len(ordered)}): p50={p50:.4f} ms p95={p95:.4f} ms", flush=True)


def elapsed_ms(start):
    return (time.perf_counter_ns() - start) / 1_000_000


def time_reads(path, data):
    samples = []
    with path.open("rb") as file:
        assert os.pread(file.fileno(), len(data), 0) == data, path
        for _ in range(100):
            start = time.perf_counter_ns()
            observed = os.pread(file.fileno(), len(data), 0)
            samples.append(elapsed_ms(start))
            assert observed == data, path
    return samples


def time_saves(path, peer=None):
    warm = b"\xff" * 4096
    assert path.write_bytes(warm) == len(warm), path
    if peer is not None:
        expect_bytes(peer.parent, peer.name, warm)
    saves = []
    visibility = []
    for sample in range(20):
        data = bytes([sample]) * 4096
        start = time.perf_counter_ns()
        written = path.write_bytes(data)
        saved = time.perf_counter_ns()
        saves.append((saved - start) / 1_000_000)
        assert written == len(data), path
        if peer is not None:
            expect_bytes(peer.parent, peer.name, data)
            visibility.append(elapsed_ms(saved))
    return data, saves, visibility


def measure(work, alice, bob):
    local = work / "timing.bin"
    mounted = alice / "timing.bin"
    peer = bob / mounted.name
    data, local_saves, _ = time_saves(local)
    _, project_saves, visibility = time_saves(mounted, peer)
    report("Local hot 4 KiB pread", time_reads(local, data))
    report("Project hot 4 KiB pread", time_reads(peer, data))
    report("Local 4 KiB write and close", local_saves)
    report("Project 4 KiB write and close", project_saves)
    report("Project close to peer-visible 4 KiB", visibility)
    mounted.unlink()
    expect_absent(bob, mounted.name)


def check_final_tree(root):
    expect_bytes(root, COVER, ALICE_EDIT)
    expect_bytes(root, CONFLICT, BOB_EDIT)
    expect_bytes(root, ALICE_CARD, REPLACEMENT)
    expect_absent(root, BOB_CARD)
    expect_absent(root, EMPTY)
    expect_absent(root, "timing.bin")
    assert {entry.name for entry in (root / "scene/cards").iterdir()} == {
        Path(COVER).name, Path(CONFLICT).name, Path(ALICE_CARD).name,
    }, root


def exercise_chunk_conflict(alice, bob, binary, uri):
    filename = "chunk-edits.bin"
    conflict = f"{filename}.conflict-bob"
    chunk_size = 64 * 1024
    seed = random.Random(0).randbytes(3 * chunk_size + 37)
    alice_offset = chunk_size - 3
    alice_patch = b"alice\x00\xff"
    bob_offset = 2 * chunk_size + 17
    bob_patch = b"bob\xff\x00"
    alice_bytes = seed[:alice_offset] + alice_patch + seed[alice_offset + len(alice_patch):]
    bob_bytes = seed[:bob_offset] + bob_patch + seed[bob_offset + len(bob_patch):]

    with (alice / filename).open("wb", buffering=0) as writer:
        assert writer.write(seed) == len(seed)
        os.fsync(writer.fileno())
    [base] = json.loads(run_cli(binary, "log", uri, "--limit", "1"))
    expect_bytes(bob, filename, seed)

    with (bob / filename).open("r+b", buffering=0) as bob_writer:
        with (alice / filename).open("r+b", buffering=0) as alice_writer:
            assert bob_writer.read() == alice_writer.read() == seed
            assert os.pwrite(alice_writer.fileno(), alice_patch, alice_offset) == len(alice_patch)
            os.fsync(alice_writer.fileno())
            [alice_save] = json.loads(run_cli(binary, "log", uri, "--limit", "1"))
            expect_bytes(bob, filename, alice_bytes)
        assert os.pwrite(bob_writer.fileno(), bob_patch, bob_offset) == len(bob_patch)
        os.fsync(bob_writer.fileno())
        for root in (alice, bob):
            expect_bytes(root, filename, alice_bytes)
            expect_bytes(root, conflict, bob_bytes)

    assert run_cli(binary, "cat", uri, filename, "--revision", str(base["revision"])) == seed
    assert run_cli(binary, "cat", uri, filename, "--revision", str(alice_save["revision"])) == alice_bytes

    for relative_path in (filename, conflict):
        (alice / relative_path).unlink()
        expect_absent(bob, relative_path)
    print("Both mounts preserved divergent byte ranges and CLI history returned both revisions.", flush=True)


def exercise(work, binary, uri):
    alice, bob = work / "alice", work / "bob"
    assert json.loads(run_cli(binary, "log", uri)) == []
    (alice / "scene/cards").mkdir(parents=True)
    (alice / EMPTY).mkdir()
    eventually("the nested directories on Bob", lambda: (bob / "scene/cards").is_dir()
               and (bob / EMPTY).is_dir())

    with (alice / COVER).open("wb", buffering=0) as writer:
        assert writer.write(SEED) == len(SEED)
        os.fsync(writer.fileno())
        assert run_cli(binary, "cat", uri, COVER) == SEED
    expect_bytes(bob, COVER, SEED)
    [seed] = json.loads(run_cli(binary, "log", uri, "--limit", "1"))
    assert seed["author"] == "alice", seed

    with (alice / ALICE_CARD).open("wb", buffering=0) as alice_writer:
        with (bob / BOB_CARD).open("wb", buffering=0) as bob_writer:
            assert alice_writer.write(b"alice card\n") == len(b"alice card\n")
            assert bob_writer.write(b"bob card\n") == len(b"bob card\n")
    for root in (alice, bob):
        expect_bytes(root, ALICE_CARD, b"alice card\n")
        expect_bytes(root, BOB_CARD, b"bob card\n")

    with (bob / COVER).open("r+b", buffering=0) as bob_writer:
        with (alice / COVER).open("r+b", buffering=0) as alice_writer:
            assert bob_writer.read() == alice_writer.read() == SEED
            alice_writer.seek(0)
            assert alice_writer.write(ALICE_EDIT) == len(ALICE_EDIT)
        expect_bytes(bob, COVER, ALICE_EDIT)
        bob_writer.seek(0)
        assert bob_writer.write(BOB_EDIT) == len(BOB_EDIT)

    for root in (alice, bob):
        expect_bytes(root, COVER, ALICE_EDIT)
        expect_bytes(root, CONFLICT, BOB_EDIT)
    history = json.loads(run_cli(binary, "log", uri))
    revisions = [item["revision"] for item in history]
    assert revisions == sorted(set(revisions), reverse=True), history
    assert history[0]["author"] == "bob" and seed in history, history
    assert run_cli(binary, "cat", uri, COVER, "--revision", str(seed["revision"])) == SEED
    assert run_cli(binary, "cat", uri, COVER) == ALICE_EDIT
    assert run_cli(binary, "cat", uri, CONFLICT) == BOB_EDIT
    print("Both mounts preserved the common-base edits and CLI history returned the original bytes.", flush=True)

    swap = alice / "scene/cards/.swap"
    swap.write_bytes(REPLACEMENT)
    os.replace(swap, alice / ALICE_CARD)
    expect_bytes(bob, ALICE_CARD, REPLACEMENT)
    expect_absent(bob, "scene/cards/.swap")
    (bob / BOB_CARD).unlink()
    (bob / EMPTY).rmdir()
    expect_absent(alice, BOB_CARD)
    expect_absent(alice, EMPTY)
    exercise_chunk_conflict(alice, bob, binary, uri)
    measure(work, alice, bob)


def exercise_snapshot(work, binary, uri):
    pinned = work / "snapshot" / COVER
    assert pinned.read_bytes() == ALICE_EDIT
    missing = work / "snapshot" / SNAPSHOT_CREATED
    for _ in range(3):
        assert not missing.exists(), missing

    with (work / "alice" / COVER).open("wb", buffering=0) as writer:
        assert writer.write(REPLACEMENT) == len(REPLACEMENT)
        os.fsync(writer.fileno())
    assert run_cli(binary, "cat", uri, COVER) == REPLACEMENT
    write_and_sync(work / "alice" / SNAPSHOT_CREATED, SEED)
    assert pinned.read_bytes() == ALICE_EDIT
    assert not missing.exists(), missing

    try:
        pinned.open("r+b").close()
    except OSError as error:
        assert error.errno == errno.EROFS, error
    else:
        raise AssertionError(f"Snapshot allowed a writable open: {pinned}")


def check_new_snapshot(work):
    assert (work / "snapshot" / SNAPSHOT_CREATED).read_bytes() == SEED
    (work / "alice" / SNAPSHOT_CREATED).unlink()


def write_and_sync(path, data):
    with path.open("wb", buffering=0) as writer:
        assert writer.write(data) == len(data)
        os.fsync(writer.fileno())


def check_fork(work, binary, uri, *fork):
    assert (work / "fork" / COVER).read_bytes() == FORK_EDIT
    assert run_cli(binary, "cat", uri, COVER, *fork) == FORK_EDIT
    assert run_cli(binary, "cat", uri, COVER, *fork, "--revision", fork[-1]) == ALICE_EDIT
    assert run_cli(binary, "cat", uri, COVER) == PARENT_EDIT
    for author in ("alice", "bob"):
        expect_bytes(work / author, COVER, PARENT_EDIT)


def exercise_fork(work, binary, uri, *fork):
    writable = work / "fork" / COVER
    assert writable.read_bytes() == ALICE_EDIT
    assert run_cli(binary, "cat", uri, COVER, *fork) == ALICE_EDIT
    assert run_cli(binary, "cat", uri, COVER) == REPLACEMENT

    write_and_sync(writable, FORK_EDIT)
    assert run_cli(binary, "cat", uri, COVER, *fork) == FORK_EDIT
    assert run_cli(binary, "cat", uri, COVER) == REPLACEMENT
    write_and_sync(work / "alice" / COVER, PARENT_EDIT)
    check_fork(work, binary, uri, *fork)


if __name__ == "__main__":
    phase, directory, *args = sys.argv[1:]
    work = Path(directory)
    if phase == "exercise":
        exercise(work, *args)
    elif phase == "remount":
        for author in ("alice", "bob"):
            check_final_tree(work / author)
    elif phase == "snapshot":
        exercise_snapshot(work, *args)
    elif phase == "snapshot-new-revision":
        check_new_snapshot(work)
    elif phase == "fork":
        exercise_fork(work, *args)
    elif phase == "fork-remount":
        check_fork(work, *args)
        print("The writable fork remounted with its own edits and retained its pinned base.", flush=True)
    else:
        raise ValueError(f"Unknown phase {phase!r}")
