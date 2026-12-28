#!/usr/bin/env bash
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

[[ $(uname -s) == Linux ]] || fail 'This benchmark requires Linux.'
for command in cargo docker findmnt fusermount3 mountpoint python3 timeout curl; do
    command -v "$command" >/dev/null || fail "Missing command: $command"
done
[[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || fail 'A usable /dev/fuse is required.'
files=${NESSA_SCALE_FILES:-10000}
[[ $files =~ ^[1-9][0-9]{3,6}$ ]] && ((files <= 1000000)) ||
    fail 'NESSA_SCALE_FILES must be from 1000 to 1000000.'

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$scripts/floci-common.sh"
floci_require_docker_28
repo=$(cd -- "$scripts/.." && pwd)
temporary=$(cd -- "${TMPDIR:-/tmp}" && pwd -P)
work=$(mktemp -d "$temporary/nessa-storage-scale.XXXXXXXX")
mount="$work/project"
journal="$work/bench.pending"
cidfile="$work/floci.cid"
pid=
uri=s3://nessa-storage-scale-bench/workload
mkdir -- "$mount"

wait_for_mount_exit() {
    local attempt
    for ((attempt = 0; attempt < 50; attempt++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    return 1
}

cleanup() {
    local status=$? probe=0
    trap - EXIT
    trap '' INT TERM
    timeout 3s mountpoint -q -- "$mount" || probe=$?
    if ((probe != 32)); then
        timeout 5s fusermount3 -u -- "$mount" ||
            timeout 5s fusermount3 -uz -- "$mount" || true
    fi
    if [[ $pid ]]; then
        kill "$pid" 2>/dev/null || true
        if ! wait_for_mount_exit; then
            kill -KILL "$pid" 2>/dev/null || true
        fi
        if wait_for_mount_exit; then
            wait "$pid" 2>/dev/null || true
            pid=
        fi
    fi
    if ((status != 0)); then
        if [[ -s $work/mount.log ]]; then
            tail -n 50 -- "$work/mount.log" >&2
        fi
        if [[ -s $cidfile ]]; then
            timeout 5s docker logs --tail 40 "$(< "$cidfile")" >&2 || true
        fi
    fi
    if [[ -s $cidfile ]]; then
        timeout 10s bash -c 'source "$1"; floci_remove "$2"' _ "$scripts/floci-common.sh" "$(< "$cidfile")" ||
            status=1
    fi
    probe=0
    timeout 3s mountpoint -q -- "$mount" || probe=$?
    if [[ ! $pid ]] && ((probe == 32)); then
        rm -rf --one-file-system -- "$work" || status=1
    else
        printf 'Could not confirm that %s was unmounted and stopped. Kept %s.\n' "$mount" "$work" >&2
        status=1
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

python3 -E - "$work" "$files" <<'PY'
import os
import sys

disk = os.statvfs(sys.argv[1])
files = int(sys.argv[2])
required = files * (max(disk.f_frsize, 4096) + 1024) + 256 * 1024 * 1024
available = disk.f_bavail * disk.f_frsize
if available < required:
    sys.exit(f"Scale benchmark needs {required:,} free bytes in TMPDIR, with {available:,} available.")
if disk.f_files and disk.f_favail < files + 1024:
    sys.exit(f"Scale benchmark needs {files + 1024:,} free inodes in TMPDIR, with {disk.f_favail:,} available.")
PY

cd -- "$repo"
cargo build --locked --release -p nessa-storage --bin nessa-storage
cargo build --locked --release -p nessa-storage-s3 --example seed_scale
target_dir=$(cargo metadata --locked --format-version 1 --no-deps |
    python3 -E -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
binary="$target_dir/release/nessa-storage"
seed="$target_dir/release/examples/seed_scale"
[[ -x $binary && -x $seed ]] || fail 'Expected native release binaries in the Cargo target directory.'

start_mount() {
    local attempt start end rest
    read -r start rest < /proc/uptime
    "$binary" project mount "$uri" "$mount" --agent scale-benchmark \
        --journal "$journal" --poll-ms 3600000 >> "$work/mount.log" 2>&1 &
    pid=$!
    for ((attempt = 0; attempt < 300; attempt++)); do
        if timeout 2s mountpoint -q -- "$mount"; then
            read -r end rest < /proc/uptime
            printf '%s ready in %s ms.\n' "$1" "$(( (10#${end/./} - 10#${start/./}) * 10 ))"
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || fail 'Scale mount exited before startup.'
        sleep 0.1
    done
    fail 'Scale mount did not become ready.'
}

stop_mount() {
    timeout 15s fusermount3 -u -- "$mount"
    wait_for_mount_exit || fail 'Scale mount did not exit after unmount.'
    wait "$pid"
    pid=
}

bench() {
    local operation=$1
    shift
    timeout --kill-after=5s 3600s python3 -E "$scripts/project-scale.py" "$operation" --count "$files" "$@"
}

printf 'Scale benchmark with %s files.\n' "$files"
bench setup-native --path "$work/native"
bench measure --mode native --path "$work/native"
bench verify --mode native --path "$work/native"

floci_start '' project-scale --cidfile "$cidfile" >/dev/null
endpoint=$(floci_endpoint "$(< "$cidfile")")
floci_wait "$endpoint"
floci_test_env "$endpoint"
timeout --kill-after=5s 3600s "$seed" "$uri" "$files"

start_mount 'Scale mount'
bench measure --mode fuse --path "$mount" --journal "$journal" --pid "$pid"
stop_mount
start_mount 'Scale remount'
bench verify --mode fuse --path "$mount" --journal "$journal" --pid "$pid"
stop_mount
printf 'Scale benchmark checks passed for %s files.\n' "$files"
