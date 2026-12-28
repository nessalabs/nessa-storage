#!/usr/bin/env bash
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

[[ $(uname -s) == Linux ]] || fail 'This benchmark requires Linux.'
for command in docker fusermount3 mountpoint python3 timeout curl; do
    command -v "$command" >/dev/null || fail "Missing command: $command"
done
[[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || fail 'A usable /dev/fuse is required.'
python3 -E -c 'import boto3' || fail 'Install boto3 for python3 before running this benchmark.'

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$scripts/floci-common.sh"
floci_require_docker_28
repo=$(cd -- "$scripts/.." && pwd)
if [[ -z ${NESSA_BIN:-} ]]; then
    (
        cd -- "$repo"
        cargo build --release --locked -p nessa-storage
    )
    target_dir=${CARGO_TARGET_DIR:-target}
    [[ $target_dir = /* ]] || target_dir="$repo/$target_dir"
    NESSA_BIN="$target_dir/release/nessa-storage"
fi
[[ $NESSA_BIN = /* ]] || NESSA_BIN="$PWD/$NESSA_BIN"
[[ -x $NESSA_BIN ]] || fail "Executable not found: $NESSA_BIN"

work=$(mktemp -d "${TMPDIR:-/tmp}/nessa-storage-bench.XXXXXXXX")
mount="$work/project"
cidfile="$work/floci.cid"
pid=
bucket=nessa-storage-bench
uri="s3://$bucket/workload"

cleanup() {
    local status=$?
    trap - EXIT
    if timeout 3s mountpoint -q -- "$mount"; then
        timeout 5s fusermount3 -u -- "$mount" ||
            timeout 5s fusermount3 -uz -- "$mount" || status=1
    fi
    if [[ $pid ]]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
    if ((status != 0)); then
        if [[ -s $work/mount.log ]]; then
            cat -- "$work/mount.log" >&2
        fi
        if [[ -s $cidfile ]]; then
            timeout 5s docker logs --tail 40 "$(< "$cidfile")" >&2 || true
        fi
    fi
    if [[ -s $cidfile ]]; then
        timeout 10s bash -c 'source "$1"; floci_remove "$2"' _ "$scripts/floci-common.sh" "$(< "$cidfile")" ||
            status=1
    fi
    if timeout 3s mountpoint -q -- "$mount"; then
        printf 'Could not unmount %s\n' "$mount" >&2
        status=1
    else
        rm -rf --one-file-system -- "$work" || status=1
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_mount() {
    local attempt
    timeout --kill-after=5s 360s "$NESSA_BIN" project mount "$uri" "$mount" \
        --agent benchmark --journal "$work/bench.pending" --poll-ms 3600000 \
        >> "$work/mount.log" 2>&1 &
    pid=$!
    for ((attempt = 0; attempt < 100; attempt++)); do
        if timeout 2s mountpoint -q -- "$mount"; then
            return
        fi
        kill -0 "$pid" 2>/dev/null || fail 'Benchmark mount exited before startup.'
        sleep 0.1
    done
    fail 'Benchmark mount did not become ready.'
}

stop_mount() {
    local attempt
    timeout 10s fusermount3 -u -- "$mount"
    for ((attempt = 0; attempt < 100; attempt++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid"
            pid=
            return
        fi
        sleep 0.1
    done
    fail 'Benchmark mount did not exit after unmount.'
}

bench() {
    timeout --kill-after=5s 300s python3 -E "$scripts/project-bench.py" "$1" "$work" "$NESSA_BIN" "$uri"
}

mkdir -- "$work/native" "$mount"
printf 'Benchmark binary %s\n' "$NESSA_BIN"
bench native
floci_start '' project-bench --cidfile "$cidfile" >/dev/null
endpoint=$(floci_endpoint "$(< "$cidfile")")
floci_wait "$endpoint"
floci_test_env "$endpoint"
bench init
start_mount
bench project
stop_mount
start_mount
bench remount
stop_mount
printf 'Project benchmark byte checks passed.\n'
