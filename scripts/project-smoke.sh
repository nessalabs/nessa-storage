#!/usr/bin/env bash
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

[[ $(uname -s) == Linux ]] || fail 'This smoke test requires Linux.'
for command in docker fusermount3 mountpoint python3 timeout curl; do
    command -v "$command" >/dev/null || fail "Missing command: $command"
done
[[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || fail 'A usable /dev/fuse is required.'
python3 -E -c 'import boto3' || fail 'Install boto3 for python3 before running this test.'

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$scripts/floci-common.sh"
floci_require_docker_28
repo=$(cd -- "$scripts/.." && pwd)
if [[ -z ${NESSA_BIN:-} ]]; then
    (
        cd -- "$repo"
        cargo build --locked -p nessa-storage
    )
    target_dir=${CARGO_TARGET_DIR:-target}
    [[ $target_dir = /* ]] || target_dir="$repo/$target_dir"
    NESSA_BIN="$target_dir/debug/nessa-storage"
fi
[[ $NESSA_BIN = /* ]] || NESSA_BIN="$PWD/$NESSA_BIN"
[[ -x $NESSA_BIN ]] || fail "Executable not found: $NESSA_BIN"

work=$(mktemp -d "${TMPDIR:-/tmp}/nessa-storage-projects.XXXXXXXX")
cidfile="$work/floci.cid"
declare -A mount_pids=()
mounts=(alice bob snapshot fork outage)

cleanup() {
    local status=$? author directory pid
    trap - EXIT
    for author in "${mounts[@]}"; do
        directory="$work/$author"
        pid=${mount_pids[$author]:-}
        if timeout 3s mountpoint -q -- "$directory"; then
            timeout 5s fusermount3 -u -- "$directory" ||
                timeout 5s fusermount3 -uz -- "$directory" || status=1
        fi
        if [[ $pid ]]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
        if timeout 3s mountpoint -q -- "$directory"; then
            printf 'Could not unmount %s\n' "$directory" >&2
            status=1
        fi
    done
    if ((status != 0)); then
        if [[ -s $work/outage.events ]]; then
            cat -- "$work/outage.events" >&2
        fi
        for author in "${mounts[@]}"; do
            if [[ -s $work/$author.log ]]; then
                cat -- "$work/$author.log" >&2
            fi
        done
        if [[ -s $cidfile ]]; then
            timeout 5s docker logs --tail 40 "$(< "$cidfile")" >&2 || true
        fi
    fi
    if [[ -s $cidfile ]]; then
        timeout 10s bash -c 'source "$1"; floci_remove "$2"' _ "$scripts/floci-common.sh" "$(< "$cidfile")" ||
            status=1
    fi
    rm -rf --one-file-system -- "$work" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_mount() {
    local author=$1 directory="$work/$1"
    shift
    timeout --kill-after=5s 150s "$NESSA_BIN" project mount "$uri" "$directory" \
        --agent "$author" --journal "$work/$author.pending" --poll-ms 100 "$@" >> "$work/$author.log" 2>&1 &
    mount_pids[$author]=$!
    wait_for_mount "$author"
}

wait_for_mount() {
    local author=$1 directory="$work/$1" pid=${mount_pids[$1]} attempt
    for ((attempt = 0; attempt < 100; attempt++)); do
        if timeout 2s mountpoint -q -- "$directory"; then
            return
        fi
        kill -0 "$pid" 2>/dev/null || fail "$author mount exited before startup."
        sleep 0.1
    done
    fail "$author mount did not become ready."
}

stop_mount() {
    local author=$1 pid=${mount_pids[$1]} attempt
    timeout 10s fusermount3 -u -- "$work/$author"
    for ((attempt = 0; attempt < 100; attempt++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid"
            unset 'mount_pids[$author]'
            return
        fi
        sleep 0.1
    done
    fail "$author mount did not exit after unmount."
}

latest_revision() {
    timeout 12s "$NESSA_BIN" project log "$uri" --limit 1 |
        python3 -E -c 'import json, sys; print(json.load(sys.stdin)[0]["revision"])'
}

start_snapshot() {
    timeout --kill-after=5s 60s "$NESSA_BIN" project snapshot "$uri" "$work/snapshot" \
        --revision "$1" >> "$work/snapshot.log" 2>&1 &
    mount_pids[snapshot]=$!
    wait_for_mount snapshot
}

mkdir -- "$work/alice" "$work/bob" "$work/snapshot" "$work/fork" "$work/outage"
floci_start '' projects --cidfile "$cidfile" >/dev/null
endpoint=$(floci_endpoint "$(< "$cidfile")")
floci_wait "$endpoint"
floci_test_env "$endpoint"

bucket=nessa-storage-projects
uri="s3://$bucket/smoke"
timeout 30s python3 -E - "$bucket" <<'PY'
import os
import sys

import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["AWS_ENDPOINT_URL"],
    config=Config(s3={"addressing_style": "path"}, connect_timeout=3, read_timeout=10),
)
s3.create_bucket(Bucket=sys.argv[1])
PY

start_mount alice
start_mount bob
timeout --kill-after=5s 90s python3 -E "$scripts/project-smoke.py" exercise "$work" "$NESSA_BIN" "$uri"
stop_mount alice
start_mount alice
timeout --kill-after=5s 15s python3 -E "$scripts/project-smoke.py" remount "$work"
revision=$(latest_revision)
start_snapshot "$revision"
timeout --kill-after=5s 20s python3 -E "$scripts/project-smoke.py" snapshot "$work" "$NESSA_BIN" "$uri"
stop_mount snapshot
if timeout 3s mountpoint -q -- "$work/snapshot"; then
    fail 'Snapshot remained mounted after its process exited.'
fi
new_revision=$(latest_revision)
start_snapshot "$new_revision"
timeout --kill-after=5s 15s python3 -E "$scripts/project-smoke.py" snapshot-new-revision "$work"
stop_mount snapshot
printf 'Snapshots pinned bytes and missing names per revision, denied a writable open, and exited after unmount.\n'

fork=(--fork build --from "$revision")
start_mount fork "${fork[@]}"
timeout --kill-after=5s 30s python3 -E "$scripts/project-smoke.py" fork "$work" "$NESSA_BIN" "$uri" "${fork[@]}"
stop_mount fork
start_mount fork "${fork[@]}"
timeout --kill-after=5s 20s python3 -E "$scripts/project-smoke.py" fork-remount "$work" "$NESSA_BIN" "$uri" "${fork[@]}"
stop_mount fork

stop_mount alice
stop_mount bob
timeout --kill-after=5s 150s python3 -E "$scripts/project-outage.py" "$NESSA_BIN" "s3://$bucket/outage" "$work"
printf 'Floci project smoke test passed.\n'
