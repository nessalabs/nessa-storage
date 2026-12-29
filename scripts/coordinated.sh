#!/usr/bin/env bash
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

mode=$1
[[ $mode = test || $mode = bench ]] || fail 'Expected test or bench.'
[[ $(uname -s) == Linux ]] || fail 'Coordinated mounts require Linux.'
for command in docker fusermount3 python3 timeout curl; do
    command -v "$command" >/dev/null || fail "Missing command: $command"
done
[[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || fail 'A usable /dev/fuse is required.'
[[ -r /proc/self/mountinfo ]] || fail 'Reading the Linux mount table is required.'
python3 -E -c 'import boto3' || fail 'Install boto3 for python3 before running coordinated mounts.'

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$scripts/floci-common.sh"
floci_require_docker_28
repo=$(cd -- "$scripts/.." && pwd)
if [[ -z ${NESSA_BIN:-} ]]; then
    build=(cargo build --locked -p nessa-storage)
    profile=debug
    if [[ $mode = bench ]]; then
        build+=(--release)
        profile=release
    fi
    (cd -- "$repo" && "${build[@]}")
    target_dir=${CARGO_TARGET_DIR:-target}
    [[ $target_dir = /* ]] || target_dir="$repo/$target_dir"
    NESSA_BIN="$target_dir/$profile/nessa-storage"
fi
[[ $NESSA_BIN = /* ]] || NESSA_BIN="$PWD/$NESSA_BIN"
[[ -x $NESSA_BIN ]] || fail "Executable not found: $NESSA_BIN"

temporary=$(cd -- "${TMPDIR:-/tmp}" && pwd -P)
work=$(mktemp -d "$temporary/nessa-coord.XXXXXXXX")
socket="$work/authority.sock"
journal="$work/authority.pending"
cidfile="$work/floci.cid"
bucket=nessa-storage-coordinated
uri="s3://$bucket/workload"
declare -A mounts=()
coordinator=
relay=
directories=(alice bob ordinary)

is_mounted() {
    local target encoded=$1
    encoded=${encoded//\\/\\134}
    encoded=${encoded// /\\040}
    encoded=${encoded//$'\t'/\\011}
    encoded=${encoded//$'\n'/\\012}
    while IFS=' ' read -r _ _ _ _ target _; do
        if [[ $target == "$encoded" ]]; then
            return 0
        fi
    done < /proc/self/mountinfo
    return 1
}

start_publication_relay() {
    local attempt
    python3 -E "$scripts/coordinated.py" publication-relay "${endpoint##*:}" "$work" \
        > "$work/relay-endpoint" 2> "$work/relay.log" &
    relay=$!
    for ((attempt = 0; attempt < 50; attempt++)); do
        kill -0 "$relay" 2>/dev/null || fail 'Publication relay exited before startup.'
        if [[ -s $work/relay-endpoint ]]; then
            return
        fi
        sleep 0.1
    done
    fail 'Publication relay did not become ready.'
}

stop_publication_relay() {
    if [[ $relay ]]; then
        kill -TERM "$relay" 2>/dev/null || true
        wait "$relay" 2>/dev/null || true
        relay=
    fi
}

cleanup() {
    local status=$? name pid log
    trap - EXIT
    if [[ $coordinator ]]; then
        kill -KILL "$coordinator" 2>/dev/null || true
        wait "$coordinator" 2>/dev/null || true
    fi
    stop_publication_relay
    for name in "${directories[@]}"; do
        if is_mounted "$work/$name"; then
            timeout 5s fusermount3 -u -- "$work/$name" ||
                timeout 5s fusermount3 -uz -- "$work/$name" || status=1
        fi
        pid=${mounts[$name]:-}
        if [[ $pid ]]; then
            kill -TERM "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    if ((status != 0)); then
        for log in "$work"/*.log; do
            if [[ -s $log ]]; then
                cat -- "$log" >&2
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
    for name in "${directories[@]}"; do
        if is_mounted "$work/$name"; then
            printf 'Could not unmount %s\n' "$work/$name" >&2
            exit 1
        fi
        rmdir -- "$work/$name" || exit 1
    done
    rm -rf --one-file-system -- "$work" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_coordinator() {
    local attempt
    (
        if [[ ${1:-} ]]; then
            export HTTP_PROXY="$1" http_proxy="$1" NO_PROXY= no_proxy=
        fi
        exec "$NESSA_BIN" project serve "$uri" "$socket" --journal "$journal" --agent coordinator
    ) >> "$work/coordinator.log" 2>&1 &
    coordinator=$!
    for ((attempt = 0; attempt < 200; attempt++)); do
        kill -0 "$coordinator" 2>/dev/null || fail 'Coordinator exited before startup.'
        if [[ -S $socket && $(stat -c %a -- "$socket") = 600 ]]; then
            return
        fi
        sleep 0.1
    done
    fail 'Coordinator socket did not become ready.'
}

stop_coordinator() {
    local attempt
    kill -TERM "$coordinator"
    for ((attempt = 0; attempt < 100; attempt++)); do
        if ! kill -0 "$coordinator" 2>/dev/null; then
            wait "$coordinator"
            coordinator=
            return
        fi
        sleep 0.1
    done
    fail 'Coordinator did not exit after shutdown.'
}

start_mount() {
    local name=$1 attempt pid
    local flags=()
    if [[ $name = alice ]]; then
        flags+=(--read-delegations)
    elif [[ $mode = test ]]; then
        flags+=(--cache-mib 2 --workers 4)
    fi
    (
        local variable
        for variable in "${!AWS_@}"; do
            unset "$variable"
        done
        exec timeout --kill-after=5s 300s "$NESSA_BIN" project attach "$socket" "$work/$name" "${flags[@]}"
    ) >> "$work/$name.log" 2>&1 &
    pid=$!
    mounts[$name]=$pid
    for ((attempt = 0; attempt < 150; attempt++)); do
        kill -0 "$pid" 2>/dev/null || fail "$name mount exited before startup."
        if is_mounted "$work/$name"; then
            return
        fi
        sleep 0.1
    done
    fail "$name mount did not become ready."
}

stop_mount() {
    local name=$1 pid=${mounts[$1]} expected=${2:-0} attempt result=0
    if is_mounted "$work/$name"; then
        timeout 10s fusermount3 -u -- "$work/$name"
    fi
    for ((attempt = 0; attempt < 100; attempt++)); do
        if ! kill -0 "$pid" 2>/dev/null; then
            wait "$pid" || result=$?
            unset 'mounts[$name]'
            [[ $result -eq $expected ]] || fail "$name mount exited with status $result, expected $expected."
            if is_mounted "$work/$name"; then
                fail "$name is still mounted after shutdown."
            fi
            return
        fi
        sleep 0.1
    done
    fail "$name mount did not exit after unmount."
}

wait_for_crash() {
    local result=0
    wait "$coordinator" 2>/dev/null || result=$?
    coordinator=
    [[ $result -eq 137 ]] || fail "Expected coordinator SIGKILL, got status $result."
}

reject() {
    local name=$1 result=0 log="$work/$1.log"
    shift
    timeout --kill-after=5s 20s "$NESSA_BIN" project "$@" > "$log" 2>&1 || result=$?
    [[ $result -eq 1 ]] || fail "Expected $name to exit with refusal, got $result."
    grep -Fq 'project already has a different writable mount mode or coordinator owner' "$log" ||
        fail "Expected a project claim refusal for $name."
}

workload() {
    local phase=$1
    shift
    timeout --kill-after=5s 150s python3 -E "$scripts/coordinated.py" "$phase" "$work/alice" "$work/bob" "$@"
}

mkdir -- "$work/alice" "$work/bob" "$work/ordinary"
if [[ $mode = bench ]]; then
    command -v findmnt >/dev/null || fail 'Missing command: findmnt'
    [[ $(findmnt --noheadings --output FSTYPE --target "$work") = ext4 ]] ||
        fail 'The native benchmark requires ext4. Set TMPDIR to an ext4 directory.'
    mkdir -- "$work/native"
    timeout --kill-after=5s 150s python3 -E "$scripts/coordinated.py" native "$work/native"
fi

floci_start '' coordinated --cidfile "$cidfile" >/dev/null
endpoint=$(floci_endpoint "$(< "$cidfile")")
floci_wait "$endpoint"
floci_test_env "$endpoint"
timeout 30s python3 -E "$scripts/coordinated.py" init "$bucket"
if [[ $mode = test ]]; then
    timeout --kill-after=5s 150s python3 -EB "$scripts/coordinated-scope.py" "$NESSA_BIN" "s3://$bucket/scoped-smoke" "$work"
fi

start_coordinator
start_mount alice
start_mount bob
workload exercise "$NESSA_BIN" "$uri" "$mode" "$work/first-revision"
if [[ $mode = test ]]; then
    workload direct "$NESSA_BIN" "$uri" "$socket"
fi
reject competing serve "$uri" "$work/competing.sock" --agent coordinator --journal "$work/competing.pending"
[[ ! -e $work/competing.sock ]] || fail 'A competing coordinator left a socket.'
reject ordinary mount "$uri" "$work/ordinary" --agent ordinary --journal "$work/ordinary.pending"
if is_mounted "$work/ordinary"; then
    fail 'The ordinary client mounted a coordinated project.'
fi

stop_mount alice
stop_mount bob
stop_coordinator
start_publication_relay
start_coordinator "$(< "$work/relay-endpoint")"
start_mount alice
start_mount bob
workload checkpoint "$coordinator" "$work"
wait_for_crash
stop_publication_relay
workload published "$NESSA_BIN" "$uri"
if [[ $mode = test ]]; then
    workload direct-unavailable "$NESSA_BIN" "$socket"
fi
workload fenced
stop_mount alice 1
stop_mount bob 1
rm -- "$socket"

start_coordinator
start_mount alice
start_mount bob
workload verify "$NESSA_BIN" "$uri" "$(< "$work/first-revision")"
workload delegated-reads
workload disconnect-delegation "$coordinator"
wait_for_crash
workload fenced
stop_mount alice 1
stop_mount bob 1
rm -- "$socket"

start_coordinator
start_mount alice
start_mount bob
workload verify-delegation-restart
stop_mount alice
stop_mount bob
stop_coordinator
printf 'Coordinated mounts passed directory, metadata, streaming, lock, restart, history and delegation checks.\n'
