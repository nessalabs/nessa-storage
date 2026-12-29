#!/usr/bin/env bash
set -euo pipefail

scripts=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$scripts/floci-common.sh"

dev_name=nessa-storage-floci
dev_port=4566

dev_id() {
    docker container ls --all --filter "name=^/${dev_name}$" --no-trunc --format '{{.ID}}'
}

check_dev_owner() {
    local owner
    owner=$(docker container inspect --format "{{index .Config.Labels \"$FLOCI_OWNER_LABEL\"}}" "$1") || return 1
    if [[ $owner != development ]]; then
        printf 'Container %s is managed outside this workflow.\n' "$dev_name" >&2
        return 1
    fi
}

up() {
    local id endpoint image running
    floci_require_docker_28
    id=$(dev_id)
    if [[ -z $id ]]; then
        if ! id=$(floci_start "$dev_port" development --name "$dev_name"); then
            id=$(dev_id)
            [[ -n $id ]] || return 1
        fi
    fi
    check_dev_owner "$id"
    image=$(docker container inspect --format '{{.Config.Image}}' "$id")
    if [[ $image != "$FLOCI_IMAGE" ]]; then
        printf 'Container %s uses a different image. Run just down, then just up.\n' "$dev_name" >&2
        return 1
    fi
    running=$(docker container inspect --format '{{.State.Running}}' "$id")
    if [[ $running == false ]]; then
        docker container start "$id" >/dev/null
    fi
    endpoint=$(floci_endpoint "$id")
    if [[ $endpoint != "http://127.0.0.1:$dev_port" ]]; then
        printf 'Unexpected development Floci endpoint: %s\n' "$endpoint" >&2
        return 1
    fi
    if ! floci_wait "$endpoint"; then
        docker container logs --tail 30 "$id" >&2 || true
        return 1
    fi
    printf 'Floci is ready at %s\n' "$endpoint"
}

down() {
    local id
    id=$(dev_id)
    if [[ -n $id ]]; then
        check_dev_owner "$id"
        floci_remove "$id"
    fi
}

cleanup_test() {
    local status=$? id
    trap - EXIT
    if [[ $test_pid ]]; then
        kill "$test_pid" 2>/dev/null || true
    fi
    if [[ -s $test_cidfile ]]; then
        id=$(< "$test_cidfile")
        floci_remove "$id" || status=1
    fi
    rm -rf -- "$test_work"
    exit "$status"
}

test_floci() {
    local endpoint status=0
    floci_require_docker_28
    test_work=$(mktemp -d "${TMPDIR:-/tmp}/nessa-storage-floci.XXXXXXXX")
    test_cidfile="$test_work/floci.cid"
    test_pid=
    trap cleanup_test EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM

    floci_start '' test --cidfile "$test_cidfile" >/dev/null
    endpoint=$(floci_endpoint "$(< "$test_cidfile")")
    if ! floci_wait "$endpoint"; then
        docker container logs --tail 30 "$(< "$test_cidfile")" >&2 || true
        return 1
    fi
    floci_test_env "$endpoint"
    export NESSA_FLOCI_TEST_ENDPOINT="$endpoint"

    cd -- "$scripts/.."
    "${CARGO:-cargo}" test --locked -p nessa-storage-s3 --test floci -- --ignored &
    test_pid=$!
    wait "$test_pid" || status=$?
    test_pid=
    "${CARGO:-cargo}" test --locked -p nessa-storage-s3 --test providers floci_scratch_bucket -- --ignored --exact --nocapture &
    test_pid=$!
    wait "$test_pid" || status=$?
    test_pid=
    return "$status"
}

if (($# != 1)); then
    printf 'Usage: %s up|down|test\n' "$0" >&2
    exit 2
fi
case "$1" in
    up) up ;;
    down) down ;;
    test) test_floci ;;
    *) printf 'Usage: %s up|down|test\n' "$0" >&2; exit 2 ;;
esac
