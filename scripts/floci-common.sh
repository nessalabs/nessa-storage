FLOCI_IMAGE=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
FLOCI_OWNER_LABEL=com.nessalabs.nessa-storage.floci

floci_require_docker_28() {
    local version
    version=$(docker version --format '{{.Server.Version}}') || return 1
    if [[ $version =~ ^([1-9][0-9]*)\.[0-9]+\.[0-9]+([+-][^[:space:]]+)?$ ]] &&
        ((BASH_REMATCH[1] >= 28)); then
        return 0
    fi
    printf 'Docker Engine 28 or newer is required for loopback-only Floci ports (server version %s).\n' "$version" >&2
    return 1
}

floci_start() {
    local port=$1 scope=$2
    shift 2
    local command=(docker)
    if command -v timeout >/dev/null; then
        command=(timeout 180s docker)
    fi
    "${command[@]}" run --detach --rm --label "$FLOCI_OWNER_LABEL=$scope" \
        --publish "127.0.0.1:$port:4566" "$@" "$FLOCI_IMAGE"
}

floci_endpoint() {
    local binding
    binding=$(docker port "$1" 4566/tcp) || return 1
    if [[ ! $binding =~ ^127\.0\.0\.1:[1-9][0-9]*$ ]]; then
        printf 'Unexpected Floci port binding: %s\n' "$binding" >&2
        return 1
    fi
    printf 'http://%s\n' "$binding"
}

floci_wait() {
    local endpoint=$1 attempt
    for ((attempt = 0; attempt < 60; attempt++)); do
        if curl --noproxy '*' --max-time 1 --fail --silent "$endpoint/_floci/health" >/dev/null; then
            return 0
        fi
        sleep 0.25
    done
    printf 'Floci did not become ready at %s\n' "$endpoint" >&2
    return 1
}

floci_test_env() {
    local endpoint=$1 name
    for name in "${!AWS_@}"; do
        unset "$name"
    done
    export AWS_ENDPOINT_URL="$endpoint"
    export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
    export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
    export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null BOTO_CONFIG=/dev/null
    export NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost
}

floci_remove() {
    local id=$1 remaining
    if docker container rm --force --volumes "$id" >/dev/null 2>&1; then
        return 0
    fi
    remaining=$(docker container ls --all --filter "id=$id" --quiet) || return 1
    if [[ -n $remaining ]]; then
        printf 'Could not remove Floci container %s\n' "$id" >&2
        return 1
    fi
}
