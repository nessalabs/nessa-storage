#!/usr/bin/env bash
# Requires Linux, Docker, FFmpeg, FUSE 3, Python 3 with boto3, and Cargo
# (or NESSA_BIN set to a prebuilt Linux nessa-storage executable).
set -euo pipefail

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

[[ $(uname -s) == Linux ]] || fail 'This smoke test requires Linux.'
for command in docker ffmpeg fusermount3 mountpoint python3 timeout curl; do
    command -v "$command" >/dev/null || fail "Missing command: $command"
done
[[ -c /dev/fuse && -r /dev/fuse && -w /dev/fuse ]] || fail 'A usable /dev/fuse is required.'
python3 -E -c 'import boto3' || fail 'Install boto3 for python3 before running this test.'

repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
if [[ -z ${NESSA_BIN:-} ]]; then
    command -v cargo >/dev/null || fail 'Cargo or NESSA_BIN is required.'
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

work=$(mktemp -d "${TMPDIR:-/tmp}/nessa-storage-media.XXXXXXXX")
mount_dir="$work/mount"
cidfile="$work/floci.cid"
mount_pid=
cleanup() {
    local status=$?
    trap - EXIT
    if [[ $status != 0 ]]; then
        if [[ -s $work/mount.log ]]; then
            cat -- "$work/mount.log" >&2
        fi
        if [[ -s $cidfile ]]; then
            timeout 5s docker logs --tail 40 "$(< "$cidfile")" >&2 || true
        fi
    fi
    if timeout 3s mountpoint -q -- "$mount_dir"; then
        timeout 5s fusermount3 -u -- "$mount_dir" ||
            timeout 5s fusermount3 -uz -- "$mount_dir" || true
    fi
    if [[ $mount_pid ]]; then
        kill "$mount_pid" 2>/dev/null || true
        wait "$mount_pid" 2>/dev/null || true
    fi
    if [[ -s $cidfile ]]; then
        timeout 10s docker rm -fv "$(< "$cidfile")" >/dev/null || status=1
    fi
    if timeout 3s mountpoint -q -- "$mount_dir"; then
        printf 'Could not unmount %s\n' "$mount_dir" >&2
        status=1
    else
        rm -rf -- "$work"
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir -- "$mount_dir"

media="$work/test-card.mov"
timeout 60s ffmpeg -nostdin -hide_banner -loglevel error \
    -f lavfi -i 'testsrc2=size=960x540:rate=24:duration=32' \
    -an -c:v mpeg4 -q:v 2 -g 12 -threads 2 "$media"
object_size=$(stat -c %s -- "$media")
printf 'Generated a %s-byte MOV fixture.\n' "$object_size"

# Floci 2.7.0 on its own ephemeral localhost port.
image=floci/floci@sha256:a1e100040c3930a17ac3cf475a26688bd9c11b87ddfed37a3064259312338687
timeout 180s docker run --detach --rm --cidfile "$cidfile" \
    --publish 127.0.0.1::4566 "$image" >/dev/null
container=$(< "$cidfile")
endpoint=$(timeout 10s docker port "$container" 4566/tcp)
[[ $endpoint =~ ^127\.0\.0\.1:[0-9]+$ ]] || fail "Unexpected Floci endpoint: $endpoint"
export AWS_ENDPOINT_URL="http://$endpoint"
export AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
export NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost
unset AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE

for ((attempt = 0; attempt < 60; attempt++)); do
    if curl --noproxy '*' --max-time 1 --fail --silent "$AWS_ENDPOINT_URL/_floci/health" >/dev/null; then
        break
    fi
    sleep 0.25
done
((attempt < 60)) || fail 'Floci did not become ready.'

bucket=nessa-storage-smoke
key="media/${media##*/}"
uri="s3://$bucket/$key"
timeout 60s python3 -E - "$bucket" "$key" "$media" <<'PY'
import os
import sys

import boto3
from botocore.config import Config

bucket, key, media = sys.argv[1:]
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["AWS_ENDPOINT_URL"],
    config=Config(s3={"addressing_style": "path"}, connect_timeout=3, read_timeout=20),
)
s3.create_bucket(Bucket=bucket)
with open(media, "rb") as source:
    s3.put_object(Bucket=bucket, Key=key, Body=source, ContentType="video/quicktime")
PY

offsets=(0 1048576 0)
length=4096
block_size=262144
cache_bytes=33554432
timeout 30s "$NESSA_BIN" probe "$uri" --offsets 0,1048576,0 --length "$length" \
    --block-size "$block_size" --cache-bytes "$cache_bytes" > "$work/probe.json"
for offset in "${offsets[@]:0:2}"; do
    timeout 30s "$NESSA_BIN" read "$uri" --offset "$offset" --length "$length" > "$work/read-$offset"
done
python3 -E - "$work" "$media" "$length" "$block_size" "${offsets[@]}" <<'PY'
import json
import sys
from pathlib import Path

work, media = map(Path, sys.argv[1:3])
length, block_size, *offsets = map(int, sys.argv[3:])
report = json.loads((work / "probe.json").read_text())
stats = report["stats"]
assert report["object_size"] == media.stat().st_size, report
assert [(item["offset"], item["bytes"]) for item in report["reads"]] == [
    (offset, length) for offset in offsets
], report
assert stats["hits"] == 1 and stats["fetches"] == 2, stats
assert stats["fetched_bytes"] == 2 * block_size < report["object_size"], stats
with media.open("rb") as local:
    for offset in dict.fromkeys(offsets):
        local.seek(offset)
        assert (work / f"read-{offset}").read_bytes() == local.read(length), offset
print(f"CLI reads match local bytes. Probe fetched {stats['fetched_bytes']} bytes "
      f"in {stats['fetches']} requests with {stats['hits']} cache hit.")
PY

# The container is dedicated to this test. Interface counters include TCP and
# HTTP overhead, so the increase is an upper bound on S3 object bytes sent.
floci_sent_bytes() {
    timeout 5s docker exec "$container" cat /sys/class/net/eth0/statistics/tx_bytes
}
before_mount=$(floci_sent_bytes)
timeout --kill-after=5s 180s "$NESSA_BIN" mount "$uri" "$mount_dir" \
    --block-size "$block_size" --cache-bytes "$cache_bytes" > "$work/mount.log" 2>&1 &
mount_pid=$!
for ((attempt = 0; attempt < 60; attempt++)); do
    if timeout 2s mountpoint -q -- "$mount_dir"; then
        break
    fi
    kill -0 "$mount_pid" 2>/dev/null || fail 'The mount process exited before startup.'
    sleep 0.25
done
((attempt < 60)) || fail 'The FUSE mount did not become ready.'

mounted_media="$mount_dir/${media##*/}"
timeout 30s python3 -E - "$media" "$mounted_media" <<'PY'
import errno
import os
import sys
from pathlib import Path

local, mounted = map(Path, sys.argv[1:])
assert list(mounted.parent.iterdir()) == [mounted], mounted.parent
assert mounted.is_file() and mounted.stat().st_size == local.stat().st_size, mounted
assert os.statvfs(mounted).f_flag & os.ST_RDONLY, "mount is writable"
try:
    fd = os.open(mounted, os.O_WRONLY)
except OSError as error:
    assert error.errno in {errno.EROFS, errno.EACCES}, error
else:
    os.close(fd)
    raise AssertionError("opened the mounted file for writing")

with local.open("rb") as source, mounted.open("rb") as mounted_source:
    for offset in (0, 1_048_576, local.stat().st_size - 2048):
        source.seek(offset)
        mounted_source.seek(offset)
        assert mounted_source.read(4096) == source.read(4096), offset
print("Read-only mount exposes the expected file and byte ranges.")
PY

frame_hash() {
    timeout --kill-after=5s 30s ffmpeg -nostdin -hide_banner -loglevel error -xerror \
        -threads 1 -ss "$1" -i "$2" -map 0:v:0 -frames:v 1 -threads 1 -f hash -hash sha256 -
}
previous_hash=
for timestamp in 2.25 17.50 28.75; do
    local_hash=$(frame_hash "$timestamp" "$media")
    mounted_hash=$(frame_hash "$timestamp" "$mounted_media")
    [[ $local_hash =~ ^SHA256=[[:xdigit:]]{64}$ &&
        $local_hash != SHA256=e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 &&
        $local_hash != "$previous_hash" ]] || fail "Missing or repeated reference frame at ${timestamp}s."
    [[ $mounted_hash == "$local_hash" ]] || fail "Decoded frame mismatch at ${timestamp}s."
    printf 'Decoded frame at %ss matches (%s).\n' "$timestamp" "$mounted_hash"
    previous_hash=$local_hash
done

timeout 10s fusermount3 -u -- "$mount_dir"
wait "$mount_pid"
mount_pid=
after_mount=$(floci_sent_bytes)
sent=$((after_mount - before_mount))
((sent > 0 && sent < object_size)) || fail "Floci sent $sent bytes for a $object_size-byte mount."
printf 'Floci sent %s bytes during mounted reads and seeks, including protocol overhead.\n' "$sent"
printf 'Floci media smoke test passed.\n'
