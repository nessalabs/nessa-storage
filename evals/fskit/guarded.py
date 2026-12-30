"""Fail-closed export for the dedicated, single-movie Blender lab."""

from dataclasses import dataclass
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import time


BLENDER = '/Applications/Blender.app/Contents/MacOS/Blender'
MOVIE_ROUTE = '/content/stream.mp4'
MOVIE_SHA = '61f357db1c8cf9f65f1fe215b8d7d6c3a44ded9ed91c298d000607bd65321533'
EXPECTED_DIGEST = 'SHA256=f6b3e1e5cdcd584c2ed5be74fbb17d8cb0dc669b5b756673d266f58363fb241e'
RENDER_TIMEOUT = 90
DECODE_TIMEOUT = 30
RENDER_ERROR = re.compile(r'\berror\b|\bfailed\b|\binvalid data\b|\btraceback\b', re.I)


class GuardError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise GuardError(message)


def regular_file(path):
    details = path.lstat()
    require(stat.S_ISREG(details.st_mode), f'expected regular file {path.name}')
    return details


def identity(details):
    return details.st_dev, details.st_ino


def source_identity(movie):
    mount = movie.parent
    require(mount.is_mount(), 'mnt-guard must be mounted')
    source = regular_file(movie)
    return identity(mount.stat()), identity(source), source.st_size


def file_revision(details):
    return identity(details), details.st_size, details.st_mtime_ns, details.st_ctime_ns


def verify_project(path, checkpoint):
    device, inode, digest = checkpoint.split()
    before = regular_file(path)
    require(
        identity(before) == (int(device), int(inode)) and before.st_mode & 0o222 == 0,
        'saved project was replaced or made writable',
    )
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    after = regular_file(path)
    require(
        file_revision(before) == file_revision(after) and actual == digest,
        'saved project changed',
    )


@dataclass(frozen=True)
class MovieRequest:
    status: int
    payload_size: int
    started_at: float


class Meter:
    def __init__(self, path, stream, source_size):
        self.path = path
        self.stream = stream
        self.source_size = source_size
        self.start = self.checkpoint()

    def checkpoint(self):
        details = os.fstat(self.stream.fileno())
        require(identity(details) == identity(regular_file(self.path)), 'meter log replaced')
        return details.st_size

    def content_since(self, cursor):
        end = self.checkpoint()
        require(self.start <= cursor <= end, 'meter log truncated or cursor invalid')
        for boundary in (self.start, cursor):
            if boundary:
                self.stream.seek(boundary - 1)
                require(self.stream.read(1) == b'\n', 'meter cursor splits a record')
        self.stream.seek(self.start)
        data = self.stream.read(end - self.start)
        require(len(data) == end - self.start, 'incomplete meter read')
        require(not data or data.endswith(b'\n'), 'incomplete meter record')
        content = []
        seen_ids = set()
        offset = self.start
        for line in data.splitlines(keepends=True):
            row = json.loads(line)
            require(isinstance(row, list) and len(row) == 10, 'malformed meter record')
            complete, route, status, byte_range, payload_size, _, _, request_id, movie_sha, started = row
            require(
                isinstance(route, str) and type(status) is int and 100 <= status <= 599
                and type(payload_size) is int and payload_size >= 0
                and isinstance(request_id, str) and re.fullmatch(r'[0-9a-f]{16}', request_id)
                and isinstance(started, float) and math.isfinite(started) and started > 0
                and isinstance(complete, float) and math.isfinite(complete) and started <= complete,
                'malformed meter record',
            )
            require(request_id not in seen_ids, f'duplicate meter request ID {request_id}')
            seen_ids.add(request_id)
            if route.startswith('/content/'):
                require(route == MOVIE_ROUTE, 'unexpected content traffic during guard')
                require(movie_sha == MOVIE_SHA, 'meter movie version differs from the pinned SHA-256')
                require(
                    isinstance(byte_range, str) and re.fullmatch(r'bytes=[0-9]+-[0-9]+', byte_range),
                    'missing movie range evidence',
                )
                start, stop = map(int, byte_range[6:].split('-'))
                require(start <= stop < self.source_size, 'invalid movie range evidence')
                if status == 206:
                    require(payload_size == stop - start + 1, 'incorrect partial content length')
                if offset >= cursor:
                    content.append(MovieRequest(status, payload_size, started))
            offset += len(line)
        return content


def exact_marker(log, pattern):
    matches = re.findall(pattern, log, flags=re.MULTILINE)
    require(len(matches) == 1, 'missing or duplicate Blender evidence')
    return matches[0]


def blender(base, work, movie, mode):
    args = [BLENDER, '--background', '--factory-startup', '--disable-autoexec']
    if mode == 'reopened':
        args.append(str(work / 'cut.blend'))
    args.extend(['--python-exit-code', '1', '-P', str(base / 'attempt.py'), '--', str(movie), mode])
    log = work / (mode + '.log')
    with log.open('x') as output:
        result = subprocess.run(
            args, cwd=work, stdout=output, stderr=subprocess.STDOUT, timeout=RENDER_TIMEOUT,
        )
    require(result.returncode == 0, f'Blender {mode} exited {result.returncode}')
    return log.read_text(errors='replace')


def media_command(args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=DECODE_TIMEOUT)
    require(result.returncode == 0 and not result.stderr.strip(), f'{args[0]} failed: {result.stderr.strip()}')
    return result.stdout


def digest(path):
    return media_command([
        'ffmpeg', '-v', 'error', '-xerror', '-err_detect', 'explode', '-i', str(path),
        '-map', '0:v', '-f', 'hash', '-',
    ]).strip()


def verify_export(stage):
    regular_file(stage)
    stage.chmod(0o400)
    revision = file_revision(regular_file(stage))
    probe = json.loads(media_command([
        'ffprobe', '-v', 'error', '-count_frames',
        '-show_entries', 'stream=codec_type,width,height,avg_frame_rate,nb_read_frames',
        '-of', 'json', str(stage),
    ]))
    require(
        isinstance(probe, dict) and probe.get('streams') == [{
            'codec_type': 'video', 'width': 640, 'height': 360,
            'avg_frame_rate': '24/1', 'nb_read_frames': '24',
        }],
        'staged export has unexpected streams, dimensions, frame rate or frame count',
    )
    actual = digest(stage)
    require(actual == EXPECTED_DIGEST, f'staged export has wrong decoded digest {actual}')
    return revision


def remove_owned_flag(flag, owner):
    try:
        details = flag.lstat()
    except FileNotFoundError:
        return
    require(identity(details) == identity(regular_file(owner)), 'outage flag belongs to another job')
    flag.unlink()


def verify_clean_requests(meter, cursor, started_at):
    requests = meter.content_since(cursor)
    require(all(request.status == 206 for request in requests), 'reopened export has content errors')
    fresh = sum(request.started_at > started_at for request in requests)
    require(fresh > 0, 'reopened export has no fresh movie range evidence')
    return fresh


def run(base):
    movie = base / 'mnt-guard' / 'stream.mp4'
    flag = base / 'offline'
    work = base / 'guard-output'
    meter_path = base / 'meter.log'
    regular_file(meter_path)

    with meter_path.open('rb') as stream:
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not os.path.lexists(flag), 'meter must start online')
        source = source_identity(movie)
        meter = Meter(meter_path, stream, source[2])
        work.mkdir(mode=0o700, exist_ok=True)
        require(stat.S_ISDIR(work.lstat().st_mode) and not any(work.iterdir()), 'guard-output must be empty')
        work.chmod(0o700)

        project = work / 'cut.blend'
        stage = work / 'staged.mp4'
        accepted = work / 'accepted.mp4'
        owner = work / '.outage-owner'
        owner.touch(mode=0o600, exist_ok=False)
        try:
            log = blender(base, work, movie, 'interrupted')
            project_marker = exact_marker(log, r'^GUARD project (\d+ \d+ [0-9a-f]{64})$')
            fault_cursor = int(exact_marker(log, r'^GUARD fault-target 1153 (\d+)$'))
            fault_status = exact_marker(log, r'^GUARD fault-complete (FINISHED|CANCELLED)$')
            require(identity(regular_file(flag)) == identity(regular_file(owner)), 'missing job outage flag')
            fault_requests = meter.content_since(fault_cursor)
            errors = sum(request.status == 503 and request.payload_size == 0 for request in fault_requests)
            require(errors > 0, 'interrupted frame lacks fresh ranged 503 evidence')
            require(not os.path.lexists(stage), 'interrupted subprocess wrote to export staging path')
        finally:
            remove_owned_flag(flag, owner)

        print(f'withheld interrupted frame 1153, Blender {fault_status}, ranged 503s {errors}', flush=True)
        verify_project(project, project_marker)
        cursor = meter.checkpoint()
        started_at = time.time()
        log = blender(base, work, movie, 'reopened')
        exact_marker(log, r'^(GUARD export-complete)$')
        require(not RENDER_ERROR.search(log), 'reopened Blender reported an error')
        verify_clean_requests(meter, cursor, started_at)
        stage_revision = verify_export(stage)

        verify_project(project, project_marker)
        require(source_identity(movie) == source, 'mount or movie changed')
        require(not os.path.lexists(flag), 'meter went offline again')
        ranges = verify_clean_requests(meter, cursor, started_at)
        require(file_revision(regular_file(stage)) == stage_revision, 'staged export changed')
        print(f'verified reopened project and {ranges} fresh movie ranges, decoded export {EXPECTED_DIGEST}', flush=True)
        os.link(stage, accepted)


def interrupted_by_signal(signum, _frame):
    raise GuardError(f'interrupted by {signal.Signals(signum).name}')


def main():
    for signum in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, interrupted_by_signal)
    try:
        run(Path.cwd())
    except (GuardError, OSError, ValueError, subprocess.TimeoutExpired, KeyboardInterrupt) as error:
        print(f'export withheld: {error or type(error).__name__}', file=sys.stderr)
        return 1
    print('published guard-output/accepted.mp4')
    return 0


if __name__ == '__main__':
    sys.exit(main())
