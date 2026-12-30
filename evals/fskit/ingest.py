import argparse
from dataclasses import dataclass
from fractions import Fraction
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory, mkdtemp


@dataclass(frozen=True)
class Track:
    name: str
    width: int
    height: int
    gop: int


ORIGINAL = Track("stream.mp4", 1280, 720, 24)
EDITING_PROXY = Track("proxy-small.mp4", 640, 360, 6)
COMPARISON_PROXY = Track("proxy.mp4", 960, 540, 24)
PROFILES = {
    "preview": (ORIGINAL, EDITING_PROXY),
    "comparison": (ORIGINAL, COMPARISON_PROXY, EDITING_PROXY),
}
FPS = 24
FRAMES = 2304
CUTS = ((8, 350), (22, 1500), (43, 600), (80, 350))
BLOCK = 512 * 1024


class InvalidMedia(ValueError):
    pass


class PublicationUnconfirmed(OSError):
    pass


def ffprobe(path):
    return json.loads(subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries",
        "stream=width,height,avg_frame_rate,time_base,nb_frames:packet=pts,pos,size,flags:format=format_name,size",
        "-of", "json", str(path),
    ], timeout=120))


def fingerprint(source, copy, expected_sha):
    digest = sha256()
    hashes = {}
    position = 0
    previous = b""
    with source.open("rb") as movie, copy.open("xb") as scratch:
        while block := movie.read(BLOCK):
            end = position + len(block)
            scratch.write(block)
            digest.update(block)
            hashes[f"bytes={position}-{end - 1}"] = sha256(block).hexdigest()
            if previous:
                hashes[f"bytes={position - len(previous)}-{end - 1}"] = sha256(previous + block).hexdigest()
            position = end
            previous = block

    if position == 0 or digest.hexdigest() != expected_sha:
        raise InvalidMedia("unexpected fixture identity")
    return position, {"sha": expected_sha, "blocks": hashes}


def probe_integer(value):
    if type(value) is int or (isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value)):
        return int(value)
    raise InvalidMedia("invalid probe integer")


def packet_index(track, sha, file_size, metadata):
    if not isinstance(metadata, dict):
        raise InvalidMedia("expected a probe object")
    container = metadata["format"]
    streams = metadata["streams"]
    packets = metadata["packets"]
    if (not isinstance(container, dict) or not isinstance(streams, list) or len(streams) != 1
            or not isinstance(streams[0], dict) or not isinstance(packets, list) or len(packets) != FRAMES):
        raise InvalidMedia("unexpected probe structure")
    stream = streams[0]
    format_name = container["format_name"]
    time_base = stream["time_base"]
    rate = stream["avg_frame_rate"]
    if not all(isinstance(value, str) for value in (format_name, time_base, rate)):
        raise InvalidMedia("unexpected format name or time base")
    time_base = Fraction(time_base)
    if ("mp4" not in format_name.split(",") or probe_integer(container["size"]) != file_size
            or (probe_integer(stream["width"]), probe_integer(stream["height"])) != (track.width, track.height)
            or probe_integer(stream["nb_frames"]) != FRAMES or Fraction(rate) != FPS or time_base <= 0):
        raise InvalidMedia("unexpected container, dimensions or timing")

    offsets = {}
    frames = []
    starts = []
    previous_end = 0
    ticks_per_frame = time_base * FPS
    for packet in packets:
        if not isinstance(packet, dict) or not isinstance(packet.get("flags"), str):
            raise InvalidMedia("unexpected packet structure or flags")
        frame = probe_integer(packet["pts"]) * ticks_per_frame
        pos = probe_integer(packet["pos"])
        size = probe_integer(packet["size"])
        if frame.denominator != 1 or not 0 <= frame < FRAMES or frame in offsets:
            raise InvalidMedia("unexpected packet PTS")
        if not 0 <= previous_end <= pos or size <= 0 or pos + size > file_size:
            raise InvalidMedia("invalid packet bounds or order")
        frame = int(frame)
        previous_end = pos + size
        offsets[frame] = pos
        if "K" in packet["flags"]:
            frames.append(frame)
            starts.append(pos)

    if frames != list(range(0, FRAMES, track.gop)):
        raise InvalidMedia("unexpected keyframe interval")

    return {
        "id": track.name, "name": track.name, "sha": sha, "size": file_size,
        "width": track.width, "height": track.height, "frames": FRAMES,
        "fps": FPS, "durationSeconds": FRAMES / FPS, "gop": track.gop,
        "pauses": [[offsets[second * FPS], duration] for second, duration in CUTS],
        "keyframes": {"sha": sha, "size": file_size, "offsets": starts, "frames": frames},
    }


def verify_receipt(receipt):
    if not isinstance(receipt, dict) or not isinstance(receipt.get("proxies"), dict):
        raise InvalidMedia("unexpected lineage receipt structure")
    profile = receipt.get("profile")
    if not isinstance(profile, str) or profile not in PROFILES:
        raise InvalidMedia("unknown lineage profile")
    tracks = PROFILES[profile]
    original, *proxies = tracks
    if receipt["proxies"].keys() != {track.name for track in proxies}:
        raise InvalidMedia("unexpected proxies in receipt")
    digests = {original.name: receipt["original"]}
    for track in proxies:
        item = receipt["proxies"][track.name]
        if not isinstance(item, dict) or not isinstance(item.get("ssim"), dict):
            raise InvalidMedia(f"{track.name}: unexpected decoded comparison structure")
        scores = item["ssim"]
        minimum = scores["minimum"]
        mean = scores["mean"]
        if (type(scores["frames"]) is not int or scores["frames"] != FRAMES
                or type(minimum) not in (int, float) or type(mean) not in (int, float)
                or not 0.85 <= minimum <= mean <= 1):
            raise InvalidMedia(f"{track.name}: unexpected decoded comparison receipt")
        digests[track.name] = item["sha"]
    if any(not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{64}", sha) for sha in digests.values()):
        raise InvalidMedia("unexpected fixture digest")
    if len(set(digests.values())) != len(digests):
        raise InvalidMedia("duplicate representation digest")
    return tracks, digests


def write_json(path, value):
    with path.open("x", encoding="utf-8") as file:
        json.dump(value, file, separators=(",", ":"), allow_nan=False)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def read_json(path):
    def unique_keys(pairs):
        fields = {}
        for key, value in pairs:
            if key in fields:
                raise InvalidMedia("duplicate JSON field")
            fields[key] = value
        return fields

    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_keys)


def read_receipt(path):
    try:
        receipt = read_json(path)
        tracks, digests = verify_receipt(receipt)
    except (KeyError, TypeError, ValueError) as error:
        raise InvalidMedia(f"invalid lineage receipt: {error}") from error
    return receipt, tracks, digests


def ingest(source, receipt_path, output, *, probe=ffprobe):
    receipt, tracks, digests = read_receipt(receipt_path)
    extra = {path.name for path in source.iterdir() if path.suffix.lower() == ".mp4"} - digests.keys()
    if extra:
        raise InvalidMedia(f"unexpected source tracks: {', '.join(sorted(extra))}")

    output.mkdir(exist_ok=True)
    generation = Path(mkdtemp(prefix="generation-", dir=output))
    pointer = output / f".{generation.name}.json"
    ready_to_publish = False
    try:
        movies = []
        for track in tracks:
            with TemporaryDirectory(dir=generation) as scratch:
                copy = Path(scratch) / track.name
                try:
                    sha = digests[track.name]
                    size, hashes = fingerprint(source / track.name, copy, sha)
                    movie = packet_index(track, sha, size, probe(copy))
                except (KeyError, TypeError, ValueError, ZeroDivisionError) as error:
                    raise InvalidMedia(f"{track.name}: {error}") from error
            if movies:
                movie["sourceSha"] = movies[0]["sha"]
            movies.append(movie)
            write_json(generation / f"{track.name}.hashes", hashes)

        write_json(generation / "media-plan.json", movies)
        write_json(generation / "lineage.json", receipt)
        sync_directory(generation)
        write_json(pointer, {"generation": generation.name})
        sync_directory(output.parent)
        sync_directory(output)
        ready_to_publish = True
        os.replace(pointer, output / "current.json")
    finally:
        if not ready_to_publish or pointer.exists():
            pointer.unlink(missing_ok=True)
            shutil.rmtree(generation)
    try:
        sync_directory(output)
    except OSError as error:
        raise PublicationUnconfirmed(f"{output}: pointer replaced, directory sync failed: {error}") from error
    return movies


def load(output, selected):
    name = read_json(Path(output) / "current.json")["generation"]
    if not isinstance(name, str) or not re.fullmatch(r"generation-[a-z0-9_]{8}", name):
        raise InvalidMedia("invalid generation pointer")
    generation = Path(output) / name
    _, tracks, digests = read_receipt(generation / "lineage.json")
    if selected not in digests:
        raise InvalidMedia("unknown track")
    movies = read_json(generation / "media-plan.json")
    if (not isinstance(movies, list) or any(not isinstance(movie, dict) for movie in movies)
            or [movie.get("name") for movie in movies] != list(digests)):
        raise InvalidMedia("unexpected catalog tracks")
    original = movies[0]
    for track, movie in zip(tracks, movies):
        if (movie.get("id"), movie.get("width"), movie.get("height"), movie.get("gop")) != (
                track.name, track.width, track.height, track.gop):
            raise InvalidMedia("unexpected catalog representation")
        size = movie.get("size")
        if movie.get("sha") != digests[track.name] or type(size) is not int or size <= 0:
            raise InvalidMedia("unexpected catalog identity")
        parent = None if movie is original else original["sha"]
        if movie.get("sourceSha") != parent:
            raise InvalidMedia("wrong catalog parent")
    movie, = (movie for movie in movies if movie["name"] == selected)
    ref = read_json(generation / f"{selected}.hashes")
    if ref["sha"] != movie["sha"]:
        raise InvalidMedia("wrong range reference")
    return movies, movie, ref


def main():
    parser = argparse.ArgumentParser(description="Ingest the fixed synthetic seek lab fixtures")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        ingest(args.source, args.receipt, args.output)
    except KeyboardInterrupt:
        parser.exit(130, f"{parser.prog}: ingestion interrupted\n")
    except (InvalidMedia, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
