from contextlib import redirect_stderr
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import ingest


class IngestTest(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        root = Path(work.name)
        self.source = root / "native"
        self.source.mkdir()
        self.output = root / "output"
        self.receipt_path = root / "lineage.json"
        self.bodies = {}
        self.metadata = {}
        self.probes = []
        self.last_copy = None
        self.receipt = {"profile": "comparison", "proxies": {}}
        for number, track in enumerate(ingest.PROFILES["comparison"]):
            body = bytes((number,)) * ingest.BLOCK + bytes((number + 1,)) * (ingest.BLOCK + 11)
            self.bodies[track.name] = body
            (self.source / track.name).write_bytes(body)
            digest = sha256(body).hexdigest()
            if number == 0:
                self.receipt["original"] = digest
            else:
                self.receipt["proxies"][track.name] = {
                    "sha": digest, "ssim": {"frames": ingest.FRAMES, "minimum": 0.9, "mean": 0.95},
                }
            order = list(range(ingest.FRAMES))
            order[1], order[2] = order[2], order[1]
            self.metadata[track.name] = {
                "streams": [{"width": track.width, "height": track.height, "avg_frame_rate": "24/1",
                             "time_base": "1/12288", "nb_frames": str(ingest.FRAMES)}],
                "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "size": str(len(body))},
                "packets": [{"pts": frame * 512, "pos": str(1024 + position * 10), "size": "9",
                             "flags": "K__" if frame % track.gop == 0 else "___"}
                            for position, frame in enumerate(order)],
            }
        self.write_receipt()

    def write_receipt(self):
        self.receipt_path.write_text(json.dumps(self.receipt))

    def probe(self, path):
        self.assertNotEqual(path.parent, self.source)
        if self.last_copy is not None:
            self.assertFalse(self.last_copy.exists())
        self.last_copy = path
        self.assertEqual(path.read_bytes(), self.bodies[path.name])
        self.probes.append(path.name)
        return self.metadata[path.name]

    def publish(self):
        return ingest.ingest(self.source, self.receipt_path, self.output, probe=self.probe)

    def snapshot(self):
        files = set(self.output.iterdir())
        pointer = (self.output / "current.json").read_bytes()
        return files, pointer

    def test_catalog_and_single_and_pair_ranges(self):
        self.publish()
        names = [track.name for track in ingest.PROFILES["comparison"]]
        self.assertEqual(self.probes, names)
        for track in ingest.PROFILES["comparison"]:
            movies, selected, ref = ingest.load(self.output, track.name)
            self.assertEqual([movie["name"] for movie in movies], names)
            if track.name != "stream.mp4":
                self.assertEqual(selected["sourceSha"], self.receipt["original"])
            body = self.bodies[track.name]
            self.assertEqual(selected["keyframes"], {
                "sha": sha256(body).hexdigest(), "size": len(body),
                "offsets": list(range(1024, 1024 + ingest.FRAMES * 10, track.gop * 10)),
                "frames": list(range(0, ingest.FRAMES, track.gop)),
            })
            self.assertEqual(selected["pauses"], [
                [1024 + 8 * 24 * 10, 350], [1024 + 22 * 24 * 10, 1500],
                [1024 + 43 * 24 * 10, 600], [1024 + 80 * 24 * 10, 350],
            ])
            self.assertEqual(ref["sha"], selected["keyframes"]["sha"])
            block = ingest.BLOCK
            spans = [(0, block), (block, 2 * block), (0, 2 * block),
                     (2 * block, len(body)), (block, len(body))]
            self.assertEqual(ref["blocks"], {
                f"bytes={start}-{end - 1}": sha256(body[start:end]).hexdigest() for start, end in spans
            })

    def select_preview(self):
        self.receipt["profile"] = "preview"
        del self.receipt["proxies"]["proxy.mp4"]
        (self.source / "proxy.mp4").unlink()
        self.write_receipt()

    def test_preview_catalog_binds_exactly_original_and_short_gop_proxy(self):
        self.select_preview()
        self.publish()
        names = ["stream.mp4", "proxy-small.mp4"]
        self.assertEqual(self.probes, names)
        movies, proxy, _ = ingest.load(self.output, "proxy-small.mp4")
        self.assertEqual([movie["name"] for movie in movies], names)
        self.assertEqual((proxy["width"], proxy["height"], proxy["gop"]), (640, 360, 6))
        self.assertEqual(proxy["sourceSha"], ingest.load(self.output, "stream.mp4")[1]["sha"])
        with self.assertRaisesRegex(ingest.InvalidMedia, "unknown track"):
            ingest.load(self.output, "proxy.mp4")

    def test_preview_rejects_missing_extra_and_stale_sources(self):
        self.select_preview()
        self.publish()
        before = self.snapshot()
        extra = self.source / "proxy.mp4"
        extra.write_bytes(self.bodies["proxy.mp4"])
        with self.assertRaisesRegex(ingest.InvalidMedia, "unexpected source tracks"):
            self.publish()
        extra.unlink()
        proxy = self.source / "proxy-small.mp4"
        proxy.write_bytes(self.bodies["proxy.mp4"])
        with self.assertRaisesRegex(ingest.InvalidMedia, "unexpected fixture identity"):
            self.publish()
        proxy.unlink()
        with self.assertRaises(FileNotFoundError):
            self.publish()
        self.assertEqual(self.snapshot(), before)

    def test_receipt_requires_exact_profile_tracks(self):
        self.publish()
        before = self.snapshot()
        proxies = self.receipt["proxies"]
        for profile, entries in (
            ("preview", proxies),
            ("preview", {"proxy.mp4": proxies["proxy.mp4"]}),
            ("comparison", {"proxy-small.mp4": proxies["proxy-small.mp4"]}),
            ("preview", {}),
            ("unknown", proxies),
            (None, proxies),
        ):
            with self.subTest(profile=profile, proxies=entries.keys()):
                receipt = {**self.receipt, "proxies": entries}
                if profile is None:
                    del receipt["profile"]
                else:
                    receipt["profile"] = profile
                self.receipt_path.write_text(json.dumps(receipt))
                with self.assertRaises(ingest.InvalidMedia):
                    self.publish()
                self.assertEqual(self.snapshot(), before)

    def test_receipt_rejects_duplicate_keys_before_probing(self):
        self.publish()
        before = self.snapshot()
        self.probes.clear()
        for profile, conflicting in (("comparison", "preview"), ("preview", "comparison")):
            if profile == "preview":
                self.select_preview()
            valid = json.dumps(self.receipt)
            for malformed in (
                f'{{"profile": "{conflicting}", ' + valid[1:],
                valid.replace('"minimum": 0.9', '"minimum": 0.1, "minimum": 0.9', 1),
            ):
                with self.subTest(receipt=malformed):
                    self.receipt_path.write_text(malformed)
                    with self.assertRaisesRegex(ingest.InvalidMedia, "duplicate JSON field"):
                        self.publish()
                    self.assertEqual(self.probes, [])
                    self.assertEqual(self.snapshot(), before)

    def test_load_rejects_duplicate_generation_fields(self):
        self.publish()
        pointer = self.output / "current.json"
        valid = pointer.read_text()
        pointer.write_text('{"generation": "generation-00000000", ' + valid[1:])
        with self.assertRaisesRegex(ingest.InvalidMedia, "duplicate JSON field"):
            ingest.load(self.output, "stream.mp4")

    def test_load_rejects_catalog_from_other_profile(self):
        comparison = self.publish()
        self.select_preview()
        self.publish()
        pointer = self.output / "current.json"
        generation = self.output / json.loads(pointer.read_text())["generation"]
        catalog = generation / "media-plan.json"
        catalog.write_text(json.dumps(comparison))
        with self.assertRaisesRegex(ingest.InvalidMedia, "unexpected catalog tracks"):
            ingest.load(self.output, "proxy-small.mp4")
        mixed = [comparison[0], {**comparison[1], "name": "proxy-small.mp4"}]
        catalog.write_text(json.dumps(mixed))
        with self.assertRaisesRegex(ingest.InvalidMedia, "unexpected catalog representation"):
            ingest.load(self.output, "proxy-small.mp4")
        lineage = generation / "lineage.json"
        lineage.write_text(json.dumps({**self.receipt, "profile": "comparison"}))
        with self.assertRaisesRegex(ingest.InvalidMedia, "unexpected proxies in receipt"):
            ingest.load(self.output, "proxy-small.mp4")

    def test_refresh_keeps_prior_generation(self):
        self.publish()
        files, pointer = self.snapshot()
        self.publish()
        refreshed, new_pointer = self.snapshot()
        self.assertNotEqual(pointer, new_pointer)
        self.assertEqual(len(refreshed - files), 1)
        self.assertEqual(files - refreshed, set())
        for directory in (p for p in refreshed if p.is_dir()):
            self.assertEqual({file.name for file in directory.iterdir()}, {
                "media-plan.json", "lineage.json", "stream.mp4.hashes",
                "proxy.mp4.hashes", "proxy-small.mp4.hashes",
            })

    def test_missing_proxy_leaves_previous_generation(self):
        self.publish()
        before = self.snapshot()
        (self.source / "proxy-small.mp4").unlink()
        with self.assertRaises(FileNotFoundError):
            self.publish()
        self.assertEqual(self.snapshot(), before)
        ingest.load(self.output, "proxy-small.mp4")

    def test_replacement_failure_leaves_previous_generation(self):
        self.publish()
        before = self.snapshot()
        with patch.object(ingest.os, "replace", side_effect=OSError("injected replace failure")):
            with self.assertRaises(OSError):
                self.publish()
        self.assertEqual(self.snapshot(), before)
        ingest.load(self.output, "stream.mp4")

    def test_failed_probe_exits_cleanly_and_removes_stage(self):
        self.publish()
        before = self.snapshot()
        argv = ["ingest.py", "--source", str(self.source), "--receipt", str(self.receipt_path),
                "--output", str(self.output)]
        failures = [(KeyboardInterrupt(), 130, "interrupted"),
                    (subprocess.TimeoutExpired("ffprobe", 120), 1, "timed out"),
                    (subprocess.CalledProcessError(1, "ffprobe"), 1, "non-zero exit status")]
        for failure, status, diagnostic in failures:
            with self.subTest(failure=type(failure)):
                error_output = StringIO()
                with patch("sys.argv", argv), redirect_stderr(error_output):
                    with patch.object(ingest.subprocess, "check_output", side_effect=failure) as probe:
                        with self.assertRaises(SystemExit) as result:
                            ingest.main()
                self.assertEqual(result.exception.code, status)
                self.assertIn(diagnostic, error_output.getvalue())
                self.assertNotIn("Traceback", error_output.getvalue())
                self.assertEqual(probe.call_args.kwargs["timeout"], 120)
                self.assertEqual(self.snapshot(), before)
        ingest.load(self.output, "stream.mp4")

    def test_interrupt_after_rename_keeps_complete_generation(self):
        self.publish()
        files, pointer = self.snapshot()
        replace = ingest.os.replace

        def interrupt_after_rename(source, destination):
            replace(source, destination)
            raise KeyboardInterrupt

        with patch.object(ingest.os, "replace", side_effect=interrupt_after_rename):
            with self.assertRaises(KeyboardInterrupt):
                self.publish()
        refreshed, new_pointer = self.snapshot()
        self.assertNotEqual(pointer, new_pointer)
        self.assertEqual(files - refreshed, set())
        self.assertEqual(len(refreshed - files), 1)
        ingest.load(self.output, "stream.mp4")

    def test_durability_failure_after_commit_keeps_complete_generation(self):
        original_sync = ingest.sync_directory

        def fail_after_publish(path):
            if (self.output / "current.json").exists():
                raise OSError("injected durability failure")
            original_sync(path)

        with patch.object(ingest, "sync_directory", side_effect=fail_after_publish):
            with self.assertRaises(ingest.PublicationUnconfirmed):
                self.publish()
        ingest.load(self.output, "stream.mp4")

    def test_wrong_identity_and_stale_parent(self):
        self.publish()
        before = self.snapshot()
        original = self.receipt["original"]
        for name in ("stream.mp4", "proxy.mp4"):
            with self.subTest(name=name):
                media = self.source / name
                altered = self.bodies[name][:-1] + b"X"
                media.write_bytes(altered)
                with self.assertRaises(ingest.InvalidMedia):
                    self.publish()
                media.write_bytes(self.bodies[name])
                self.assertEqual(self.snapshot(), before)
        self.receipt["original"] = "0" * 64
        self.write_receipt()
        with self.assertRaises(ingest.InvalidMedia):
            self.publish()
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(ingest.load(self.output, "stream.mp4")[1]["sha"], original)

    def test_invalid_decoded_comparison(self):
        self.receipt["proxies"]["proxy.mp4"]["ssim"]["minimum"] = float("nan")
        self.write_receipt()
        with self.assertRaises(ingest.InvalidMedia):
            self.publish()
        self.assertFalse(self.output.exists())

    def test_duplicate_representation_digest(self):
        self.receipt["proxies"]["proxy.mp4"]["sha"] = self.receipt["original"]
        self.write_receipt()
        with self.assertRaises(ingest.InvalidMedia):
            self.publish()
        self.assertFalse(self.output.exists())

    def test_invalid_packet_metadata(self):
        self.publish()
        before = self.snapshot()
        name = "proxy-small.mp4"
        for field, invalid in (("size", "0"), ("pos", "-1"), ("pos", "1024"),
                               ("size", str(len(self.bodies[name]))), ("pts", 0),
                               ("pts", 513), ("pts", 512.5), ("flags", "K__"), ("flags", ["K"]), ("flags", None)):
            with self.subTest(field=field, invalid=invalid):
                packet = self.metadata[name]["packets"][1]
                old = packet[field]
                packet[field] = invalid
                with self.assertRaises(ingest.InvalidMedia):
                    self.publish()
                packet[field] = old
                self.assertEqual(self.snapshot(), before)

    def test_malformed_probe_responses(self):
        self.publish()
        before = self.snapshot()
        name = "proxy-small.mp4"
        for field, malformed in (("format", []), ("format", {"format_name": None}),
                                 ("streams", [None]), ("packets", {})):
            with self.subTest(field=field, malformed=malformed):
                response = self.metadata[name]
                old = response[field]
                response[field] = malformed
                with self.assertRaises(ingest.InvalidMedia):
                    self.publish()
                response[field] = old
                self.assertEqual(self.snapshot(), before)

    def test_malformed_lineage_receipts(self):
        self.publish()
        before = self.snapshot()
        malformed_receipts = [
            "[", "null", '{"proxies":[]}',
            json.dumps({**self.receipt, "proxies": {**self.receipt["proxies"], "proxy.mp4": []}}),
            json.dumps({**self.receipt, "proxies": {**self.receipt["proxies"], "proxy.mp4": {"ssim": []}}}),
        ]
        for malformed in malformed_receipts:
            with self.subTest(malformed=malformed):
                self.receipt_path.write_text(malformed)
                with self.assertRaises(ingest.InvalidMedia):
                    self.publish()
                self.assertEqual(self.snapshot(), before)

    def test_wrong_container_size(self):
        self.metadata["proxy.mp4"]["format"]["size"] = "4242"
        with self.assertRaises(ingest.InvalidMedia):
            self.publish()
        self.assertEqual(list(self.output.iterdir()), [])

    def test_bad_pointer(self):
        self.publish()
        (self.output / "current.json").write_text('{"generation":"../generation-deadbeef"}')
        with self.assertRaises(ingest.InvalidMedia):
            ingest.load(self.output, "stream.mp4")


if __name__ == "__main__":
    unittest.main()
