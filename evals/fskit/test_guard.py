import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import guarded


class GuardTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.work = self.base / 'guard-output'
        self.meter = self.base / 'meter.log'
        self.meter.touch()
        self.flag = self.base / 'offline'
        self.case = ''
        self.modes = []
        self.request_count = 0
        self.started_at = 1798680000.0
        self.patch(guarded, 'time', time=lambda: self.started_at)
        self.patch(guarded, 'source_identity', return_value=(1, 2, 299392013))
        self.patch(guarded, 'blender', side_effect=self.blender)
        self.patch(guarded, 'media_command', side_effect=self.media_command)

    def patch(self, target, name, **options):
        patcher = mock.patch.object(target, name, **options)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def add_event(self, code, route=guarded.MOVIE_ROUTE, **overrides):
        self.request_count += 1
        fields = {
            'complete': self.started_at + 3.0,
            'route': route,
            'code': code,
            'range': 'bytes=0-9',
            'size': 10 if code == 206 else 0,
            'received': 0,
            'elapsed': 1.0,
            'id': f'{self.request_count:016x}',
            'version': guarded.MOVIE_SHA,
            'started': self.started_at + 1.0,
        }
        fields.update(overrides)
        with self.meter.open('a') as stream:
            print(json.dumps(list(fields.values())), file=stream)

    def blender(self, base, work, _movie, mode):
        self.modes.append(mode)
        self.assertEqual(base, self.base)
        self.assertEqual(work, self.work)
        project = work / 'cut.blend'
        if mode == 'interrupted':
            version = '0' * 64 if self.case == 'wrong warm version' else guarded.MOVIE_SHA
            self.add_event(206, version=version, started=self.started_at - 2.0)
            project.write_bytes(b'checkpoint')
            project.chmod(0o400)
            details = project.stat()
            digest = hashlib.sha256(project.read_bytes()).hexdigest()
            cursor = self.meter.stat().st_size
            os.link(work / '.outage-owner', self.flag)
            if self.case != 'missing fault evidence':
                self.add_event(503, started=self.started_at - 1.0)
            if self.case == 'fault timeout':
                raise subprocess.TimeoutExpired(mode, 90)
            return (
                f'GUARD project {details.st_dev} {details.st_ino} {digest}\n'
                f'GUARD fault-target 1153 {cursor}\n'
                'GUARD fault-complete FINISHED\n'
            )

        self.assertFalse(self.flag.exists())
        self.assertFalse((work / 'accepted.mp4').exists())
        if self.case == 'clean timeout':
            raise subprocess.TimeoutExpired(mode, 90)
        if self.case != 'missing stage':
            (work / 'staged.mp4').write_bytes(b'candidate')
        if self.case == 'project changed':
            project.chmod(0o600)
            project.write_bytes(b'changed')
            project.chmod(0o400)
        if self.case == 'truncated meter':
            self.meter.write_bytes(b'')
        elif self.case == 'malformed meter':
            with self.meter.open('ab') as stream:
                stream.write(b'incomplete record')
        elif self.case != 'missing clean evidence':
            overrides = {
                'short range': {'size': 9},
                'overlong range': {'size': 11},
                'range beyond movie': {'range': 'bytes=299392003-299392013', 'size': 11},
                'clipped final range': {'range': 'bytes=299392003-299392012'},
                'duplicate ID': {'id': '0000000000000001'},
                'malformed ID': {'id': '000000000000000A'},
                'version changed': {'version': '0' * 64},
                'started before cursor': {'started': self.started_at - 1.0},
                'started at cursor': {'started': self.started_at},
                'nonfinite start': {'started': float('nan')},
                'started after completion': {'started': self.started_at + 4.0},
            }
            self.add_event(206, **overrides.get(self.case, {}))
        if self.case == 'clean content error':
            self.add_event(503)
        if self.case == 'preexisting content error':
            self.add_event(503, started=self.started_at - 1.0)
        if self.case == 'unexpected content':
            self.add_event(206, '/content/other.mp4')
        if self.case == 'missing completion marker':
            return ''
        if self.case == 'Blender error':
            return 'Error: incomplete decoder output\nGUARD export-complete\n'
        if self.case == 'concurrent accepted file':
            (work / 'accepted.mp4').write_bytes(b'other job')
        return 'GUARD export-complete\n'

    def media_command(self, args):
        if args[0] == 'ffprobe':
            return json.dumps({'streams': [{
                'codec_type': 'video',
                'width': 640, 'height': 360, 'avg_frame_rate': '24/1',
                'nb_read_frames': '23' if self.case == 'missing frame' else '24',
            }]})
        if self.case == 'decode failure':
            raise guarded.GuardError('ffmpeg failed')
        if self.case == 'wrong digest':
            return 'SHA256=incorrect\n'
        return guarded.EXPECTED_DIGEST + '\n'

    def check_failure(self, case, message):
        self.case = case
        with self.assertRaisesRegex((guarded.GuardError, OSError, subprocess.TimeoutExpired), message):
            guarded.run(self.base)
        self.assertFalse((self.work / 'accepted.mp4').exists())
        self.assertFalse(self.flag.exists())

    def test_success_from_empty_directory(self):
        self.work.mkdir()
        guarded.run(self.base)
        self.assertEqual(self.modes, ['interrupted', 'reopened'])
        self.assertEqual((self.work / 'accepted.mp4').read_bytes(), b'candidate')
        self.assertFalse(self.flag.exists())

    def test_missing_fault_evidence(self):
        self.check_failure('missing fault evidence', 'lacks fresh ranged 503')
        self.assertEqual(self.modes, ['interrupted'])

    def test_fault_timeout(self):
        self.check_failure('fault timeout', 'timed out')
        self.assertEqual(self.modes, ['interrupted'])

    def test_clean_timeout(self):
        self.check_failure('clean timeout', 'timed out')

    def test_missing_project_integrity(self):
        self.check_failure('project changed', 'project changed')

    def test_wrong_digest(self):
        self.check_failure('wrong digest', 'wrong decoded digest')

    def test_failed_decode(self):
        self.check_failure('decode failure', 'ffmpeg failed')

    def test_missing_frame(self):
        self.check_failure('missing frame', 'frame count')

    def test_missing_stage(self):
        self.check_failure('missing stage', 'staged.mp4')

    def test_missing_clean_evidence(self):
        self.check_failure('missing clean evidence', 'no fresh movie range evidence')

    def test_clean_content_error(self):
        self.check_failure('clean content error', 'has content errors')

    def test_preexisting_content_error_fails_even_with_fresh_success(self):
        self.check_failure('preexisting content error', 'has content errors')

    def test_range_starting_before_rerender_cannot_establish_freshness(self):
        self.check_failure('started before cursor', 'no fresh movie range evidence')

    def test_range_starting_at_rerender_cutoff_cannot_establish_freshness(self):
        self.check_failure('started at cursor', 'no fresh movie range evidence')

    def test_duplicate_warm_request_id_in_rerender(self):
        self.check_failure('duplicate ID', 'duplicate meter request ID')

    def test_wrong_warm_version(self):
        self.check_failure('wrong warm version', 'movie version differs')
        self.assertEqual(self.modes, ['interrupted'])

    def test_version_changed_during_reopen(self):
        self.check_failure('version changed', 'movie version differs')

    def test_malformed_request_id(self):
        self.check_failure('malformed ID', 'malformed meter record')

    def test_nonfinite_request_start(self):
        self.check_failure('nonfinite start', 'malformed meter record')

    def test_request_start_after_its_completion(self):
        self.check_failure('started after completion', 'malformed meter record')

    def test_short_range(self):
        self.check_failure('short range', 'incorrect partial content length')

    def test_overlong_range(self):
        self.check_failure('overlong range', 'incorrect partial content length')

    def test_success_range_beyond_movie(self):
        self.check_failure('range beyond movie', 'invalid movie range evidence')

    def test_clipped_final_range_can_be_exact(self):
        self.case = 'clipped final range'
        guarded.run(self.base)
        self.assertTrue((self.work / 'accepted.mp4').is_file())

    def test_unexpected_content(self):
        self.check_failure('unexpected content', 'unexpected content traffic')

    def test_truncated_meter(self):
        self.check_failure('truncated meter', 'meter log truncated')

    def test_malformed_meter(self):
        self.check_failure('malformed meter', 'incomplete meter record')

    def test_missing_completion_marker(self):
        self.check_failure('missing completion marker', 'missing or duplicate Blender evidence')

    def test_blender_error(self):
        self.check_failure('Blender error', 'Blender reported an error')

    def test_existing_flag_is_untouched(self):
        self.flag.write_bytes(b'other job')
        with self.assertRaisesRegex(guarded.GuardError, 'must start online'):
            guarded.run(self.base)
        self.assertEqual(self.flag.read_bytes(), b'other job')
        self.assertFalse(self.work.exists())

    def test_candidate_never_replaces_existing_output(self):
        self.case = 'concurrent accepted file'
        with self.assertRaises(FileExistsError):
            guarded.run(self.base)
        self.assertEqual((self.work / 'accepted.mp4').read_bytes(), b'other job')

    def test_stale_output_directory_is_rejected(self):
        self.work.mkdir()
        stage = self.work / 'staged.mp4'
        stage.write_bytes(b'previous run')
        with self.assertRaisesRegex(guarded.GuardError, 'guard-output must be empty'):
            guarded.run(self.base)
        self.assertFalse((self.work / 'accepted.mp4').exists())
        self.assertEqual(stage.read_bytes(), b'previous run')


class ControlComparison(unittest.TestCase):
    def test_live_export_matches_online_control(self):
        base = Path(__file__).resolve().parent
        control = base / 'blender-output' / 'export.mp4'
        accepted = base / 'guard-output' / 'accepted.mp4'
        if not control.is_file() or not accepted.is_file():
            self.skipTest('requires live control and accepted export')
        self.assertEqual(guarded.digest(accepted), guarded.digest(control))


if __name__ == '__main__':
    unittest.main()
