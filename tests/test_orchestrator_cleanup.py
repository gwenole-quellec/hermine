"""Regression tests for shared helpers and the separation of job/task retries."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine.common.state import sync_directory, write_json_atomic
from hermine.common.validation import valid_git_ref, valid_id, valid_public_label
from hermine.orchestrator.jobs.inbox import manifest, private_directory, snapshot
from hermine.orchestrator.jobs.queue import ACTIVE, JobQueue, QueueError
from hermine.orchestrator.runtime.dependencies import environment_id, environment_identity
from hermine.orchestrator.runtime.repositories import GitVersions, UnapprovedRef
from test_orchestrator_layout import FIXTURE
from test_application_fixture import fixture_runtime


class CleanupTests(unittest.TestCase):
    def test_shared_identifier_and_label_rules(self):
        for value in ('a', 'A_0-9', 'a' * 64):
            self.assertTrue(valid_id(value))
            self.assertTrue(valid_public_label(value))
        for value in (None, '', '.a', 'a' * 65, 'a/b', 'é'):
            self.assertFalse(valid_id(value))
            self.assertFalse(valid_public_label(value))
        self.assertTrue(valid_public_label('Task 1.2'))
        self.assertFalse(valid_id('Task 1.2'))

    def test_reference_syntax_and_repository_policy_are_distinct(self):
        for ref in ('orchestrator-v4.0', 'release/v4', 'a' * 40):
            self.assertTrue(valid_git_ref(ref))
            self.assertEqual(manifest(json.dumps({'repository': 'application', 'git_ref': ref,
                'campaigns': ['campaign.json']}).encode())['git_ref'], ref)
        for ref in ('', 'a..b', 'a/.b', 'a/b.lock', 'a/', 'a//b', 'refs/tags/old', 'é', None):
            self.assertFalse(valid_git_ref(ref))
        versions = GitVersions.__new__(GitVersions)
        # Never resolve fully qualified refs.
        with self.assertRaises(UnapprovedRef):
            versions.resolve('refs/tags/old')

    def test_environment_identifier_is_byte_compatible(self):
        for identity in (
            {'z': ['a', 'é'], 'a': {'b': True, 'c': None}},
            environment_identity(b'[project]\nname="fixture"\ndependencies=["numpy>=1"]\n'),
        ):
            previous = hashlib.sha256(json.dumps(
                identity, sort_keys=True, separators=(',', ':'),
                ensure_ascii=True, allow_nan=False).encode('ascii')).hexdigest()
            self.assertEqual(environment_id(identity), previous)

    def test_directory_sync_closes_descriptor_on_error(self):
        with patch('hermine.common.state.os.open', return_value=42) as opened, \
                patch('hermine.common.state.os.fsync', side_effect=OSError('fixture')) as flush, \
                patch('hermine.common.state.os.close') as closed:
            with self.assertRaises(OSError):
                sync_directory(Path('/fixture'))
            opened.assert_called_once_with(Path('/fixture'), os.O_RDONLY | os.O_DIRECTORY)
            flush.assert_called_once_with(42)
            closed.assert_called_once_with(42)

    def test_atomic_json_syncs_parent(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / 'data.json'
            with patch('hermine.common.state.sync_directory', wraps=sync_directory) as sync:
                write_json_atomic(path, {'fixture': True})
                sync.assert_called_once_with(path.parent)
                self.assertEqual(json.loads(path.read_text()), {'fixture': True})

    def test_job_queue_has_no_retry_wait_transition(self):
        old = os.umask(0o077)
        try:
            with tempfile.TemporaryDirectory() as d:
                spool, queue = Path(d) / 'inbox', Path(d) / 'queue'
                private_directory(spool)
                private_directory(queue)
                snapshot(spool, 'job', {
                    'job.json': b'{"repository":"application","git_ref":"tag","campaigns":["campaign.json"]}',
                    'campaign.json': b'{"name":"Fixture","tasks":[{}]}',
                })
                q = JobQueue(queue)
                q.admit(spool)
                q.claim(spool)
                self.assertEqual(ACTIVE, {'preparing', 'running'})
                with self.assertRaises(QueueError):
                    q.transition('job', 'retry_wait', expected='preparing')
                self.assertEqual(JobQueue(queue).active()['status'], 'preparing')
                q.transition('job', 'running', expected='preparing')
                with self.assertRaises(QueueError):
                    q.transition('job', 'retry_wait', expected='running')
                q.transition('job', 'interrupted', expected='running')
                self.assertIsNone(JobQueue(queue).active())
        finally:
            os.umask(old)

    def test_campaign_scientific_retry_still_runs(self):
        with tempfile.TemporaryDirectory() as d:
            base = Path(d).resolve()
            checkout = base / 'repo'
            source = checkout / 'src'
            source.mkdir(parents=True)
            fixture = FIXTURE.replace(
                'else:\n    (root / "sample").mkdir',
                'else:\n    root.mkdir(parents=True, exist_ok=True)\n'
                '    marker = root / ".fail-once"\n'
                '    if not marker.exists():\n'
                '        marker.write_text("first attempt")\n'
                '        raise SystemExit(1)\n'
                '    (root / "sample").mkdir', 1)
            self.assertNotEqual(fixture, FIXTURE)
            (source / 'fixture.py').write_text(fixture)
            output, run, config = base / 'output', base / 'run', base / 'campaign.json'
            config.write_text(json.dumps({
                'name': 'Retry fixture', 'check_interval_s': 0.02,
                'report_interval_s': 0.1, 'retry_delay_s': 0.1, 'max_retries': 1,
                'tasks': [{'id': 'fixture', 'label': 'Fixture',
                           'command': ['python', '-u', '-m', 'fixture',
                                       '--output', str(output)]}],
            }))
            fixture_runtime(base, base / 'job-runtime')
            proc = subprocess.run([sys.executable, '-m', 'hermine.orchestrator', '_campaign',
                                   str(config), str(run), str(checkout), 'src',
                                   str(base / 'job-runtime/runtime.json')],
                                  capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stdout + proc.stderr)
            row = json.loads((run / 'campaign_state.json').read_text())['tasks'][0]
            self.assertEqual(row['status'], 'success')
            self.assertEqual(row['attempts'], 2)
            self.assertEqual(row['failures'], 1)
            self.assertIn('retry_wait', proc.stdout)
            self.assertEqual((output / 'sample/result.txt').read_text(), 'success')


if __name__ == '__main__':
    unittest.main()
