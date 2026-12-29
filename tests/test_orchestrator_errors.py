"""Offline diagnostic tests: no scientific dependencies or private data."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hermine.common.state import write_json_atomic
from hermine.common.webdav import WebDAVError
from hermine.orchestrator.jobs.errors import (
    error_entry, extract_errors, job_errors, log_errors, record_event, record_preparation,
)
from hermine.orchestrator.jobs.inbox import InvalidJob, manifest, private_directory, snapshot
from hermine.orchestrator.jobs.queue import JobQueue
from hermine.orchestrator.jobs.removal import unstarted_terminal
from hermine.orchestrator.service import Service
from test_application_fixture import git, pinned_application
from test_orchestrator_layout import FIXTURE


SOURCE = '''def run_schedule(duration, sweep):
    raise RuntimeError(f"Local iteration limit reached at {duration}s, sweep {sweep}")

def path_error(path):
    raise FileNotFoundError(f"Missing file: {path}")

def secret_error():
    raise ValueError("password=do_not_publish")

def dynamic_error(value):
    raise ValueError(value)
'''


class ErrorTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        mask = os.umask(0o077)
        self.addCleanup(os.umask, mask)
        source = self.root / 'source'
        source.mkdir()
        (source / 'src').mkdir()
        (source / 'src/example.py').write_text(SOURCE)
        git(source, 'init', '-q')
        git(source, 'add', '.')
        git(source, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
            'commit', '-qm', 'Fixture')
        self.checkout = self.root / git(source, 'rev-parse', 'HEAD')
        source.rename(self.checkout)

    def trace(self, number=2, function='run_schedule', exception='RuntimeError',
              message='Local iteration limit reached at 60.0s, sweep 123'):
        return (f'tqdm: Traceback (most recent call last):\n'
                f'  File "{self.checkout}/src/example.py", line {number}, in {function}\n'
                f'    private source snippet must never be published\n'
                f'{exception}: {message}\n')

    def test_pinned_template_and_parallel_occurrences(self):
        # A dirty working copy must not determine a public message.
        (self.checkout / 'src/example.py').write_text('raise RuntimeError("modified")')
        lines = (self.trace() + 'Failed unit: SECRET_SUBJECT_ID: RuntimeError: confidential\n'
                 + self.trace(message='different private value')).splitlines()
        entries = extract_errors(lines, self.checkout, 'h1')
        expected = error_entry('RuntimeError', task='h1',
                               message='Local iteration limit reached at <value>s, sweep <value>',
                               file='src/example.py', function='run_schedule', line=2)
        expected['occurrences'] = 2
        self.assertEqual(entries, [expected])
        self.assertNotIn('SECRET_SUBJECT_ID', json.dumps(entries))
        self.assertNotIn(str(self.root), json.dumps(entries))

    def test_dynamic_and_sensitive_messages_do_not_escape(self):
        lines = (self.trace(8, 'secret_error', 'ValueError', 'password=secret')
                 + self.trace(11, 'dynamic_error', 'ValueError', 'patient-id secret')
                 + self.trace(5, 'path_error', 'FileNotFoundError', '/private/input')).splitlines()
        entries = extract_errors(lines, self.checkout)
        self.assertEqual(len(entries), 3)
        by_function = {entry['function']: entry for entry in entries}
        self.assertIsNone(by_function['secret_error']['message'])
        self.assertIsNone(by_function['dynamic_error']['message'])
        self.assertEqual(by_function['path_error']['message'], 'Missing file: <value>')
        self.assertNotIn('/private/input', json.dumps(entries))

    def test_chained_worker_wrapper_not_counted_twice(self):
        lines = (self.trace() + '\nThe above exception was the direct cause of the following exception:\n\n'
                 + 'Traceback (most recent call last):\n'
                 + '  File "/private/venv/worker.py", line 7, in execute\n'
                 + 'WorkerError: confidential wrapper message\n').splitlines()
        entries = extract_errors(lines, self.checkout)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]['exception'], 'RuntimeError')
        self.assertEqual(entries[0]['occurrences'], 1)

    def test_untracked_external_or_mismatched_frames(self):
        (self.checkout / 'src/untracked.py').write_text(SOURCE)
        lines = (self.trace().replace('example.py', 'untracked.py')
                 + self.trace(function='private_id')
                 + self.trace().replace(str(self.checkout), '/private/elsewhere')).splitlines()
        entry, = extract_errors(lines, self.checkout)
        self.assertEqual(entry, dict(error_entry('RuntimeError'), occurrences=3))

    def test_module_launcher_and_no_traceback(self):
        entry, = extract_errors(
            ["/private/python: Error while finding module specification for 'abc.def' (ModuleNotFoundError: No module named 'abc')"],
            self.checkout)
        self.assertEqual(entry, error_entry('ModuleNotFoundError'))
        self.assertEqual(extract_errors(['ValueError: raw message'], self.checkout), [])
        path = self.root / 'missing.log'
        self.assertEqual(log_errors(path, self.checkout, 'h1'), [error_entry(task='h1')])

    def test_records_aggregate_and_publish_only_changes(self):
        run = self.root / 'runs/job'
        row = dict(job_id='job', repository='application', git_commit=self.checkout.name,
                   status='failed')
        write_json_atomic(run / 'execution.json', dict(row, campaigns=[{'name': 'campaign-01.json'}]))
        directory = run / 'campaign-001'
        write_json_atomic(directory / 'campaign.json', {'tasks': [{'id': 'h1'}]})
        record_preparation(run, ValueError('/private/path'))
        entry, = extract_errors(self.trace().splitlines(), self.checkout, 'h1')
        for _ in range(2):
            record_event(directory / 'run/errors', [entry])
        report = job_errors(run, row)
        self.assertEqual(report, job_errors(run, row))
        self.assertEqual(len(report['errors']), 2)
        scientific = next(e for e in report['errors'] if e['campaign'])
        self.assertEqual(scientific, dict(entry, campaign='campaign-01.json', occurrences=2))
        self.assertNotIn('/private/path', json.dumps(report))

        service = Service.__new__(Service)
        service.args = SimpleNamespace(timeout_s=1.)
        service.config = {'report_root': 'jobs'}
        service.runs = run.parent
        service.remote_jobs = {'job': object()}
        service.publication_generations = {}
        service.sent = {}
        service.results = set()
        with patch('hermine.orchestrator.service.publish_status'), \
                patch('hermine.orchestrator.service.publish_files', side_effect=WebDAVError('offline')) as publish:
            service.publish_row(row)
            publish.assert_called_once()
        with patch('hermine.orchestrator.service.publish_status'), \
                patch('hermine.orchestrator.service.publish_files') as publish:
            service.publish_row(row)
            service.publish_row(row)
            publish.assert_called_once()
            self.assertEqual(publish.call_args.args[0][0][0], 'errors.json')
            self.assertEqual(json.loads(publish.call_args.args[0][0][1]), report)
            service.remote_jobs['job'] = object()
            service.publish_row(row)
            self.assertEqual(publish.call_count, 2)
            service.publish_row(dict(row, status='removed'))
            self.assertEqual(publish.call_count, 2)

    def test_preparation_diagnostics_do_not_block_metadata_removal(self):
        run = self.root / 'not-started'
        record_preparation(run, ValueError('dummy'))
        record_preparation(run, ValueError('dummy'))
        row = dict(job_id='job', repository='application', status='failed')
        self.assertTrue(unstarted_terminal(row, run))
        self.assertEqual(job_errors(run, row)['errors'][0]['occurrences'], 2)
        (run / 'unexpected-directory').mkdir()
        self.assertFalse(unstarted_terminal(row, run))

    def test_error_report_filename_reserved(self):
        with self.assertRaises(InvalidJob):
            manifest(b'{"repository":"x","git_ref":"v1","campaigns":["errors.json"]}')

    def run_fixture(self, code, *, bad_runtime=False):
        state = self.root / 'state'
        commit, registry = pinned_application(self.root, state, code)
        spool, queue_dir = state / 'inbox', state / 'queue'
        for path in (spool, queue_dir):
            private_directory(path)
        config = dict(name='Failing application', check_interval_s=0.02,
                      report_interval_s=0.1, retry_delay_s=0, max_retries=0,
                      tasks=[dict(id='h1', label='H1',
                                  command=['python', '-u', '-m', 'fixture',
                                           '--output', str(self.root / 'artifact')])])
        snapshot(spool, 'job', {
            'job.json': json.dumps(dict(repository='application', git_ref=commit,
                                        campaigns=['campaign-01.json'])).encode(),
            'campaign-01.json': json.dumps(config).encode(),
        })
        queue = JobQueue(queue_dir)
        queue.admit(spool)
        queue.claim(spool)
        queue.pin_commit('job', commit, git_origin='example/application', source_root='src')
        if bad_runtime:
            write_json_atomic(state / 'runs/job/runtime.json', {})
        result = subprocess.run([sys.executable, '-u', '-m', 'hermine.orchestrator', '_execute',
                                 '--repositories', str(registry), '--state-dir', str(state),
                                 '--check-interval-s', '0.02', '--report-interval-s', '0.1'],
                                capture_output=True, text=True, timeout=60)
        row = JobQueue(queue_dir).rows['job']
        return result, row, job_errors(state / 'runs/job', row)

    def test_offline_failed_scientific_job(self):
        code = FIXTURE.replace('else:\n    (root / "sample")',
                               'else:\n    duration = 60.0\n    sweep = 786\n'
                               '    raise RuntimeError(f"Local iteration limit reached at {duration}s, sweep {sweep}")\n'
                               '    (root / "sample")')
        result, row, report = self.run_fixture(code)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(row['status'], 'failed')
        entry, = report['errors']
        self.assertEqual(entry['campaign'], 'campaign-01.json')
        self.assertEqual(entry['task'], 'h1')
        self.assertEqual(entry['exception'], 'RuntimeError')
        self.assertEqual(entry['file'], 'src/fixture.py')
        self.assertEqual(entry['message'], 'Local iteration limit reached at <value>s, sweep <value>')
        self.assertEqual(entry['occurrences'], 1)
        self.assertNotIn('786', entry['message'])


    def test_offline_planning_failure(self):
        code = FIXTURE.replace('    print(json.dumps(plan))',
                               '    raise ModuleNotFoundError(str(root))')
        result, row, report = self.run_fixture(code)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertEqual(row['status'], 'failed')
        entry, = report['errors']
        self.assertEqual(entry['campaign'], 'campaign-01.json')
        self.assertEqual(entry['task'], 'h1')
        self.assertEqual(entry['exception'], 'ModuleNotFoundError')
        self.assertEqual(entry['file'], 'src/fixture.py')
        self.assertEqual(entry['occurrences'], 1)

    def test_offline_preparation_failure(self):
        result, row, report = self.run_fixture(FIXTURE, bad_runtime=True)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertEqual(row['status'], 'preparing')
        self.assertEqual(row['preparation_failures'], 1)
        entry, = report['errors']
        self.assertIsNone(entry['campaign'])
        self.assertIsNone(entry['task'])
        self.assertEqual(entry['exception'], 'PythonRuntimeError')
        self.assertEqual(entry['occurrences'], 1)


if __name__ == '__main__':
    unittest.main()
