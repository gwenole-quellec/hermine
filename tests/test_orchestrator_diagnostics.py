"""Offline diagnostic integration, shared accounting and cadence tests."""

import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hermine.common.filesystems import statvfs_usage
from hermine.common.webdav import WebDAVError
from hermine.diagnostics.report import format_filesystems
from hermine.diagnostics.snapshot import collect_snapshot
from hermine.diagnostics.storage import directory_usage, disk_usage
from hermine.orchestrator.resources import disk_violation, filesystem_usage
from hermine.orchestrator.service import Service


GIB = 1024 ** 3
STATS = SimpleNamespace(f_blocks=100, f_bfree=70, f_bavail=60,
                        f_frsize=GIB, f_bsize=GIB,
                        f_files=1000, f_favail=900)


class DiagnosticTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.artifacts = self.root / 'artifacts'
        self.models = self.artifacts / 'models'
        self.models.mkdir(parents=True)
        self.service = Service.__new__(Service)
        self.service.args = SimpleNamespace(poll_interval_s=3600., diagnostics_interval_s=3600., timeout_s=2.)
        self.service.stop = threading.Event()
        self.service.admission_needed = threading.Event()
        self.service.config = dict(url='https://example.invalid/', username='test',
                                   password='test', report_root='jobs')
        self.service.diagnostic_directories = {
            'Artifacts': str(self.artifacts), 'Models': str(self.models)}
        self.service.remote_jobs = {}
        self.service.spool = self.root / 'inbox'
        self.service.queue = self.root / 'queue'
        self.service.removal = Mock()
        self.service.removal_lock = threading.Lock()
        self.report = {'Measured at (UTC)': '2026-12-26T00:00:00+00:00',
                       'Directories': {'Artifacts': {'Size': '1.00 GiB'}}}

    def test_guard_and_diagnostics_use_same_accounting(self):
        expected = statvfs_usage(STATS)
        with patch('os.statvfs', return_value=STATS), \
                patch('hermine.diagnostics.storage.run_command', return_value='Mounted on\n/test mount\n'):
            guard = filesystem_usage(self.root)
            disk, = disk_usage()
        self.assertEqual(disk, expected)
        self.assertEqual(guard['capacity_bytes'], disk['total_bytes'])
        self.assertEqual(guard['available_bytes'], 60 * GIB)
        self.assertEqual(guard['available_bytes'], disk['available_bytes'])
        self.assertEqual(guard['used_percent'], disk['used_percent'])
        self.assertEqual(guard['inode_used_percent'], disk['inodes_used_percent'])
        self.assertAlmostEqual(disk['used_percent'], 100 * 30 / 90)
        self.assertNotIn('/test mount', json.dumps(disk))

    def test_unavailable_volume_is_not_silently_omitted(self):
        with patch('os.statvfs', side_effect=PermissionError), \
                patch('hermine.diagnostics.storage.run_command', return_value='Mounted on\n/private mount\n'):
            disks = disk_usage()
        self.assertEqual(format_filesystems(disks), {'Volume 1': 'Error: PermissionError'})

    def test_directory_size_is_measured_only_once_for_formatted_report(self):
        with patch('os.statvfs', return_value=STATS), \
                patch('hermine.diagnostics.storage.run_command', return_value='1024\tignored\n') as command:
            directory = directory_usage(self.artifacts, include_apparent=False)
        command.assert_called_once_with('du', '-s', '-x', '-B1', '--', str(self.artifacts))
        self.assertEqual(directory['filesystem_available_bytes'], 60 * GIB)
        self.assertEqual(directory['allocated_bytes'], 1024)
        self.assertNotIn('apparent_bytes', directory)
        # Raw diagnostic callers can still opt for apparent size (default).
        with patch('os.statvfs', return_value=STATS), \
                patch('hermine.diagnostics.storage.run_command', side_effect=['1024\tx', '1000\tx']) as command:
            self.assertEqual(directory_usage(self.artifacts)['apparent_bytes'], 1000)
            self.assertEqual(command.call_count, 2)

    def test_safety_loop_never_uses_slow_diagnostic(self):
        with patch('os.statvfs', return_value=STATS), \
                patch('hermine.diagnostics.storage.run_command') as command, \
                patch('hermine.diagnostics.snapshot.collect_resources') as collect, \
                patch('hermine.orchestrator.service.publish_files') as publish:
            self.assertIsNone(disk_violation(self.root, (self.artifacts,), 90., 1.))
        command.assert_not_called()
        collect.assert_not_called()
        publish.assert_not_called()

    def test_diagnostics_publish_at_root_without_reading_jobs(self):
        with patch('hermine.orchestrator.service.JobInbox', side_effect=AssertionError), \
                patch('hermine.orchestrator.service.JobQueue', side_effect=AssertionError), \
                patch('hermine.orchestrator.service.collect_snapshot', return_value=self.report) as collect, \
                patch('hermine.orchestrator.service.publish_files') as publish:
            self.service.publish_diagnostics()
        collect.assert_called_once_with(self.service.diagnostic_directories)
        publish.assert_called_once()
        files, = publish.call_args.args
        name, data, mime = files[0]
        self.assertEqual((name, mime), ('diagnostics.json', 'application/json'))
        self.assertEqual(json.loads(data), self.report)
        self.assertEqual(publish.call_args.kwargs['report_root'], 'jobs')
        self.assertNotIn(str(self.root), data.decode())

    def diagnostic_cycles(self, *, failure=False):
        now = 0.
        waits = 0
        starts = []

        def publish(*args, **kwargs):
            starts.append(now)
            if failure:
                raise WebDAVError('offline')

        def wait(seconds):
            nonlocal now, waits
            now += seconds
            waits += 1
            if waits == 3:
                self.service.stop.set()
            return self.service.stop.is_set()

        with patch.object(self.service.stop, 'wait', side_effect=wait), \
                patch('hermine.orchestrator.service.time.monotonic', side_effect=lambda: now), \
                patch('hermine.orchestrator.service.JobInbox', side_effect=AssertionError), \
                patch('hermine.orchestrator.service.collect_snapshot', return_value=self.report) as collect, \
                patch('hermine.orchestrator.service.publish_files', side_effect=publish):
            self.service.diagnostics_loop()
        self.assertEqual(collect.call_count, 3)
        return starts

    def test_default_diagnostics_cadence_independent_of_faster_inbox(self):
        self.service.args.poll_interval_s = 60.
        self.assertEqual(self.diagnostic_cycles(), [0., 3600., 7200.])

    def test_custom_diagnostics_cadence_faster_than_inbox(self):
        self.service.args.poll_interval_s = 600.
        self.service.args.diagnostics_interval_s = 300.
        self.assertEqual(self.diagnostic_cycles(), [0., 300., 600.])

    def test_failed_diagnostic_publication_retried_only_at_diagnostic_interval(self):
        self.service.args.poll_interval_s = 60.
        self.service.args.diagnostics_interval_s = 300.
        self.assertEqual(self.diagnostic_cycles(failure=True), [0., 300., 600.])

    def test_successful_inbox_scan_does_not_trigger_diagnostics(self):
        with patch('hermine.orchestrator.service.JobInbox') as inbox, \
                patch('hermine.orchestrator.service.JobQueue') as queue, \
                patch('hermine.orchestrator.service.scan', return_value=dict(
                    incomplete=0, rejected=0, errors=0)), \
                patch.object(self.service, 'publish_diagnostics') as diagnostic:
            inbox.return_value.list_jobs.return_value = []
            queue.return_value.rows = {}
            self.service.scan_once()
        diagnostic.assert_not_called()
        self.assertTrue(self.service.admission_needed.is_set())

    def test_failed_remote_listing_does_not_trigger_another_request(self):
        with patch('hermine.orchestrator.service.JobInbox') as inbox, \
                patch('hermine.orchestrator.service.collect_snapshot') as collect, \
                patch('hermine.orchestrator.service.publish_files') as publish:
            inbox.return_value.list_jobs.side_effect = WebDAVError('offline')
            self.service.scan_once()
        collect.assert_not_called()
        publish.assert_not_called()
        self.assertTrue(self.service.admission_needed.is_set())

    def test_diagnostics_still_run_if_local_queue_unavailable(self):
        with patch('hermine.orchestrator.service.JobInbox') as inbox, \
                patch('hermine.orchestrator.service.JobQueue', side_effect=OSError), \
                patch('hermine.orchestrator.service.collect_snapshot', return_value=self.report), \
                patch('hermine.orchestrator.service.publish_files') as publish:
            inbox.return_value.list_jobs.return_value = []
            self.service.scan_once()
            publish.assert_not_called()
            self.service.publish_diagnostics()
        publish.assert_called_once()

    def test_collection_failure_does_not_replace_previous_snapshot(self):
        with patch('hermine.orchestrator.service.collect_snapshot', side_effect=RuntimeError('local failure')), \
                patch('hermine.orchestrator.service.publish_files') as publish:
            self.service.publish_diagnostics()
        publish.assert_not_called()

    def test_stop_during_collection_prevents_upload(self):
        def collect(_):
            self.service.stop.set()
            return self.report
        with patch('hermine.orchestrator.service.collect_snapshot', side_effect=collect), \
                patch('hermine.orchestrator.service.publish_files') as publish:
            self.service.publish_diagnostics()
        publish.assert_not_called()

    def test_service_uses_only_locally_configured_artifacts_and_models(self):
        args = SimpleNamespace(state_dir=self.root / 'state',
                               config=self.root / 'config.json', environment=self.root / 'env.json',
                               repositories=None, git_timeout_s=1.)
        environment = dict(ARTIFACTS_DIR=str(self.artifacts), MODELS_DIR=str(self.models),
                           INPUT_DIR=str(self.root / 'data'))
        with patch('hermine.orchestrator.service.load_webdav_config', return_value=self.service.config), \
                patch('hermine.orchestrator.service.load_environment', return_value=environment), \
                patch('hermine.orchestrator.service.RepositoryRegistry', return_value=SimpleNamespace(protected=[])), \
                patch('hermine.orchestrator.service.JobRemoval'):
            service = Service(args)
            self.assertEqual(service.diagnostic_directories, self.service.diagnostic_directories)
            environment.pop('MODELS_DIR')
            service = Service(args)
            self.assertEqual(service.diagnostic_directories, {'Artifacts': str(self.artifacts)})

    def test_formatted_collection_does_not_compute_apparent_size(self):
        with patch('hermine.diagnostics.snapshot.collect_resources', return_value={}) as resources, \
                patch('hermine.diagnostics.snapshot.collect_storage', return_value={}) as storage, \
                patch('hermine.diagnostics.snapshot.format_report', return_value=self.report):
            report = collect_snapshot(self.service.diagnostic_directories)
        resources.assert_called_once_with(5)
        storage.assert_called_once_with(self.service.diagnostic_directories, include_apparent=False)
        self.assertIn('Measured at (UTC)', report)

    def test_standalone_diagnostic_is_fresh_and_has_no_job_side_effects(self):
        # Real local CLI (no network, no CUDA dependency).
        result = self.root / 'results.json'
        command = [sys.executable, '-m', 'hermine.diagnostics', '--sample-seconds', '0.01',
                   '--directory', 'Models', str(self.models)]
        environment = dict(os.environ, HERMINE_RESULTS_FILE=str(result))
        def run():
            return json.loads(subprocess.check_output(command, env=environment, timeout=30))
        first = run()
        second = run()
        self.assertIn('Models', first['Directories'])
        self.assertNotEqual(first['Measured at (UTC)'], second['Measured at (UTC)'])
        self.assertFalse(result.exists())
        self.assertNotIn(str(self.root), json.dumps(first))
        for flag in ('--plan', '--reuse', '--output'):
            failed = subprocess.run([*command, flag], env=environment, capture_output=True, timeout=30)
            self.assertEqual(failed.returncode, 2)
        self.assertFalse(result.exists())


if __name__ == '__main__':
    unittest.main()
