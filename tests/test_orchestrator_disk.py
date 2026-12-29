"""Offline storage protection tests; no disk is deliberately filled."""

import json
import os
import signal
import tempfile
import unittest
from pathlib import Path
from test_application_fixture import fixture_runtime, pinned_application
from types import SimpleNamespace
from unittest.mock import patch

from hermine.common.state import read_json, write_json_atomic
from hermine.orchestrator.jobs import control
from hermine.orchestrator.jobs.execution import run
from hermine.orchestrator.jobs.inbox import private_directory, snapshot
from hermine.orchestrator.jobs.queue import JobQueue, locked_queue
from hermine.orchestrator.resources import GIB, disk_violation, filesystem_usage, valid_disk_limits
from hermine.orchestrator.service import Service


def statfs(*, blocks=100, free=70, available=60, files=1000, free_inodes=900):
    return SimpleNamespace(f_blocks=blocks, f_bfree=free, f_bavail=available,
                           f_frsize=GIB, f_bsize=GIB, f_files=files,
                           f_favail=free_inodes)


HEALTHY = statfs()
FULL = statfs(free=8, available=7)


FIXTURE = '''import argparse
import json
import os
import time
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--output', type=Path, required=True)
p.add_argument('--plan', action='store_true')
p.add_argument('--reuse', action='store_true')
args = p.parse_args()
root = args.output.resolve()
if args.plan:
    print(json.dumps(dict(version=1, planning_only=True, task='fixture',
        output_root=str(root), n_units=1, code_files=[str(Path(__file__).resolve())],
        hash_inputs=False, units=[dict(id='sample', inputs=[],
        output_dir=str(root / 'sample'), expected_outputs=['result.txt'],
        configuration={})])))
else:
    root.mkdir(parents=True, exist_ok=True)
    (root / 'keep.txt').write_text('preserve me')
    (root / 'pid').write_text(str(os.getpid()))
    time.sleep(120)
'''


class DiskTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        old = os.umask(0o077)
        self.addCleanup(os.umask, old)

    def test_df_usage_and_reserved_blocks(self):
        with patch('hermine.orchestrator.resources.os.statvfs', return_value=HEALTHY):
            sample = filesystem_usage(self.root)
        self.assertEqual(sample['capacity_bytes'], 100 * GIB)
        self.assertEqual(sample['available_bytes'], 60 * GIB)
        self.assertAlmostEqual(sample['used_percent'], 100 * 30 / 90)
        self.assertEqual(sample['inode_used_percent'], 10.)

    def test_new_output_root_and_another_filesystem(self):
        new = self.root / 'mount' / 'future' / 'output'
        def fake(path):
            path = Path(path)
            if path in (new, new.parent):
                raise FileNotFoundError
            return FULL if path == self.root / 'mount' else HEALTHY
        with patch('hermine.orchestrator.resources.os.statvfs', side_effect=fake):
            violation = disk_violation(self.root, (new,), 90., 1.)
        self.assertEqual(violation['scope'], 'output')
        self.assertEqual(violation['condition'], 'used_percent')
        self.assertNotIn(str(new), json.dumps(violation))

    def test_minimum_free_space_and_inodes(self):
        with patch('hermine.orchestrator.resources.os.statvfs',
                   return_value=statfs(blocks=2, free=1, available=0)):
            self.assertEqual(disk_violation(self.root, (), 90., 1.)['condition'], 'used_percent')
        with patch('hermine.orchestrator.resources.os.statvfs',
                   return_value=statfs(blocks=2, free=1, available=1)):
            self.assertEqual(disk_violation(self.root, (), 90., 1.5)['condition'], 'available_bytes')
        with patch('hermine.orchestrator.resources.os.statvfs',
                   return_value=statfs(free_inodes=100)):
            self.assertEqual(disk_violation(self.root, (), 90., 1.)['condition'], 'inode_used_percent')
        with patch('hermine.orchestrator.resources.os.statvfs', return_value=statfs(files=0, free_inodes=0)):
            self.assertIsNone(disk_violation(self.root, (), 90., 1.))

    def test_unavailable_and_invalid_limits(self):
        with patch('hermine.orchestrator.resources.os.statvfs', side_effect=PermissionError):
            self.assertEqual(disk_violation(self.root, (), 90., 1.)['condition'], 'unavailable')
        with patch('hermine.orchestrator.resources.os.statvfs', return_value=HEALTHY):
            self.assertEqual(disk_violation(self.root, None, 90., 1.)['scope'], 'output')
        for args in ((0., 1.), (100., 1.), (90., -1.), (float('nan'), 1.), (90., float('inf'))):
            self.assertFalse(valid_disk_limits(*args))

    def seed(self, state, commit, *, output):
        spool, queue_dir = state / 'inbox', state / 'queue'
        for path in (state, spool, queue_dir):
            private_directory(path)
        config = dict(name='Disk fixture', check_interval_s=0.05, report_interval_s=0.1,
                      retry_delay_s=0, max_retries=3, tasks=[dict(
                          id='fixture', label='Fixture', command=['python', '-u', '-m',
                              'fixture', '--output', str(output)])])
        snapshot(spool, 'job', {
            'job.json': json.dumps(dict(repository='application', git_ref=commit, campaigns=['campaign.json'])).encode(),
            'campaign.json': json.dumps(config).encode(),
        })
        q = JobQueue(queue_dir)
        q.admit(spool)
        q.claim(spool)
        q.pin_commit('job', commit, git_origin='example/application', source_root='src')
        return queue_dir

    def test_service_guards_detached_job_and_ignores_idle(self):
        state = self.root / 'state'
        queue_dir = self.seed(state, 'a' * 40, output=self.root / 'output')
        with locked_queue(queue_dir) as queue:
            queue.transition('job', 'running', expected='preparing')
        service = Service.__new__(Service)
        service.root, service.runs, service.queue = state, state / 'runs', queue_dir
        service.disk_paths = None
        service.args = SimpleNamespace(disk_max_used_percent=90., disk_min_free_gib=1.)
        with patch('hermine.orchestrator.service.persisted_outputs', return_value=(self.root / 'output',)) as paths, \
                patch('hermine.orchestrator.resources.os.statvfs', return_value=FULL) as monitor:
            service.protect_running_job(None)
            monitor.assert_not_called()
            service.protect_running_job(JobQueue(queue_dir).active())
            self.assertEqual(paths.call_count, 1)
            row = JobQueue(queue_dir).rows['job']
            self.assertEqual(row['cancel_reason'], 'disk_pressure')
            self.assertEqual(row['disk_guard']['scope'], 'state')
            service.protect_running_job(row)
            self.assertEqual(monitor.call_count, 1)

    def test_service_detects_new_frozen_root_without_reloading_unchanged_plan(self):
        state, boundary = self.root / 'state', self.root / 'output'
        nested = boundary / 'qualification'
        queue_dir = self.seed(state, 'a' * 40, output=boundary)
        with locked_queue(queue_dir) as queue:
            queue.transition('job', 'running', expected='preparing')
        row = JobQueue(queue_dir).rows['job']
        run = state / 'runs/job'
        campaign = run / 'campaign-001'
        config = read_json(state / 'inbox/job/campaign.json')
        write_json_atomic(run / 'execution.json', dict(
            version=1, job_id='job', repository='application', git_commit='a' * 40,
            campaigns=[dict(name='campaign.json', status='running')]))
        write_json_atomic(campaign / 'campaign.json', config)
        service = Service.__new__(Service)
        service.root, service.runs, service.queue = state, state / 'runs', queue_dir
        service.disk_paths = None
        service.args = SimpleNamespace(disk_max_used_percent=90., disk_min_free_gib=1.)
        with patch('hermine.orchestrator.resources.os.statvfs', return_value=HEALTHY):
            self.assertIsNone(service.protect_running_job(row))
            # The campaign is planned after the service's first safety check.
            path = campaign / 'run/campaign_plan.json'
            write_json_atomic(path, dict(version=1, configuration=config,
                                          plans=[{'plan': {'output_root': str(nested)}}]))
            from hermine.orchestrator.jobs import execution
            with patch.object(execution, 'read_private', wraps=execution.read_private) as reader:
                self.assertIsNone(service.protect_running_job(row))
                self.assertIsNone(service.protect_running_job(row))
                self.assertEqual(sum(call.args[0] == path for call in reader.call_args_list), 1)
        with patch('hermine.orchestrator.resources.os.statvfs',
                   side_effect=lambda path: FULL if Path(path) == nested else HEALTHY):
            violation = service.protect_running_job(row)
        self.assertEqual(violation['scope'], 'output')
        self.assertEqual(JobQueue(queue_dir).rows['job']['cancel_reason'], 'disk_pressure')

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'Linux pidfd support required')
    def test_preflight_then_automatic_cancellation_of_real_job(self):
        state, boundary = self.root / 'state', self.root / 'output'
        output = boundary / 'qualification'
        code = FIXTURE.replace('root = args.output.resolve()', 'root = args.output.resolve() / "qualification"')
        commit, registry = pinned_application(self.root, state, code)
        queue_dir = self.seed(state, commit, output=boundary)
        fixture_runtime(self.root, state / 'runs/job')
        args = SimpleNamespace(state_dir=state, config=None, environment=None,
                               repositories=registry, check_interval_s=0.05, report_interval_s=0.1,
                               timeout_s=1., git_timeout_s=5., max_results_bytes=1024**2,
                               disk_max_used_percent=90., disk_min_free_gib=1.)
        saved = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
        self.addCleanup(lambda: [signal.signal(sig, handler) for sig, handler in saved.items()])
        execution_path = state / 'runs/job/execution.json'

        def fake_preflight(path):
            return FULL if Path(path) == boundary else HEALTHY

        # No process starts, and the same job can be retried after cleanup.
        with patch('hermine.orchestrator.resources.os.statvfs', side_effect=fake_preflight):
            self.assertEqual(run(args), 3)
        row = JobQueue(queue_dir).rows['job']
        self.assertEqual(row['status'], 'preparing')
        self.assertEqual(row['disk_guard']['scope'], 'output')
        self.assertFalse(execution_path.exists())
        self.assertFalse(output.exists())

        # Emulate a filesystem becoming full only after the actual scientific
        # subprocess is running. No real filesystem is filled.
        def fake_live(path):
            return FULL if Path(path) == output and (output / 'pid').is_file() else HEALTHY

        try:
            with patch('hermine.orchestrator.resources.os.statvfs', side_effect=fake_live), \
                    patch.object(control, 'DISK_SIGNAL_GRACE_S', 0.2):
                self.assertEqual(run(args), 0)
            q = JobQueue(queue_dir)
            row = q.rows['job']
            self.assertEqual(row['status'], 'cancelled')
            self.assertEqual(row['cancel_reason'], 'disk_pressure')
            self.assertEqual(row['disk_guard']['scope'], 'output')
            self.assertEqual((output / 'keep.txt').read_text(), 'preserve me')
            self.assertFalse(control.active_locks(execution_path.parent))
            self.assertEqual(read_json(execution_path)['campaigns'][0]['attempts'], 1)
            self.assertIsNone(q.active())
            self.assertFalse(q.waiting())
            self.assertEqual(list(q.statuses())[0]['cancel_reason'], 'disk_pressure')
            self.assertEqual(run(args), 0)  # terminal job cannot restart
        finally:
            if execution_path.exists():
                token = read_json(execution_path).get('process_token')
                if token:
                    with patch.object(control, 'DISK_SIGNAL_GRACE_S', 0.1):
                        control.stop_processes(execution_path.parent, token, urgent=True)


if __name__ == '__main__':
    unittest.main()
