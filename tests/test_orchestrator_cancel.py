"""Offline regression tests for job cancellation."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from test_application_fixture import fixture_runtime, pinned_application
from types import SimpleNamespace
from unittest.mock import patch

from hermine.common.state import TaskLockedError, read_json
from hermine.orchestrator.jobs import control
from hermine.orchestrator.jobs.inbox import private_directory, snapshot
from hermine.orchestrator.jobs.queue import JobQueue, QueueError, locked_queue
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.service import Service


# The scientific process and its own detached descendant ignore SIGINT/SIGTERM
# to exercise escalation. --plan remains read-only, as for real applications.
FIXTURE = '''import argparse
import json
import os
import signal
import subprocess
import sys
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
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    child = subprocess.Popen([sys.executable, '-c',
        'import signal,time; signal.signal(signal.SIGINT,signal.SIG_IGN); '
        'signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(120)'],
        start_new_session=True)
    time.sleep(0.1)
    (root / 'pids.json').write_text(json.dumps([os.getpid(), child.pid]))
    time.sleep(120)
'''


def wait_until(predicate, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError('Timed out waiting for fixture')


class CancellationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        old = os.umask(0o077)
        self.addCleanup(os.umask, old)

    def test_publication_checks_running_job_only(self):
        service = Service.__new__(Service)
        service.stop = threading.Event()
        service.config = {}
        service.args = SimpleNamespace(timeout_s=1, report_interval_s=60)
        service.pending_cancel = None
        service.next_cancel_check = 0.
        rows = [dict(job_id='old', status='success'), dict(job_id='next', status='queued')]
        with patch('hermine.orchestrator.service.JobInbox') as inbox, \
                patch('hermine.orchestrator.service.time.monotonic', return_value=100.) as clock:
            reader = inbox.return_value.read_json
            reader.return_value = None
            service.poll_cancel(rows)
            reader.assert_not_called()
            rows.append(dict(job_id='active', status='running'))
            service.poll_cancel(rows)
            reader.assert_called_once_with('active', 'cancel.json')
            clock.return_value = 999.
            service.poll_cancel(rows)
            self.assertEqual(reader.call_count, 1)
            clock.return_value = 1000.
            reader.return_value = b'{"bad":true}'
            service.poll_cancel(rows)
            self.assertEqual(reader.call_count, 2)
            self.assertIsNone(service.pending_cancel)
            clock.return_value = 1900.
            reader.return_value = b'{}'
            service.poll_cancel(rows)
            self.assertEqual(reader.call_count, 3)
            self.assertEqual(service.pending_cancel, 'active')
            clock.return_value = 2800.
            service.poll_cancel(rows)
            self.assertEqual(reader.call_count, 3)

    def seed_queue(self, state, commit, *, output):
        spool, queue_dir = state / 'inbox', state / 'queue'
        for path in (state, spool, queue_dir):
            private_directory(path)
        config = dict(name='Cancellation fixture', check_interval_s=0.05,
                      report_interval_s=0.1, retry_delay_s=0, max_retries=3,
                      tasks=[dict(id='fixture', label='Fixture', command=[
                          'python', '-u', '-m', 'fixture', '--output', str(output)])])
        snapshot(spool, 'job', {
            'job.json': json.dumps(dict(repository='application', git_ref=commit, campaigns=['campaign.json'])).encode(),
            'campaign.json': json.dumps(config).encode(),
        })
        q = JobQueue(queue_dir)
        q.admit(spool)
        self.assertFalse(q.request_cancel('job'))
        q.claim(spool)
        q.pin_commit('job', commit, git_origin='example/application', source_root='src')
        return queue_dir

    def test_persistent_request_and_no_requeue(self):
        queue_dir = self.seed_queue(self.root / 'state', 'a' * 40, output=self.root / 'output')
        with locked_queue(queue_dir) as q:
            self.assertFalse(q.request_cancel('job'))
            q.transition('job', 'running', expected='preparing')
            self.assertTrue(q.request_cancel('job'))
            self.assertFalse(q.request_cancel('job'))
        with locked_queue(queue_dir) as q:
            self.assertIn('cancel_requested_at', q.rows['job'])
            with self.assertRaises(QueueError):
                q.transition('job', 'success', expected='running')
            q.transition('job', 'cancelled', expected='running')
        q = JobQueue(queue_dir)
        self.assertEqual(q.rows['job']['status'], 'cancelled')
        self.assertIsNone(q.active())
        self.assertFalse(q.waiting())
        q.admit(queue_dir.parent / 'inbox')
        self.assertFalse(q.waiting())

    def test_local_request_retry_without_remote_read(self):
        queue_dir = self.seed_queue(self.root / 'state', 'b' * 40, output=self.root / 'output')
        with locked_queue(queue_dir) as q:
            q.transition('job', 'running', expected='preparing')
        service = Service.__new__(Service)
        service.pending_cancel = 'job'
        service.queue = queue_dir
        with patch('hermine.orchestrator.service.locked_queue', side_effect=TaskLockedError('busy')):
            service.record_cancel()
        self.assertEqual(service.pending_cancel, 'job')
        service.record_cancel()
        self.assertIsNone(service.pending_cancel)
        self.assertIn('cancel_requested_at', JobQueue(queue_dir).rows['job'])

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'Linux pidfd support required')
    def test_detached_processes_and_unrelated_process(self):
        token = 'a' * 32
        env = dict(os.environ, **{control.PROCESS_TOKEN: token})
        processes = []
        try:
            for child_env in (env, env, dict(os.environ)):
                process = subprocess.Popen([sys.executable, '-c',
                    'import signal,time; signal.signal(signal.SIGINT,signal.SIG_IGN); '
                    'signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(120)'],
                    env=child_env, start_new_session=True)
                processes.append(process)
            time.sleep(0.15)
            with patch.object(control, 'SIGNAL_GRACE_S', 0.2), \
                    patch.object(control, 'KILL_GRACE_S', 2.), \
                    patch.object(control, 'SCAN_INTERVAL_S', 0.05):
                self.assertTrue(control.stop_processes(self.root, token))
            for process in processes[:2]:
                self.assertEqual(process.wait(timeout=2), -signal.SIGKILL)
            self.assertIsNone(processes[2].poll())
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=2)

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'Linux pidfd support required')
    def test_untagged_lock_blocks_completion(self):
        path = self.root / 'campaign-001/attempts/fixture/attempt.lock'
        path.parent.mkdir(parents=True)
        from hermine.orchestrator.campaigns.supervisor import acquire
        fd = acquire(path)
        try:
            with patch.object(control, 'SIGNAL_GRACE_S', 0.05), \
                    patch.object(control, 'KILL_GRACE_S', 0.05), \
                    patch.object(control, 'SCAN_INTERVAL_S', 0.01):
                self.assertFalse(control.stop_processes(self.root, None))
        finally:
            os.close(fd)

    @unittest.skipUnless(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'),
                         'Linux pidfd support required')
    def test_real_job_cancel_after_executor_loss(self):
        state, boundary = self.root / 'state', self.root / 'output'
        output = boundary / 'qualification'
        code = FIXTURE.replace('root = args.output.resolve()', 'root = args.output.resolve() / "qualification"')
        commit, registry = pinned_application(self.root, state, code)
        queue_dir = self.seed_queue(state, commit, output=boundary)
        fixture_runtime(self.root, state / 'runs/job')
        command = [sys.executable, '-u', '-m', 'hermine.orchestrator', '_execute',
                   '--repositories', str(registry), '--state-dir', str(state),
                   '--check-interval-s', '0.05', '--report-interval-s', '0.1']
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
        env.pop('PYTHONPATH', None)
        first = subprocess.Popen(command, cwd=CONTROLLER, env=env,
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            wait_until(lambda: (output / 'pids.json').exists())
            pids = json.loads((output / 'pids.json').read_text())
            self.assertEqual(JobQueue(queue_dir).rows['job']['status'], 'running')
            first.kill()
            first.wait(timeout=5)
            with locked_queue(queue_dir) as q:
                self.assertTrue(q.request_cancel('job'))
            # Start a replacement executor. The surviving campaign processes
            # have no dependency on its process tree.
            result = subprocess.run(command, cwd=CONTROLLER, env=env,
                                    capture_output=True, text=True, timeout=40)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            row = JobQueue(queue_dir).rows['job']
            self.assertEqual(row['status'], 'cancelled')
            self.assertIn('cancel_requested_at', row)
            run = state / 'runs/job'
            self.assertFalse(control.active_locks(run))
            self.assertEqual(read_json(run / 'progress.json')['campaigns'][0]['status'], 'cancelled')
            self.assertEqual((output / 'keep.txt').read_text(), 'preserve me')
            # Exited children may briefly be zombies, but cannot execute.
            for pid in pids:
                path = Path('/proc') / str(pid) / 'stat'
                try:
                    self.assertEqual(path.read_text().rsplit(')', 1)[1].split()[0], 'Z')
                except FileNotFoundError:
                    pass
        finally:
            if first.poll() is None:
                first.kill()
                first.wait(timeout=5)
            execution = state / 'runs/job/execution.json'
            if execution.exists():
                token = read_json(execution).get('process_token')
                if token:
                    with patch.object(control, 'SIGNAL_GRACE_S', 0.1), \
                            patch.object(control, 'KILL_GRACE_S', 2.):
                        control.stop_processes(execution.parent, token)


if __name__ == '__main__':
    unittest.main()
