"""Offline regression tests for preparation failures and removal acknowledgement."""

import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hermine.common.state import write_json_atomic
from hermine.common.webdav import WebDAVError
from hermine.orchestrator.jobs.execution import ExecutionError, execute
from hermine.orchestrator.jobs.inbox import private_directory, snapshot
from hermine.orchestrator.jobs.queue import MAX_PREPARATION_FAILURES, JobQueue, locked_queue
from hermine.orchestrator.jobs.removal import JobRemoval
from hermine.orchestrator.runtime.dependencies import (
    DependencyError, ProvisioningError, check_python_requirement,
)
from hermine.orchestrator.runtime.repositories import GitVersions, UnapprovedRef, VersionError
from hermine.orchestrator.service import Service
import test_orchestrator_remove as removal_fixture


class PreparationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        old = os.umask(0o077)
        self.addCleanup(os.umask, old)
        self.base = Path(temp.name).resolve()
        self.repo = self.base / 'repo'
        self.state = self.base / 'state'
        self.spool, self.queue, self.versions = (
            self.state / name for name in ('inbox', 'queue', 'versions'))
        for path in (self.repo, self.state, self.spool, self.queue, self.versions):
            private_directory(path)
        self.target = Mock(github='example/application', source_root='src')
        self.target.resolve.return_value = 'a' * 40
        self.target.ensure.return_value = self.repo
        self.registry = Mock(root=self.versions, protected=[])
        self.registry.select.return_value = self.target
        self.args = SimpleNamespace(state_dir=self.state,
                                    environment=None, repositories=None,
                                    config=None, git_timeout_s=1.)
        self.submit('first')
        self.submit('next')
        self.enterContext(patch('hermine.orchestrator.jobs.execution.RepositoryRegistry',
                                return_value=self.registry))
        self.enterContext(patch('hermine.orchestrator.jobs.execution.job_disk_violation',
                                return_value=None))

    def submit(self, job):
        snapshot(self.spool, job, {
            'job.json': json.dumps({'git_ref': 'tag', 'repository': 'application',
                                    'campaigns': ['campaign.json']}).encode(),
            'campaign.json': json.dumps({'name': 'Fixture', 'tasks': [
                {'id': 'task', 'command': ['python', '-m', 'fixture',
                                           '--output', str(self.base / job)]}]}).encode(),
        })
        with locked_queue(self.queue) as q:
            q.admit(self.spool)

    def assert_releases_queue(self, status):
        q = JobQueue(self.queue)
        self.assertEqual(q.rows['first']['status'], status)
        self.assertIsNone(q.active())
        self.assertEqual(q.waiting()[0]['job_id'], 'next')
        self.assertFalse((self.state / 'runs/first/execution.json').exists())

    def test_permanent_git_rejection(self):
        self.target.resolve.side_effect = UnapprovedRef('missing')
        self.assertEqual(execute(self.args), 2)
        self.assert_releases_queue('rejected')

    def test_transient_git_failures_survive_reopen_and_release_queue(self):
        self.target.resolve.side_effect = VersionError('network')
        for n in range(1, MAX_PREPARATION_FAILURES + 1):
            self.assertEqual(execute(self.args), 2)
            row = JobQueue(self.queue).rows['first']
            self.assertEqual(row['preparation_failures'], n)
            self.assertEqual(row['status'], 'preparing' if n < MAX_PREPARATION_FAILURES else 'failed')
        self.assert_releases_queue('failed')

    def test_provisioning_failures_are_bounded(self):
        with patch('hermine.orchestrator.jobs.execution.approved_campaigns', return_value=[]), \
                patch('hermine.orchestrator.jobs.execution.prepare_runtime',
                      side_effect=ProvisioningError('temporary')):
            for n in range(1, MAX_PREPARATION_FAILURES + 1):
                self.assertEqual(execute(self.args), 2)
                self.assertEqual(JobQueue(self.queue).rows['first']['preparation_failures'], n)
        self.assert_releases_queue('failed')
        self.assertEqual(self.target.resolve.call_count, 1)  # pin not changed

    def test_python_rejection_is_permanent(self):
        (self.repo / 'pyproject.toml').write_text('[project]\nname="fixture"\n')
        with patch('hermine.orchestrator.jobs.execution.approved_campaigns', return_value=[]), \
                patch('hermine.orchestrator.jobs.execution.ensure_environment',
                      side_effect=DependencyError('incompatible')):
            self.assertEqual(execute(self.args), 2)
        self.assert_releases_queue('rejected')

    def test_python_probe_classification(self):
        for result, exception in [('compatible', None), ('incompatible', DependencyError),
                                  ('invalid', DependencyError), ('unexpected', ProvisioningError)]:
            with patch('hermine.orchestrator.runtime.dependencies.run_provisioning',
                       return_value=result):
                if exception is None:
                    check_python_requirement(Path('/python'), '>=3.11', {})
                else:
                    with self.assertRaises(exception):
                        check_python_requirement(Path('/python'), '>=3.11', {})
        with patch('hermine.orchestrator.runtime.dependencies.run_provisioning',
                   side_effect=ProvisioningError('unavailable')):
            with self.assertRaises(ProvisioningError):
                check_python_requirement(Path('/python'), '>=3.11', {})

    def test_git_tag_absence_is_distinct_from_network_error(self):
        versions = GitVersions.__new__(GitVersions)
        versions.check_origin = Mock()
        versions.initialize_cache = Mock()
        versions.git = Mock(side_effect=['', VersionError('fetch failed'), None])
        with self.assertRaises(UnapprovedRef):
            versions.resolve('missing')
        self.assertEqual(versions.git.call_args.kwargs, {'missing_exit': 2})
        for result in ('a' * 40 + '\trefs/tags/tag', VersionError('network')):
            versions.git = Mock(side_effect=['', VersionError('fetch failed'), result])
            with self.assertRaises(VersionError) as caught:
                versions.resolve('tag')
            self.assertNotIsInstance(caught.exception, UnapprovedRef)


class RemovalRobustnessTests(unittest.TestCase):
    def setUp(self):
        # Reuse the synthetic scientific-output fixture from the removal suite.
        self.fixture = removal_fixture.RemovalTests('test_two_phase_and_permanent_tombstone')
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.f = self.fixture

    def reject(self, job, command, status='rejected'):
        self.f.submit(job, command)
        with locked_queue(self.f.queue) as q:
            q.claim(self.f.spool)
            q.transition(job, status, expected='preparing')

    def test_invalid_rejected_job_neither_blocks_nor_owns_artifacts(self):
        f = self.f
        self.reject('bad', ['sh', '--output', str(f.root)])
        self.assertEqual(f.removal.process('old', None)['status'], 'ready')
        report = f.removal.process('bad', None)
        self.assertEqual(report['status'], 'ready')
        self.assertEqual(report['outputs'], [])
        self.assertEqual(f.removal.process('bad', report['confirmation_id'])['status'], 'removed')
        self.assertTrue(f.output.exists())
        self.assertFalse((f.spool / 'bad').exists())

    def test_failed_preparation_does_not_claim_existing_output(self):
        f = self.f
        self.reject('bad', ['python', '-m', 'fixture', '--output', str(f.root)], 'failed')
        run = f.state / 'runs/bad'
        private_directory(run)
        write_json_atomic(run / 'environment.json', {})
        report = f.removal.process('bad', None)
        self.assertEqual(report['outputs'], [])
        f.removal.process('bad', report['confirmation_id'])
        self.assertTrue(f.output.exists())
        self.assertFalse(run.exists())

    def test_uncertain_execution_is_not_ignored(self):
        f = self.f
        self.reject('bad', ['sh', '--output', str(f.root)])
        run = f.state / 'runs/bad'
        private_directory(run / 'campaign-001')
        with self.assertRaises(ExecutionError):
            f.removal.process('old', None)
        self.assertTrue(f.output.exists())

    def test_final_acknowledgement_is_durable_and_publication_retries(self):
        f = self.f
        first = f.removal.process('old', None)
        inbox = Mock(config={'report_root': 'jobs'}, timeout_s=1.)
        inbox.read_json.side_effect = [b'{}', json.dumps(
            {'confirmation_id': first['confirmation_id']}).encode()]
        guard = threading.Lock()
        with patch('hermine.orchestrator.jobs.removal.publish_files',
                   side_effect=WebDAVError('offline')):
            f.removal.poll(inbox, ['old'], JobQueue(f.queue).rows, guard,
                           listings={'old': {'remove-request.json': None, 'remove.json': None}})
        row = JobQueue(f.queue).rows['old']
        self.assertEqual(row['status'], 'removed')
        self.assertNotIn('removal_reported_at', row)
        self.assertFalse(f.root.exists())
        inbox.read_json.reset_mock()
        removal = JobRemoval(f.state, f.removal.environment, [])
        with patch('hermine.orchestrator.jobs.removal.publish_files') as publish:
            removal.poll(inbox, ['old'], JobQueue(f.queue).rows, guard, listings={})
            self.assertEqual([x[0] for x in publish.call_args.args[0]],
                             ['status.json', 'remove-report.json'])
            self.assertEqual(json.loads(publish.call_args.args[0][1][1])['status'], 'removed')
        inbox.read_json.assert_not_called()
        self.assertIn('removal_reported_at', JobQueue(f.queue).rows['old'])
        # New service and new remover, including another hourly inbox scan.
        service = Service.__new__(Service)
        service.args = SimpleNamespace(timeout_s=1.)
        service.config = inbox.config
        service.queue, service.spool = f.queue, f.spool
        service.remote_jobs = {}
        service.admission_needed = threading.Event()
        service.removal_lock = guard
        service.removal = JobRemoval(f.state, f.removal.environment, [])
        service.publish_diagnostics = Mock()
        inbox.list_jobs.return_value = ['old']
        with patch('hermine.orchestrator.service.JobInbox', return_value=inbox), \
                patch('hermine.orchestrator.jobs.removal.publish_files') as publish, \
                patch('hermine.orchestrator.service.publish_status') as status:
            service.scan_once()
            service.publish_row(next(JobQueue(f.queue).statuses()))
            publish.assert_not_called()
            status.assert_not_called()
        inbox.read_json.assert_not_called()
        inbox.download.assert_not_called()
        inbox.publish_receipt.assert_not_called()
        inbox.list_jobs.assert_called_once()


if __name__ == '__main__':
    unittest.main()
