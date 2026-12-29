"""Offline two-phase removal tests using declared synthetic artifacts."""

import json
import os
import shutil
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from hermine.common.state import task_lock, utc_now, write_json_atomic, TaskLockedError
from hermine.orchestrator.jobs.inbox import manifest, private_directory, snapshot, InvalidJob
from hermine.orchestrator.jobs.queue import JobQueue, locked_queue
from hermine.orchestrator.jobs.removal import JobRemoval, absolute_paths


class RemovalFixture(unittest.TestCase):
    nested = False
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        old = os.umask(0o077)
        self.addCleanup(os.umask, old)
        self.base = Path(tmp.name).resolve()
        self.state = self.base / 'state'
        self.artifacts = self.base / 'artifacts'
        self.boundary = self.artifacts / 'old'
        self.root = self.boundary / 'qualification' if self.nested else self.boundary
        self.run = self.state / 'runs' / 'old'
        self.campaign = self.run / 'campaign-001' / 'run'
        self.spool = self.state / 'inbox'
        self.queue = self.state / 'queue'
        for p in (self.campaign, self.spool, self.queue, self.root / 'a'):
            private_directory(p)
        self.output = self.root / 'a' / 'data.bin'
        self.command = ['python', '-u', '-m', 'scientific.task',
                        '--output', str(self.boundary)]
        self.config = {'name': 'Fixture', 'tasks': [{'id': 'task', 'command': self.command}]}
        self.submit('old', self.command)
        with locked_queue(self.queue) as queue:
            row = queue.claim(self.spool)
            queue.pin_commit('old', 'a' * 40, git_origin='example/application', source_root='src')
            queue.transition('old', 'running', expected='preparing')
        write_json_atomic(self.run / 'execution.json', dict(
            version=1, job_id='old', git_commit='a' * 40, repository='application', source_root='src', campaigns=[{'name': 'campaign.json'}]))
        write_json_atomic(self.campaign.parent / 'campaign.json', self.config)
        first = utc_now()
        write_json_atomic(self.campaign / 'campaign_state.json', {'tasks': [{'first_started_at': first}]})
        code = {'/example/code.py': 'abc'}
        signature = dict(configuration={}, code=code, inputs=[], version=1)
        unit = dict(id='a', inputs=[], output_dir=str(self.output.parent),
                    expected_outputs=['data.bin'])
        plan = dict(version=1, task='fixture', output_root=str(self.root), n_units=1)
        write_json_atomic(self.campaign / 'campaign_plan.json', dict(
            version=1, configuration=self.config,
            plans=[dict(plan=dict(plan, units=[dict(unit, configuration={})]), code=code)]))
        write_json_atomic(self.root / 'task.json', dict(plan, units=[dict(unit, signature=signature)]))
        self.output.write_bytes(b'valuable synthetic artifact')
        self.status = dict(unit_id='a', signature=signature, expected_outputs=['data.bin'],
                           started_at=utc_now(), status='success',
                           output_fingerprints={'data.bin': {'path': str(self.output),
                               'size': self.output.stat().st_size,
                               'mtime_ns': self.output.stat().st_mtime_ns}})
        write_json_atomic(self.output.parent / 'status.json', self.status)
        with locked_queue(self.queue) as queue:
            queue.transition('old', 'success', expected='running')
        self.removal = JobRemoval(self.state, {'ARTIFACTS_DIR': str(self.artifacts)}, [])
        self.journal = self.state / 'removals' / 'old.json'

    def submit(self, job, command, *, admit=True, repository='application'):
        files = {'job.json': json.dumps({'git_ref': 'main', 'campaigns': ['campaign.json'],
                                       'repository': repository}).encode(),
                 'campaign.json': json.dumps({'name': 'fixture', 'tasks': [
                     {'id': 'task', 'command': command}]}).encode()}
        snapshot(self.spool, job, files)
        if admit:
            with locked_queue(self.queue) as queue:
                queue.admit(self.spool)


class RemovalTests(RemovalFixture):
    def test_two_phase_and_permanent_tombstone(self):
        first = self.removal.process('old', '0' * 32)
        self.assertEqual(first['status'], 'ready')
        self.assertGreater(first['reclaimable_bytes'], 0)
        self.assertTrue(self.output.exists())
        self.assertNotIn(str(self.base), json.dumps(first))
        self.assertEqual(self.removal.process('old', None), first)
        self.assertEqual(self.removal.process('old', first['confirmation_id'])['status'], 'removed')
        self.assertFalse(self.root.exists())
        self.assertFalse(self.run.exists())
        self.assertFalse((self.spool / 'old').exists())
        self.assertFalse(self.journal.exists())
        self.submit('old', self.command)
        queue = JobQueue(self.queue)
        self.assertEqual(queue.rows['old']['status'], 'removed')
        self.assertEqual(len(queue.rows['old']), 4)
        self.assertFalse(queue.waiting())

    def test_confirm_without_prior_report(self):
        report = self.removal.process('old', 'a' * 32)
        self.assertEqual(report['status'], 'ready')
        self.assertTrue(self.output.exists())

    def test_changed_inventory_invalidates_confirmation(self):
        first = self.removal.process('old', None)
        write_json_atomic(self.root / 'progress.json', {'status': 'success'})
        second = self.removal.process('old', first['confirmation_id'])
        self.assertEqual(second['status'], 'ready')
        self.assertNotEqual(first['confirmation_id'], second['confirmation_id'])
        self.assertTrue(self.output.exists())

    def test_changed_scientific_output_rejected(self):
        first = self.removal.process('old', None)
        self.output.write_bytes(b'changed')
        self.assertEqual(self.removal.process('old', first['confirmation_id'])['status'], 'blocked')
        self.assertTrue(self.output.exists())

    def test_shared_pending_and_not_yet_admitted_input(self):
        first = self.removal.process('old', None)
        self.submit('new', ['python', '-m', 'example', '--input', str(self.root),
                           '--output', str(self.artifacts / 'new')], admit=False)
        self.assertEqual(self.removal.process('old', first['confirmation_id'])['status'], 'blocked')
        self.assertTrue(self.output.exists())

    def test_unrelated_disk_blocked_preparing_job(self):
        self.submit('new', ['python', '-m', 'example', '--input', str(self.base / 'input'),
                           '--output', str(self.artifacts / 'new')])
        with locked_queue(self.queue) as queue:
            queue.claim(self.spool)
        first = self.removal.process('old', None)
        self.assertEqual(first['status'], 'ready')
        self.assertEqual(self.removal.process('old', first['confirmation_id'])['status'], 'removed')

    def test_untracked_files_and_symlinks_are_protected(self):
        for kind in ('file', 'symlink', 'hardlink'):
            unknown = self.root / 'unknown'
            if kind == 'file':
                unknown.write_text('unrelated')
            elif kind == 'symlink':
                unknown.symlink_to(self.spool)
            else:
                os.link(self.output, unknown)
            self.assertEqual(self.removal.process('old', None)['status'], 'blocked')
            unknown.unlink()
        self.assertTrue(self.output.exists())

    def test_reused_attempt_rejected(self):
        self.status['started_at'] = '2000-01-01T00:00:00+00:00'
        write_json_atomic(self.output.parent / 'status.json', self.status)
        self.assertEqual(self.removal.process('old', None)['status'], 'blocked')

    def test_cancelled_job_with_abandoned_running_unit(self):
        self.status['status'] = 'running'
        write_json_atomic(self.output.parent / 'status.json', self.status)
        with locked_queue(self.queue) as queue:
            row = queue.rows['old']
            row.update(status='cancelled', cancel_requested_at=utc_now(), cancel_reason='manual',
                       updated_at=utc_now())
            queue.save()
        report = self.removal.process('old', None)
        self.assertEqual(report['status'], 'ready')
        self.assertEqual(self.removal.process('old', report['confirmation_id'])['status'], 'removed')

    def test_nested_mount_refused(self):
        with patch('hermine.orchestrator.jobs.removal.mounted_paths', return_value=(self.output.parent,)):
            self.assertEqual(self.removal.process('old', None)['status'], 'blocked')
        self.assertTrue(self.output.exists())

    def test_unstarted_rejected_job_does_not_protect_artifacts(self):
        self.submit('diagnostic', ['python', '-m', 'hermine.diagnostics', '--directory',
                                   'Artifacts', str(self.artifacts),
                                   '--output', str(self.artifacts / 'diag')])
        with locked_queue(self.queue) as queue:
            queue.claim(self.spool)
            queue.transition('diagnostic', 'rejected', expected='preparing')
        first = self.removal.process('old', None)
        self.assertEqual(first['status'], 'ready')

    def test_outside_artifact_root_and_protected_input(self):
        for removal in (JobRemoval(self.state, {}, []),
                        JobRemoval(self.state, {'ARTIFACTS_DIR': str(self.root)}, []),
                        JobRemoval(self.state, {'ARTIFACTS_DIR': str(self.artifacts)}, [self.root])):
            self.assertEqual(removal.process('old', None)['status'], 'blocked')

    def test_executor_and_task_locks(self):
        with task_lock(self.state / 'runs'):
            with self.assertRaises(TaskLockedError):
                self.removal.process('old', None)
        with task_lock(self.root):
            self.assertEqual(self.removal.process('old', None)['status'], 'blocked')

    def test_crash_after_staging_retries(self):
        first = self.removal.process('old', None)
        with patch('hermine.orchestrator.jobs.removal.shutil.rmtree', side_effect=OSError('simulated')):
            with self.assertRaises(OSError):
                self.removal.process('old', first['confirmation_id'])
        self.assertFalse(self.root.exists())
        self.assertTrue(self.run.exists())
        self.assertEqual(JobQueue(self.queue).rows['old']['status'], 'success')
        new_instance = JobRemoval(self.state, {'ARTIFACTS_DIR': str(self.artifacts)}, [])
        self.assertEqual(new_instance.process('old', first['confirmation_id'])['status'], 'removed')
        self.assertFalse(self.journal.exists())

    def test_crash_after_tombstone_recovers_metadata(self):
        first = self.removal.process('old', None)
        real = shutil.rmtree
        def fail_metadata(path, *args, **kwargs):
            if path == self.run:
                raise OSError('simulated')
            return real(path, *args, **kwargs)
        fail_metadata.avoids_symlink_attacks = True
        with patch('hermine.orchestrator.jobs.removal.shutil.rmtree', fail_metadata):
            with self.assertRaises(OSError):
                self.removal.process('old', first['confirmation_id'])
        self.assertEqual(JobQueue(self.queue).rows['old']['status'], 'removed')
        self.assertTrue(self.run.exists())
        self.assertEqual(self.removal.process('old', None)['status'], 'removed')
        self.assertFalse(self.run.exists())

    def test_poll_only_terminal_and_strict_confirmation(self):
        self.submit('new', ['python', '-m', 'example', '--output', str(self.artifacts / 'new')])
        inbox = Mock(config={'report_root': 'jobs'}, timeout_s=1.)
        inbox.read_json.side_effect = lambda job, name: b'{}' if name == 'remove-request.json' else None
        with patch('hermine.orchestrator.jobs.removal.publish_files') as publish:
            self.removal.poll(inbox, ['old', 'new'], JobQueue(self.queue).rows, threading.Lock(),
                              listings={'old': {'remove-request.json': None},
                                        'new': {'remove-request.json': None}})
        self.assertEqual([x.args for x in inbox.read_json.call_args_list],
                         [('old', 'remove-request.json')])
        self.assertEqual(json.loads(publish.call_args.args[0][0][1])['status'], 'ready')
        self.assertTrue(self.output.exists())
        for name in ('remove-request.json', 'remove-report.json', 'remove.json'):
            with self.assertRaises(InvalidJob):
                manifest(json.dumps({'repository': 'application', 'git_ref': 'main', 'campaigns': [name]}).encode())


class NestedRemovalTests(RemovalFixture):
    nested = True

    def test_only_effective_root_removed_and_siblings_preserved(self):
        unrelated = self.boundary / 'unrelated.txt'
        unrelated.write_text('leave me alone')
        sibling = self.boundary / 'sibling'
        sibling.mkdir()
        (sibling / 'data').write_text('other job')
        self.submit('new', ['python', '-m', 'example', '--output', str(sibling)])
        first = self.removal.process('old', None)
        self.assertEqual(first['status'], 'ready', first)
        self.assertEqual([r['directory'] for r in first['outputs']], ['old/qualification'])
        self.assertTrue(self.output.exists())
        self.assertEqual(self.removal.process('old', first['confirmation_id'])['status'], 'removed')
        self.assertFalse(self.root.exists())
        self.assertTrue(self.boundary.exists())
        self.assertEqual(unrelated.read_text(), 'leave me alone')
        self.assertEqual((sibling / 'data').read_text(), 'other job')

    def test_parent_reference_protects_nested_root(self):
        self.submit('new', ['python', '-m', 'example', '--input', str(self.boundary),
                            '--output', str(self.artifacts / 'new')], admit=False)
        self.assertEqual(self.removal.process('old', None)['status'], 'blocked')
        self.assertTrue(self.output.exists())

    def test_separate_input_equal_to_output_boundary_is_not_ignored(self):
        for output in (['--output', str(self.boundary)], ['--output=' + str(self.boundary)]):
            command = ['python', '-u', '-m', 'fixture', *output, '--input', str(self.boundary)]
            self.assertEqual(list(absolute_paths(command, omit_output=True)), [self.boundary])

    def test_escaped_noncanonical_or_symlink_plan_refused(self):
        path = self.campaign / 'campaign_plan.json'
        frozen = json.loads(path.read_text())
        link = self.boundary / 'link'
        link.symlink_to(self.artifacts)
        for root in (self.artifacts, self.artifacts / 'old-other', link / 'qualification',
                     self.boundary / '..' / 'old' / 'qualification'):
            frozen['plans'][0]['plan']['output_root'] = str(root)
            write_json_atomic(path, frozen)
            result = self.removal.process('old', None)
            self.assertEqual(result['status'], 'blocked', result)
            self.assertNotIn('confirmation_id', result)
            self.assertTrue(self.output.exists())

    def test_nested_mount_above_root_refused(self):
        with patch('hermine.orchestrator.jobs.removal.mounted_paths', return_value=(self.boundary,)):
            self.assertEqual(self.removal.process('old', None)['status'], 'blocked')
        self.assertTrue(self.output.exists())

    def test_nested_inventory_must_be_revalidated(self):
        first = self.removal.process('old', None)
        self.assertEqual(first['status'], 'ready', first)
        unknown = self.root / 'foreign.txt'
        unknown.write_text('not declared')
        second = self.removal.process('old', first['confirmation_id'])
        self.assertEqual(second['status'], 'blocked', second)
        self.assertTrue(unknown.exists())
        self.assertTrue(self.output.exists())

    def test_nested_crash_after_staging_preserves_parent(self):
        extra = self.boundary / 'keep.txt'
        extra.write_text('not owned by the task')
        first = self.removal.process('old', None)
        self.assertEqual(first['status'], 'ready', first)
        with patch('hermine.orchestrator.jobs.removal.shutil.rmtree', side_effect=OSError('simulated')):
            with self.assertRaises(OSError):
                self.removal.process('old', first['confirmation_id'])
        self.assertFalse(self.root.exists())
        self.assertTrue(extra.exists())
        replacement = JobRemoval(self.state, {'ARTIFACTS_DIR': str(self.artifacts)}, [])
        self.assertEqual(replacement.process('old', first['confirmation_id'])['status'], 'removed')
        self.assertEqual(extra.read_text(), 'not owned by the task')

    def other_nested_plan(self, inputs):
        boundary = self.artifacts / 'other'
        command = ['python', '-u', '-m', 'fixture', '--output', str(boundary)]
        self.submit('other', command)
        with locked_queue(self.queue) as queue:
            queue.claim(self.spool)
            queue.pin_commit('other', 'b' * 40, git_origin='example/application', source_root='src')
            queue.transition('other', 'running', expected='preparing')
            queue.transition('other', 'success', expected='running')
        run = self.state / 'runs/other'
        directory = run / 'campaign-001'
        write_json_atomic(run / 'execution.json', dict(
            version=1, job_id='other', git_commit='b' * 40, repository='application',
            source_root='src', campaigns=[{'name': 'campaign.json'}]))
        config = {'tasks': [{'id': 'other', 'command': command}]}
        write_json_atomic(directory / 'campaign.json', config)
        write_json_atomic(directory / 'run/campaign_plan.json', dict(
            version=1, configuration=config, plans=[{'plan': {
                'output_root': str(boundary / 'nested'), 'units': [{'inputs': inputs}]
            }}]))

    def test_unrelated_job_with_nested_plan_does_not_block_removal(self):
        self.other_nested_plan([str(self.base / 'input')])
        self.assertEqual(self.removal.process('old', None)['status'], 'ready')

    def test_other_job_frozen_plan_input_protects_nested_root(self):
        self.other_nested_plan([str(self.output)])
        self.assertEqual(self.removal.process('old', None)['status'], 'blocked')
        self.assertTrue(self.output.exists())


if __name__ == '__main__':
    unittest.main()
