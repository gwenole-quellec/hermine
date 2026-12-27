"""Exercise managed bare repositories with real Git and an offline fixture origin."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine.common.state import task_lock
from hermine.orchestrator.jobs.inbox import private_directory, snapshot
from hermine.orchestrator.jobs.queue import locked_queue, JobQueue
from hermine.orchestrator.runtime.repositories import (
    GitVersions, RepositoryRegistry, UnapprovedRef, VersionError, prepare,
)


class ManagedRepositoriesTests(unittest.TestCase):
    def setUp(self):
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.state = self.root / 'state'
        private_directory(self.state)
        self.config = self.root / 'repositories.json'
        self.write_config({'method': {'github': 'example/method', 'source_root': 'src'}})
        self.remote = self.root / 'origin'
        self.remote.mkdir()
        self.git(self.remote, 'init', '-q')
        (self.remote / 'src').mkdir()
        (self.remote / 'src' / 'method.py').write_text('VALUE = 1\n')
        self.git(self.remote, 'add', '.')
        self.git(self.remote, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                 'commit', '-qm', 'First')
        self.first = self.git(self.remote, 'rev-parse', 'HEAD')
        self.git(self.remote, 'tag', 'v1')
        (self.remote / 'src' / 'method.py').write_text('VALUE = 2\n')
        self.git(self.remote, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                 'commit', '-qam', 'Second')
        self.second = self.git(self.remote, 'rev-parse', 'HEAD')
        self.calls = []
        actual_git = GitVersions.git
        fixture = self

        def offline_git(target, *args, **kwargs):
            fixture.calls.append((target.repo, args))
            # Substitute a local origin ONLY for network operations in this
            # test. Real Git verifies configuration, refs, objects and worktrees.
            if args[0] in ('fetch', 'ls-remote'):
                args = tuple(str(fixture.remote) if a == 'origin' else a for a in args)
            return actual_git(target, *args, **kwargs)

        patcher = patch.object(GitVersions, 'git', offline_git)
        patcher.start()
        self.addCleanup(patcher.stop)

    @staticmethod
    def git(cwd, *args):
        return subprocess.check_output(['git', *args], cwd=cwd, text=True, stderr=subprocess.PIPE).strip()

    def write_config(self, value):
        self.config.write_text(json.dumps(value))
        self.config.chmod(0o600)

    def registry(self):
        return RepositoryRegistry(self.state, self.config)

    def network_calls(self):
        return [args for _, args in self.calls if args[0] in ('fetch', 'ls-remote')]

    def test_lazy_registry_and_tag_and_sha_reuse(self):
        self.write_config({'method': {'github': 'example/method', 'source_root': 'src'},
                           'unused': {'github': 'example/unused'}})
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        self.assertFalse(target.repo.exists())
        self.assertFalse(registry.targets['unused'].repo.exists())
        self.assertEqual(self.network_calls(), [])
        self.assertTrue(any(target.repo.is_relative_to(path) for path in registry.protected))
        with task_lock(registry.root):
            self.assertEqual(target.resolve('v1'), self.first)
            one = target.ensure(self.first)
            self.assertEqual(target.resolve(self.second), self.second)
            two = target.ensure(self.second)
        self.assertEqual(self.git(target.repo, 'rev-parse', '--is-bare-repository'), 'true')
        self.assertEqual(self.git(target.repo, 'remote', 'get-url', 'origin'), 'https://github.com/example/method.git')
        self.assertEqual(target.repo, self.state / 'git' / 'method.git')
        self.assertEqual(one, self.state / 'versions/repositories/method' / self.first)
        self.assertEqual((one / 'src/method.py').read_text(), 'VALUE = 1\n')
        self.assertEqual((two / 'src/method.py').read_text(), 'VALUE = 2\n')
        self.assertTrue(target.tracked_file(one, self.first, 'src/method.py'))
        self.assertNotEqual(one, two)
        self.assertFalse(registry.targets['unused'].repo.exists())
        # A fresh controller can resume the pinned worktrees without a fetch.
        self.calls.clear()
        reopened = self.registry()
        with task_lock(reopened.root):
            pinned = reopened.select({'repository': 'method', 'git_commit': self.first,
                                      'git_origin': 'example/method', 'source_root': 'src'})
            self.assertEqual(pinned.ensure(self.first), one)
            self.assertEqual(pinned.ensure(self.second), two)
        self.assertEqual(self.network_calls(), [])
        self.assertFalse(any(args[0] == 'init' for _, args in self.calls))

    def test_persistent_job_pin_and_reopen(self):
        spool, queue = self.state / 'inbox', self.state / 'queue'
        private_directory(spool)
        private_directory(queue)
        snapshot(spool, 'job', {
            'job.json': b'{"repository":"method","git_ref":"v1","campaigns":["campaign.json"]}',
            'campaign.json': b'{"name":"Example","tasks":[{}]}',
        })
        registry = self.registry()
        with locked_queue(queue) as q:
            q.admit(spool)
            job, commit, checkout = prepare(q, spool, registry)
        self.assertEqual((job, commit), ('job', self.first))
        self.assertEqual(JobQueue(queue).rows['job']['git_commit'], self.first)
        self.git(self.remote, 'tag', '-f', 'v1', self.second)
        self.calls.clear()
        with locked_queue(queue) as q:
            self.assertEqual(prepare(q, spool, self.registry()), (job, commit, checkout))
        self.assertEqual(self.network_calls(), [])

    def test_origin_change_refused_without_network(self):
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        with task_lock(registry.root):
            target.resolve('v1')
        self.git(target.repo, 'remote', 'set-url', 'origin', 'https://github.com/other/method.git')
        self.calls.clear()
        with task_lock(registry.root), self.assertRaises(VersionError):
            target.resolve('v1')
        self.assertEqual(self.network_calls(), [])
        self.assertEqual(self.git(target.repo, 'remote', 'get-url', 'origin'), 'https://github.com/other/method.git')

    def test_missing_pinned_cache_never_reinitialized(self):
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        with task_lock(registry.root), self.assertRaises(VersionError):
            target.ensure(self.first)
        self.assertFalse(target.repo.exists())
        self.assertEqual(self.network_calls(), [])

    def test_failed_initialization_can_be_retried(self):
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        real_git = target.git

        def fail_init(*args, **kwargs):
            if args[:2] == ('remote', 'add'):
                raise VersionError('fixture failure')
            return real_git(*args, **kwargs)

        with task_lock(registry.root):
            with patch.object(target, 'git', side_effect=fail_init), self.assertRaises(VersionError):
                target.resolve('v1')
            self.assertFalse(target.repo.exists())
            self.assertEqual(list(target.repo.parent.glob('.init-*')), [])
            self.assertEqual(target.resolve('v1'), self.first)

    def test_unreachable_sha_and_missing_tag_are_rejected(self):
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        with task_lock(registry.root):
            with self.assertRaises(UnapprovedRef):
                target.resolve('0' * 40)
            with self.assertRaises(UnapprovedRef):
                target.resolve('nonexistent')
            self.assertEqual(target.resolve('v1'), self.first)

    def test_symlink_and_existing_non_bare_cache_refused(self):
        registry = self.registry()
        target = registry.select({'repository': 'method'})
        target.repo.symlink_to(self.remote, target_is_directory=True)
        self.calls.clear()
        with task_lock(registry.root), self.assertRaises(VersionError):
            target.resolve('v1')
        self.assertEqual(self.network_calls(), [])
        target.repo.unlink()
        private_directory(target.repo)
        self.git(target.repo, 'init', '-q')
        with task_lock(registry.root), self.assertRaises(VersionError):
            target.resolve('v1')
        self.assertEqual(self.network_calls(), [])

    def test_local_checkout_option_is_rejected(self):
        self.write_config({'method': {'github': 'example/method', 'source_root': 'src', 'path': str(self.remote)}})
        with self.assertRaises(VersionError):
            self.registry()
        self.assertEqual(self.network_calls(), [])

    def test_no_reserved_repository_alias(self):
        self.write_config({'hermine': {'github': 'example/method', 'source_root': 'src'}})
        target = self.registry().select({'repository': 'hermine'})
        self.assertEqual(target.repo, self.state / 'git/hermine.git')

    def test_unknown_alias_and_changed_pin_refused_before_fetch(self):
        registry = self.registry()
        with self.assertRaises(UnapprovedRef):
            registry.select({'repository': 'unknown'})
        with self.assertRaises(VersionError):
            registry.select({'repository': 'method', 'git_commit': self.first,
                             'git_origin': 'other/method', 'source_root': 'src'})
        with self.assertRaises(VersionError):
            registry.select({'repository': 'method', 'git_commit': self.first,
                             'git_origin': 'example/method', 'source_root': '.'})
        self.assertEqual(self.network_calls(), [])
        self.assertFalse(registry.targets['method'].repo.exists())


if __name__ == '__main__':
    unittest.main()
