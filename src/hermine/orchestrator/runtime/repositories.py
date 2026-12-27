"""Prepare pinned Git checkouts from locally approved repositories."""

import hashlib
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from hermine.orchestrator.jobs.inbox import MAX_JSON_BYTES, json_object, private_directory
from hermine.orchestrator.jobs.queue import QueueError, read_private, read_snapshot
from hermine.orchestrator.paths import CONTROLLER
from hermine.common.state import sync_directory, task_lock
from hermine.common.validation import valid_git_ref, valid_id


SHA = re.compile(r'[0-9a-f]{40}')
# The origin is a locally configured GitHub owner/repository, never a remote job field.
GITHUB_REPOSITORY = re.compile(r'[A-Za-z0-9][A-Za-z0-9-]*/[A-Za-z0-9][A-Za-z0-9_.-]*')
SOURCE_COMPONENT = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]*')
REMOTE_REFS = 'refs/hermine/origin/'


def trusted_origins(github):
    return frozenset(
        prefix + github + suffix
        for prefix in ('https://github.com/', 'git@github.com:',
                       'ssh://git@github.com/', 'ssh://git@ssh.github.com:443/')
        for suffix in ('', '.git')
    )


def valid_source_root(value):
    return (isinstance(value, str) and (value == '.' or
            all(SOURCE_COMPONENT.fullmatch(p) and p not in ('.', '..')
                for p in value.split('/'))))


def source_directory(checkout, source_root):
    """Return a real directory within the pinned checkout, without symlink traversal."""
    if not valid_source_root(source_root):
        raise VersionError('Invalid Python source root')
    path = checkout / source_root
    if (not path.is_dir() or path.resolve() != path or not path.is_relative_to(checkout)
            or os.pathsep in str(path)):
        raise VersionError('Python source root is missing or not a real checkout directory')
    return path


class VersionError(RuntimeError):
    """Git preparation failed; keep the local job for inspection/retry."""


class UnapprovedRef(VersionError):
    """The requested reference is invalid or not in the trusted repository."""


class GitVersions:
    def __init__(self, repo, root, timeout_s=120, *, github, source_root="."):
        self.repo = repo.absolute()
        if self.repo != self.repo.resolve():
            raise VersionError('Git cache path must be canonical')
        self.root = root.absolute()
        self.timeout_s = timeout_s
        if not isinstance(github, str) or not GITHUB_REPOSITORY.fullmatch(github):
            raise VersionError('Invalid approved GitHub repository')
        if not valid_source_root(source_root):
            raise VersionError('Invalid approved Python source root')
        self.github, self.source_root = github, source_root
        if not 0 < timeout_s <= 3600:
            raise VersionError('Invalid Git timeout')
        if overlaps(self.repo, self.root.resolve()):
            raise VersionError('Repository and versions directory must be disjoint')
        private_directory(self.root)
        # Populate the bare cache lazily under the versions lock.
        self.common_dir = self.repo

    def validate_cache(self):
        if self.repo.resolve() != self.repo or not self.repo.is_dir():
            raise VersionError('Managed Git cache is missing or invalid')
        try:
            private_directory(self.repo.parent)
            private_directory(self.repo)
        except (OSError, ValueError):
            raise VersionError('Managed Git cache is not an owned private directory') from None
        if (self.git('rev-parse', '--is-bare-repository') != 'true'
                or self.git_dir(self.repo) != self.repo
                or Path(self.git('rev-parse', '--absolute-git-dir')).resolve() != self.repo):
            raise VersionError('Managed Git cache is not an independent bare repository')

    def initialize_cache(self):
        """Publish an empty bare cache atomically, before fetching approved refs.

        The caller holds the versions lock. Never replace or reset an existing
        cache: it may hold refs needed by pinned jobs.
        """
        if self.repo.exists() or self.repo.is_symlink():
            return  # check_origin() validates it even if no fetch is needed.
        try:
            private_directory(self.repo.parent)
            if self.repo.parent.resolve() != self.repo.parent:
                raise VersionError('Invalid managed Git cache directory')
            with tempfile.TemporaryDirectory(prefix='.init-', dir=self.repo.parent) as temp:
                stage = Path(temp) / 'repository'
                private_directory(stage)
                self.git('init', '--bare', '--template=', '--object-format=sha1', cwd=stage)
                self.git('remote', 'add', 'origin', f'https://github.com/{self.github}.git', cwd=stage)
                self.check_origin(cwd=stage)
                os.rename(stage, self.repo)
                sync_directory(self.repo.parent)
        except (OSError, ValueError):
            raise VersionError('Managed Git cache initialization failed') from None

    def check_origin(self, cwd=None):
        if cwd is None:
            self.validate_cache()
        # get-url also expands Git's local url.*.insteadOf configuration.
        urls = self.git('remote', 'get-url', '--all', 'origin', cwd=cwd).splitlines()
        if len(urls) != 1 or urls[0] not in trusted_origins(self.github):
            raise VersionError('Origin does not match the locally approved GitHub repository')

    def git(self, *args, cwd=None, allow_failure=False, missing_exit=None):
        # Do not inherit caller overrides for repository selection/configuration.
        env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
        env.update(GIT_TERMINAL_PROMPT='0', GIT_NO_REPLACE_OBJECTS='1')
        try:
            result = subprocess.run(
                ['git', '-c', 'core.hooksPath=/dev/null', '-c', 'http.followRedirects=false', *args],
                cwd=self.repo if cwd is None else cwd, env=env,
                stdin=subprocess.DEVNULL, capture_output=True, text=True,
                timeout=self.timeout_s, check=False
            )
        except (OSError, subprocess.TimeoutExpired, UnicodeError):
            raise VersionError(f'Git {args[0]} unavailable or timed out') from None
        if result.returncode:
            if allow_failure or result.returncode == missing_exit:
                return None
            raise VersionError(f'Git {args[0]} failed (exit {result.returncode})')
        return result.stdout.strip()

    def git_dir(self, cwd):
        return (cwd / self.git('rev-parse', '--git-common-dir', cwd=cwd)).resolve()

    def resolve(self, ref):
        """Resolve a tag or full commit SHA from the trusted origin.

        For a SHA, require ancestry of a fetched branch or tag, not merely
        existence in the local object database (which can include other repos).
        The caller holds the versions lock across resolution and pinning.
        """
        if not valid_git_ref(ref):
            raise UnapprovedRef('Expected a tag or full SHA-1 commit')
        self.initialize_cache()
        self.check_origin()
        dest = 'refs/hermine/versions/' + hashlib.sha256(ref.encode()).hexdigest()
        if SHA.fullmatch(ref):
            self.git('fetch', '--prune', '--no-prune-tags', '--no-tags', '--refmap=', '--no-recurse-submodules',
                     'origin', '+refs/heads/*:' + REMOTE_REFS + 'heads/*',
                     '+refs/tags/*:' + REMOTE_REFS + 'tags/*')
            commit = self.git('rev-parse', '--verify', ref + '^{commit}', allow_failure=True)
            if commit != ref or not self.git('for-each-ref', '--format=%(refname)',
                                             '--contains=' + ref, REMOTE_REFS):
                raise UnapprovedRef('Commit is not reachable from a trusted origin branch or tag')
            self.git('update-ref', dest, commit)
        else:
            source = 'refs/tags/' + ref
            self.git('check-ref-format', source)
            try:
                self.git('fetch', '--no-tags', '--refmap=', '--no-recurse-submodules', 'origin', f'+{source}:{dest}')
            except VersionError:
                # Git ls-remote --exit-code returns 2 only when no ref matches.
                # A connection or authentication failure is not proof of absence.
                if self.git('ls-remote', '--exit-code', '--refs', 'origin', source, missing_exit=2) is None:
                    raise UnapprovedRef('Tag does not exist in the trusted origin') from None
                raise
            commit = self.git('rev-parse', '--verify', dest + '^{commit}')
        if not SHA.fullmatch(commit):
            raise VersionError('Unexpected commit resolved from origin')
        return commit

    def tracked_file(self, checkout, commit, relative):
        """Check a regular file in the pinned Git tree and its checkout."""
        entry = self.git('ls-tree', commit, '--', relative, cwd=checkout)
        if not re.fullmatch(r'100(?:644|755) blob [0-9a-f]{40}\t' + re.escape(relative), entry):
            return False
        path = checkout / relative
        return path.is_file() and not path.is_symlink() and path.resolve() == path

    def ensure(self, commit):
        """Create or verify the exact detached worktree, never reset/delete it."""
        if not isinstance(commit, str) or not SHA.fullmatch(commit):
            raise VersionError('Invalid pinned commit')
        self.check_origin()
        path = self.root / commit
        if self.git('rev-parse', '--verify', commit + '^{commit}') != commit:
            raise VersionError('Pinned commit unavailable')
        if not path.exists() and not path.is_symlink():
            self.git('worktree', 'add', '--detach', str(path), commit)
        if path.is_symlink() or not path.is_dir():
            raise VersionError('Invalid worktree path')
        if (self.git_dir(path) != self.common_dir
                or Path(self.git('rev-parse', '--show-toplevel', cwd=path)).resolve() != path.resolve()
                or self.git('rev-parse', '--verify', 'HEAD', cwd=path) != commit
                or self.git('symbolic-ref', '-q', 'HEAD', cwd=path, allow_failure=True) is not None
                or self.git('status', '--porcelain=v1', '--untracked-files=all', cwd=path)):
            raise VersionError('Worktree is not the expected clean detached checkout')
        source_directory(path, self.source_root)
        return path


def overlaps(a, b):
    return a.is_relative_to(b) or b.is_relative_to(a)


class RepositoryRegistry:
    """Load approved aliases; all Git object databases are managed bare caches."""

    def __init__(self, state, registry_path=None, timeout_s=120):
        self.root = state / 'versions'
        entries = json_object(read_private(registry_path, MAX_JSON_BYTES)) if registry_path else {}
        self.targets = {}
        if overlaps(CONTROLLER, state):
            raise VersionError('Controller package and state directory must be disjoint')
        for alias, item in entries.items():
            if (not valid_id(alias) or not isinstance(item, dict)
                    or set(item) - {'github', 'source_root'}
                    or 'github' not in item):
                raise VersionError('Approved repository requires github and optional source_root')
            cache_root = state / 'git'
            namespace = self.root / 'repositories'
            for path in (cache_root, namespace):
                private_directory(path)
                if path != path.resolve():
                    raise VersionError('Git cache and worktree directories must be canonical')
            path = cache_root / (alias + '.git')
            versions_root = namespace / alias
            if (path != path.resolve() or versions_root != versions_root.resolve()
                    or overlaps(path, CONTROLLER) or overlaps(versions_root, CONTROLLER)):
                raise VersionError('Git cache and worktree paths must be canonical and disjoint from the package')
            self.targets[alias] = GitVersions(path, versions_root, timeout_s,
                                               github=item['github'], source_root=item.get('source_root', '.'))

        self.protected = [
            state / 'git',
            self.root,
            state / 'environments',
            state / 'environment-locks',
        ]
        if sys.prefix != sys.base_prefix:
            self.protected.append(Path(sys.prefix).resolve())
        if registry_path is not None:
            self.protected.append(registry_path.resolve())

    def select(self, row):
        alias = row['repository']
        target = self.targets.get(alias)
        if target is None:
            if 'git_commit' in row:
                raise VersionError('Pinned repository is no longer approved locally')
            raise UnapprovedRef('Repository is not approved locally')
        if 'git_commit' in row and (
                row.get('git_origin') != target.github
                or row.get('source_root') != target.source_root):
            raise VersionError('Pinned repository identity or source root has changed')
        return target


def prepare(queue, spool, registry):
    """Reserve/reopen one job, check its receipt, persist SHA, verify checkout.

    Keep the job preparing until an executor actually starts. Never run a
    submitted command here. Caller holds the queue lock.
    """
    row = queue.active()
    if row is not None and row['status'] != 'preparing':
        raise QueueError('Another job is already executing')
    if row is None:
        row = queue.claim(spool)
    if row is None:
        return None
    job = row['job_id']
    submission = read_snapshot(spool / job)
    if any(row[key] != value for key, value in submission.items()):
        raise QueueError('Reserved submission changed')
    with task_lock(registry.root):
        commit = row.get('git_commit')
        try:
            target = registry.select(row)
            if commit is None:
                commit = target.resolve(row['git_ref'])
                queue.pin_commit(job, commit, git_origin=target.github,
                                 source_root=target.source_root)
        except UnapprovedRef:
            queue.transition(job, 'rejected', expected='preparing')
            raise
        return job, commit, target.ensure(commit)
