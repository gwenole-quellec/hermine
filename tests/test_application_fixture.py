"""Small local application repositories and isolated runtimes for offline tests."""

import json
import subprocess
import venv

from hermine.orchestrator.jobs.inbox import private_directory
from hermine.orchestrator.runtime.identity import freeze_runtime, identify


ALIAS = 'application'
ORIGIN = 'example/application'
SOURCE_ROOT = 'src'
PROJECT = '[project]\nname = "fixture"\nversion = "1.0"\ndependencies = []\n'


def git(cwd, *args):
    return subprocess.check_output(['git', *args], cwd=cwd, text=True, stderr=subprocess.PIPE).strip()


def pinned_application(root, state, code):
    """Populate the managed bare cache with a local synthetic commit, no network."""
    checkout = root / 'fixture-origin'
    (checkout / SOURCE_ROOT).mkdir(parents=True)
    (checkout / SOURCE_ROOT / 'fixture.py').write_text(code)
    (checkout / 'pyproject.toml').write_text(PROJECT)
    git(checkout, 'init', '-q')
    git(checkout, 'add', '.')
    git(checkout, '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
        'commit', '-qm', 'Fixture')
    commit = git(checkout, 'rev-parse', 'HEAD')
    private_directory(state)
    cache = state / 'git' / (ALIAS + '.git')
    private_directory(cache.parent)
    git(checkout, 'clone', '--bare', '--no-hardlinks', str(checkout), str(cache))
    cache.chmod(0o700)
    git(cache, 'remote', 'set-url', 'origin', 'https://github.com/' + ORIGIN + '.git')
    registry = root / 'repositories.json'
    registry.write_text(json.dumps({ALIAS: {'github': ORIGIN, 'source_root': SOURCE_ROOT}}))
    registry.chmod(0o600)
    return commit, registry


def fixture_runtime(root, run):
    """Freeze a real dedicated venv without pip or network dependencies."""
    environment = root / 'scientific-venv'
    venv.EnvBuilder(with_pip=False).create(environment)
    runtime = identify(str(environment / 'bin/python'))
    return freeze_runtime(run, runtime)
