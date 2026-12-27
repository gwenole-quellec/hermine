"""Approve machine-local Python runtimes and freeze their identities per job."""

import json
import os
import subprocess
import sys
from pathlib import Path

from hermine.orchestrator.jobs.inbox import json_object, private_directory
from hermine.orchestrator.jobs.queue import read_private
from hermine.common.state import StateError, write_json_atomic


class PythonRuntimeError(StateError):
    """Missing, invalid or changed local Python runtime."""


# Use only the target interpreter's standard library. The inventory is a
# compatibility guard, not a byte-for-byte lock of all installed libraries.
PROBE = """
import hashlib, importlib.metadata as md, json, os, site, sys
packages = []
for d in md.distributions():
    metadata = (d.read_text('METADATA') or d.read_text('PKG-INFO') or '')
    direct = d.read_text('direct_url.json') or ''
    digest = hashlib.sha256((metadata + '\\0' + direct).encode()).hexdigest()
    packages.append([d.metadata['Name'] or '', d.version or '', digest])
print(json.dumps(dict(
    executable=sys.executable, prefix=sys.prefix, base_prefix=sys.base_prefix,
    version=sys.version, implementation=sys.implementation.name,
    user_site=bool(site.ENABLE_USER_SITE),
    packages=sorted(packages)), sort_keys=True))
"""


def python_path(value):
    """Keep the venv launcher path: resolving its final symlink loses the venv."""
    if not isinstance(value, str) or not value or '\0' in value:
        raise PythonRuntimeError('Invalid local Python interpreter')
    path = Path(value)
    if (not path.is_absolute() or str(path) != value
            or path.parent != path.parent.resolve()
            or not path.is_file() or not os.access(path, os.X_OK)
            or os.pathsep in value):
        raise PythonRuntimeError('Python interpreter must be an absolute executable path')
    return path


def controller_environment():
    """Sanitize Python overrides for installed controller subprocesses."""
    env = dict(os.environ)
    for key in ('PYTHONPATH', 'PYTHONHOME', 'PYTHONSTARTUP', 'PYTHONINSPECT'):
        env.pop(key, None)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    return env


def runtime_environment(python):
    """Use a dedicated scientific venv without competing Python paths."""
    env = controller_environment()
    competing_bins = {str(Path(env[key]) / 'bin') for key in ('VIRTUAL_ENV', 'CONDA_PREFIX')
                      if env.get(key)}
    if sys.prefix != sys.base_prefix:
        competing_bins.add(str(Path(sys.prefix) / 'bin'))
    for key in list(env):
        if key.startswith('PYTHON') or key in ('VIRTUAL_ENV', 'VIRTUAL_ENV_PROMPT',
                                               'CONDA_PREFIX', 'CONDA_DEFAULT_ENV'):
            env.pop(key, None)
    env.update(PYTHONDONTWRITEBYTECODE='1', PYTHONNOUSERSITE='1',
               VIRTUAL_ENV=str(Path(python).parent.parent))
    path = [str(Path(python).parent)]
    path.extend(part for part in env.get('PATH', os.defpath).split(os.pathsep)
                if Path(part).is_absolute() and part not in competing_bins and part != path[0])
    env['PATH'] = os.pathsep.join(path)
    return env


def identify(value):
    """Require a dedicated, non-system-site-packages scientific venv."""
    python = python_path(value)
    env = runtime_environment(python)
    try:
        process = subprocess.run([str(python), '-I', '-B', '-c', PROBE], cwd='/',
                                 env=env, stdin=subprocess.DEVNULL,
                                 capture_output=True, text=True, timeout=60, check=True)
        record = json.loads(process.stdout)
        if record['executable'] != str(python):
            raise ValueError('Interpreter executable mismatch')
        prefix = Path(record['prefix'])
        if (prefix != python.parent.parent or prefix != prefix.resolve()
                or prefix == Path(record['base_prefix']) or record['user_site']
                or python.parent.name != 'bin'):
            raise ValueError('Expected a dedicated virtual environment')
        cfg = (prefix / 'pyvenv.cfg').read_text(encoding='utf-8')
        settings = dict((k.strip().lower(), v.strip().lower())
                        for k, v in (line.split('=', 1) for line in cfg.splitlines()
                                     if '=' in line))
        if settings.get('include-system-site-packages') != 'false':
            raise ValueError('System site-packages must be disabled')
        return dict(version=1, python=str(python), identity=record)
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
        raise PythonRuntimeError('Cannot identify the configured Python environment') from error


def load_runtime(path):
    return json_object(read_private(path, 8 * 1024 * 1024))


def verify_runtime(record):
    if (not isinstance(record, dict) or record.get('version') != 1
            or not isinstance(record.get('python'), str)
            or identify(record['python']) != record):
        raise PythonRuntimeError('Pinned Python environment has changed; restore it before retrying')
    return record


def freeze_runtime(root, record):
    """Freeze local interpreter and dependency metadata before running any task."""
    private_directory(root)
    path = root / 'runtime.json'
    if path.exists() or path.is_symlink():
        if load_runtime(path) != record:
            raise PythonRuntimeError('Pinned Python environment has changed; restore it before retrying')
        return record

    if (root / 'execution.json').exists():
        raise PythonRuntimeError('Missing frozen runtime for existing execution')
    write_json_atomic(path, record)
    return record
