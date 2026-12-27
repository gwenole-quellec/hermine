"""Validate scientific dependencies and identify managed Python environments."""

import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

from hermine.orchestrator.jobs.inbox import private_directory
from hermine.orchestrator.runtime.identity import (
    identify, load_runtime, runtime_environment, verify_runtime,
)
from hermine.common.signatures import canonical_json
from hermine.common.state import (
    StateError, task_lock, write_json_atomic, write_text_atomic,
)


PROJECT_FILENAME = 'pyproject.toml'
MAX_PROJECT_BYTES = 1024 * 1024

PROVISIONING_VERSION = 2
PACKAGE_INDEX = 'https://pypi.org/simple/'

NAME = r'[a-zA-Z0-9](?:[a-zA-Z0-9._-]*[a-zA-Z0-9])?'
VERSION = r'[0-9][a-zA-Z0-9.!+_*\-]*'
SPECIFIER = rf'(?:==|!=|>=|<=|~=|>|<){VERSION}'
SPECIFIERS = rf'{SPECIFIER}(?:,{SPECIFIER})*'

REQUIREMENT = re.compile(rf'({NAME})({SPECIFIERS})?')
PYTHON_REQUIREMENT = re.compile(SPECIFIERS)


class DependencyError(ValueError):
    """Missing or invalid scientific dependency declarations."""


def normalize_name(name):
    """Normalize a distribution name according to PEP 503."""
    return re.sub(r'[-_.]+', '-', name).lower()


def normalize_requirement(value):
    """Accept only named packages with optional version constraints."""
    if not isinstance(value, str) or not value.isascii():
        raise DependencyError('Invalid dependency declaration')

    value = value.strip(' ')
    value = re.sub(r' *(==|!=|>=|<=|~=|>|<|,) *', r'\1', value)

    match = REQUIREMENT.fullmatch(value)

    if match is None:
        raise DependencyError(f'Unsupported dependency: {value!r}')

    name = normalize_name(match[1])
    constraints = match[2] or ''

    if constraints:
        constraints = ','.join(sorted(constraints.split(',')))

    return name, name + constraints


def project_dependencies(content):
    """Extract static runtime dependencies from a PEP 621 project."""
    if not isinstance(content, bytes):
        raise DependencyError('Expected pyproject.toml bytes')

    if not content or len(content) > MAX_PROJECT_BYTES:
        raise DependencyError('Invalid pyproject.toml size')

    try:
        document = tomllib.loads(content.decode('utf-8'))
    except (UnicodeDecodeError, ValueError) as error:
        raise DependencyError('Invalid pyproject.toml') from error

    project = document.get('project')

    if not isinstance(project, dict):
        raise DependencyError('Missing project metadata')

    dynamic = project.get('dynamic', [])

    if (not isinstance(dynamic, list)
            or any(not isinstance(key, str) for key in dynamic)
            or {'dependencies', 'requires-python'}.intersection(dynamic)):
        raise DependencyError('Dynamic dependencies are not supported')

    dependencies = project.get('dependencies', [])

    if not isinstance(dependencies, list):
        raise DependencyError('Expected a list of dependencies')

    packages = {}

    for value in dependencies:
        name, requirement = normalize_requirement(value)

        if name in packages:
            raise DependencyError(f'Duplicate dependency: {name}')

        packages[name] = requirement

    requires_python = project.get('requires-python', '')

    if not isinstance(requires_python, str):
        raise DependencyError('Invalid Python version requirement')

    requires_python = requires_python.replace(' ', '')

    if requires_python:
        if not PYTHON_REQUIREMENT.fullmatch(requires_python):
            raise DependencyError('Unsupported Python version requirement')

        requires_python = ','.join(
            sorted(requires_python.split(','))
        )

    return {
        'dependencies': sorted(packages.values()),
        'requires_python': requires_python,
    }


def environment_identity(content):
    """Describe declared dependencies and the local base interpreter."""
    dependencies = project_dependencies(content)
    executable = Path(sys._base_executable).resolve(strict=True)

    with executable.open('rb') as stream:
        executable_hash = hashlib.file_digest(
            stream, 'sha256'
        ).hexdigest()

    return {
        'version': PROVISIONING_VERSION,
        'index': PACKAGE_INDEX,
        'project': dependencies,
        'python': {
            'version': sys.version,
            'implementation': sys.implementation.name,
            'executable_sha256': executable_hash,
            'base_prefix': sys.base_prefix,
            'cache_tag': sys.implementation.cache_tag,
        },
        'platform': {
            'system': platform.system(),
            'machine': platform.machine(),
            'libc': list(platform.libc_ver()),
        },
    }


def environment_id(identity):
    """Return a deterministic identifier for an environment identity."""
    encoded = canonical_json(identity).encode('ascii')

    return hashlib.sha256(encoded).hexdigest()


class ProvisioningError(StateError):
    """Cannot provision or reuse a managed Python environment."""


def pip_environment(python):
    """Prevent inherited pip settings from changing installation policy."""
    env = runtime_environment(python)

    for key in list(env):
        if key.startswith('PIP_'):
            env.pop(key)

    env['PIP_CONFIG_FILE'] = os.devnull

    return env


def run_provisioning(command, env, *, capture=False):
    """Execute a provisioning command without a shell."""
    try:
        process = subprocess.run(
            command,
            cwd='/',
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE if capture else None,
            text=True,
            check=True,
        )
        return process.stdout

    except (OSError, subprocess.SubprocessError) as error:
        raise ProvisioningError(
            'Python environment provisioning failed'
        ) from error


def check_python_requirement(python, requirement, env):
    """Check project compatibility using pip's version parser."""
    if not requirement:
        return

    code = (
        'import platform, sys\n'
        'from pip._vendor.packaging.specifiers import InvalidSpecifier, SpecifierSet\n'
        'try:\n'
        '    print("compatible" if SpecifierSet(sys.argv[1]).contains(platform.python_version()) else "incompatible")\n'
        'except InvalidSpecifier:\n'
        '    print("invalid")\n'
    )

    result = run_provisioning(
        [str(python), '-I', '-B', '-c', code, requirement],
        env, capture=True,
    ).strip()
    if result in ('incompatible', 'invalid'):
        raise DependencyError('Python version requirement is not satisfied or invalid')
    if result != 'compatible':
        raise ProvisioningError('Unexpected Python compatibility check result')


def ensure_environment(state, content):
    """Create or verify an immutable managed Python environment."""
    identity = environment_identity(content)
    identifier = environment_id(identity)
    project = identity['project']

    state = Path(state).resolve(strict=True)
    environments = state / 'environments'
    locks = state / 'environment-locks'

    private_directory(environments)
    private_directory(locks)

    root = environments / identifier
    lock = locks / identifier

    private_directory(lock)

    python = root / 'bin' / 'python'
    marker = root / 'runtime.json'
    identity_file = root / 'identity.json'
    resolved_file = root / 'requirements.resolved.txt'

    with task_lock(lock):

        if root.exists() or root.is_symlink():
            private_directory(root)

            if marker.exists() or marker.is_symlink():
                # Never modify a completed environment.
                record = load_runtime(marker)

                if (record.get('python') != str(python)
                        or record.get('isolated') is not True):
                    raise ProvisioningError(
                        'Unexpected managed Python runtime'
                    )

                if (identity_file.is_symlink()
                        or json.loads(identity_file.read_text(
                            encoding='utf-8')) != identity):
                    raise ProvisioningError(
                        'Managed environment identity has changed'
                    )

                if (resolved_file.is_symlink()
                        or not resolved_file.is_file()):
                    raise ProvisioningError(
                        'Missing resolved dependency inventory'
                    )

                return verify_runtime(record)

            # Recover from an interrupted installation.
            shutil.rmtree(root)

        private_directory(root)

        try:
            write_json_atomic(identity_file, identity)

            base = str(
                Path(sys._base_executable).resolve(strict=True)
            )

            env = pip_environment(python)

            run_provisioning(
                [base, '-I', '-B', '-m', 'venv', str(root)],
                env,
            )

            check_python_requirement(
                python, project['requires_python'], env
            )

            pip = [
                str(python), '-I', '-B', '-m', 'pip',
                '--disable-pip-version-check',
                '--no-input',
            ]

            if project['dependencies']:
                run_provisioning(
                    [
                        *pip, 'install',
                        '--index-url', PACKAGE_INDEX,
                        '--only-binary=:all:',
                        *project['dependencies'],
                    ],
                    env,
                )

            run_provisioning([*pip, 'check'], env)

            resolved = run_provisioning(
                [*pip, 'freeze', '--all'],
                env,
                capture=True,
            )

            write_text_atomic(resolved_file, resolved)

            record = identify(str(python))

            # Completion marker: always written last.
            write_json_atomic(marker, record)

            return record

        except BaseException:
            if not marker.exists() and not marker.is_symlink():
                shutil.rmtree(root)
            raise
