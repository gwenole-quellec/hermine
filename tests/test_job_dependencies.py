"""Job dependency testing."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine.orchestrator.runtime.dependencies import (
    DependencyError,
    project_dependencies,
    environment_identity,
    environment_id,
    ensure_environment,
)

from hermine.orchestrator.runtime.identity import PythonRuntimeError


def project(dependencies, requires_python='>=3.10'):
    return (
        '[project]\n'
        'name = "example"\n'
        'version = "0.1.0"\n'
        f'requires-python = {json.dumps(requires_python)}\n'
        f'dependencies = {json.dumps(dependencies)}\n'
    ).encode()


class TestProjectDependencies(unittest.TestCase):

    def test_valid_dependencies(self):
        content = project([
            'numpy',
            'pandas>=2.0',
            'MARMOTTA >= 0.1.0, < 0.2.0',
        ])

        self.assertEqual(
            project_dependencies(content),
            {
                'dependencies': [
                    'marmotta<0.2.0,>=0.1.0',
                    'numpy',
                    'pandas>=2.0',
                ],
                'requires_python': '>=3.10',
            },
        )

    def test_empty_dependencies(self):
        self.assertEqual(
            project_dependencies(project([]))['dependencies'],
            [],
        )

    def test_duplicate_dependency(self):
        with self.assertRaises(DependencyError):
            project_dependencies(project(['foo-bar', 'Foo_Bar']))

    def test_invalid_dependencies(self):
        invalid = [
            '',
            '--index-url https://example.org/simple/',
            '--extra-index-url https://example.org/simple/',
            '-r requirements.txt',
            '-e ./package',
            '../package',
            '/tmp/package.whl',
            'https://example.org/package.whl',
            'numpy @ https://example.org/package.whl',
            'git+https://github.com/example/repo.git',
            'numpy; python_version >= "3.12"',
            'numpy[extra]',
            'numpy\n--trusted-host example.org',
            'numpy --no-deps',
        ]

        for dependency in invalid:
            with self.subTest(dependency=dependency):
                with self.assertRaises(DependencyError):
                    project_dependencies(project([dependency]))

    def test_invalid_metadata(self):
        invalid = [
            b'',
            b'invalid toml',
            b'[build-system]\n',
            b'[project]\ndependencies = "numpy"\n',
            b'[project]\ndynamic = ["dependencies"]\n',
            b'[project]\ndynamic = ["requires-python"]\n',
        ]

        for content in invalid:
            with self.subTest(content=content):
                with self.assertRaises(DependencyError):
                    project_dependencies(content)

    def test_invalid_python_requirement(self):
        with self.assertRaises(DependencyError):
            project_dependencies(project([], 'anything'))


class TestEnvironmentIdentity(unittest.TestCase):

    def identifier(self, content):
        return environment_id(environment_identity(content))

    def test_deterministic(self):
        content = project(['numpy'])
        self.assertEqual(
            self.identifier(content),
            self.identifier(content),
        )

    def test_identifier(self):
        self.assertRegex(
            self.identifier(project(['numpy'])),
            r'^[0-9a-f]{64}$',
        )

    def test_dependency_order(self):
        self.assertEqual(
            self.identifier(project(['numpy', 'pandas'])),
            self.identifier(project(['pandas', 'numpy'])),
        )

    def test_constraint_order(self):
        self.assertEqual(
            self.identifier(project(['numpy>=2,<3'])),
            self.identifier(project(['numpy<3,>=2'])),
        )

    def test_metadata_ignored(self):
        content = project(['numpy'])

        self.assertEqual(
            self.identifier(content),
            self.identifier(
                content.replace(b'0.1.0', b'0.2.0')
            ),
        )

    def test_dependency_change(self):
        self.assertNotEqual(
            self.identifier(project(['numpy>=2'])),
            self.identifier(project(['numpy>=3'])),
        )

    def test_python_requirement_change(self):
        self.assertNotEqual(
            self.identifier(project(['numpy'], '>=3.10')),
            self.identifier(project(['numpy'], '>=3.12')),
        )


class TestManagedEnvironment(unittest.TestCase):

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.state = Path(temporary.name).resolve()
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        self.content = project([])

    def test_provision_and_reuse_without_reinstalling(self):
        # A real venv with no external dependencies: no network or data needed.
        first = ensure_environment(self.state, self.content)
        root = Path(first['python']).parent.parent
        self.assertEqual(root, self.state / 'environments' /
                         environment_id(environment_identity(self.content)))
        self.assertEqual(json.loads((root / 'runtime.json').read_text()), first)
        files = [root / name for name in ('runtime.json', 'identity.json',
                                          'requirements.resolved.txt', 'pyvenv.cfg')]
        before = [(p.read_bytes(), p.stat().st_mtime_ns) for p in files]

        # A new job with the same dependencies must not provision again.
        with patch('hermine.orchestrator.runtime.dependencies.run_provisioning') as run:
            second = ensure_environment(self.state, self.content)
            run.assert_not_called()

        self.assertEqual(second, first)
        self.assertEqual([(p.read_bytes(), p.stat().st_mtime_ns) for p in files], before)

    def test_reuse_rejects_changed_venv_isolation(self):
        record = ensure_environment(self.state, self.content)
        root = Path(record['python']).parent.parent
        config = root / 'pyvenv.cfg'
        text = config.read_text()
        self.assertIn('include-system-site-packages = false', text)
        config.write_text(text.replace('include-system-site-packages = false',
                                       'include-system-site-packages = true'))
        with patch('hermine.orchestrator.runtime.dependencies.run_provisioning') as run:
            with self.assertRaises(PythonRuntimeError):
                ensure_environment(self.state, self.content)
            run.assert_not_called()
        self.assertEqual(json.loads((root / 'runtime.json').read_text()), record)


if __name__ == '__main__':
    unittest.main()
