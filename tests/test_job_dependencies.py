"""Job dependency testing."""

import json
import unittest

from hermine.orchestrator.runtime.dependencies import (
    DependencyError,
    project_dependencies,
    environment_identity,
    environment_id,
)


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


if __name__ == '__main__':
    unittest.main()
