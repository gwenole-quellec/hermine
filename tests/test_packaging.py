"""Checks that the controller is installable and independent of a Git checkout."""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import unittest
from importlib import metadata, resources
from pathlib import Path

from hermine import configure
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.runtime.repositories import RepositoryRegistry, UnapprovedRef


class PackagingTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_standalone_registry(self):
        registry = RepositoryRegistry(self.root / 'state')
        self.assertEqual(registry.targets, {})
        with self.assertRaises(UnapprovedRef):
            registry.select({'repository': 'application'})

    def test_installer_without_checkout(self):
        args = configure.parse_args(['--dry-run', '--with-models'])
        units = configure.render_units(args)
        self.assertNotIn('"--repo"', units[configure.ORCHESTRATOR])
        self.assertIn('"hermine.orchestrator"', units[configure.ORCHESTRATOR])
        self.assertIn('"hermine.models"', units[configure.MODEL_SERVICE])

    def test_no_checkout_option(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            configure.parse_args(['--dry-run', '--repo', str(self.root)])

    def test_entry_points_from_unrelated_directory(self):
        env = dict(os.environ)
        for key in ('PYTHONPATH', 'PYTHONHOME'):
            env.pop(key, None)
        for module in ('configure', 'orchestrator', 'models', 'diagnostics'):
            with self.subTest(module=module):
                result = subprocess.run([sys.executable, '-m', 'hermine.' + module, '--help'],
                                        cwd=self.root, env=env, capture_output=True,
                                        text=True, timeout=15)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        entries = metadata.distribution('hermine').entry_points
        self.assertEqual({ep.name for ep in entries if ep.group == 'console_scripts'}, {
            'hermine-configure', 'hermine-orchestrator', 'hermine-models', 'hermine-diagnostics',
        })

    def test_templates_and_references_are_installed(self):
        for package, files in (
            ('orchestrator', ('README.md', configure.ORCHESTRATOR + '.example')),
            ('models', ('README.md', configure.MODEL_SERVICE + '.example',
                        configure.MODEL_TIMER + '.example')),
        ):
            for name in files:
                with self.subTest(package=package, name=name):
                    self.assertTrue(resources.files('hermine.' + package).joinpath(name).is_file())
        self.assertEqual(configure.ROOT, CONTROLLER)


if __name__ == '__main__':
    unittest.main()
