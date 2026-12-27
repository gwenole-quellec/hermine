"""Application-neutral configuration and local deletion protection."""

import unittest
from pathlib import Path
from unittest.mock import patch

from hermine.orchestrator.jobs.removal import JobRemoval
import test_orchestrator_remove as fixtures


class GenericConfigurationTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.RemovalTests('test_two_phase_and_permanent_tombstone')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.f = fixture

    def test_artifact_root_is_not_a_protected_input(self):
        f = self.f
        removal = JobRemoval(f.state, {'ARTIFACTS_DIR': str(f.artifacts), 'WORKERS': '4'}, [])
        self.assertEqual(removal.process('old', None)['status'], 'ready')
        self.assertTrue(f.output.exists())

    def test_arbitrary_input_path_inside_candidate_blocks_removal(self):
        f = self.f
        for key in ('INPUT_DIR', 'INPUT_FILE', 'ANALYSIS_CACHE'):
            with self.subTest(key=key):
                removal = JobRemoval(f.state, {'ARTIFACTS_DIR': str(f.artifacts), key: str(f.output)}, [])
                self.assertEqual(removal.process('old', None)['status'], 'blocked')
                self.assertTrue(f.output.exists())

    def test_symlink_input_protects_real_path(self):
        f = self.f
        link = f.base / 'input'
        link.symlink_to(f.root, target_is_directory=True)
        removal = JobRemoval(f.state, {'ARTIFACTS_DIR': str(f.artifacts), 'INPUT_DIR': str(link)}, [])
        self.assertEqual(removal.process('old', None)['status'], 'blocked')
        self.assertTrue(f.output.exists())

    def test_default_webdav_configuration(self):
        from hermine.orchestrator.__main__ import main
        with patch('sys.argv', ['orchestrator']), \
                patch('hermine.orchestrator.__main__.signal.signal'), \
                patch('hermine.orchestrator.service.Service') as service:
            self.assertEqual(main(), 0)
        args = service.call_args.args[0]
        self.assertEqual(args.config, Path.home() / '.config/hermine/webdav.json')


if __name__ == '__main__':
    unittest.main()
