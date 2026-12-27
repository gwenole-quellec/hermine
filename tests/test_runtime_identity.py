"""Runtime invariants, using temporary private state and no dependency downloads."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine.orchestrator.runtime.identity import (
    PythonRuntimeError, freeze_runtime, load_runtime, python_path,
    runtime_environment, verify_runtime,
)


class RuntimeIdentityTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        self.record = dict(version=1, python=sys.executable,
                           identity={'packages': [['example', '1.0', 'digest']]})

    def test_keep_executable_symlink(self):
        launcher = self.root / 'python'
        launcher.symlink_to(sys.executable)
        self.assertEqual(python_path(str(launcher)), launcher)
        with self.assertRaises(PythonRuntimeError):
            python_path('python')

    def test_freeze_is_immutable(self):
        self.assertEqual(freeze_runtime(self.root, self.record), self.record)
        self.assertEqual(load_runtime(self.root / 'runtime.json'), self.record)
        self.assertEqual(freeze_runtime(self.root, self.record), self.record)
        changed = dict(self.record, identity={'packages': []})
        with self.assertRaises(PythonRuntimeError):
            freeze_runtime(self.root, changed)
        self.assertEqual(load_runtime(self.root / 'runtime.json'), self.record)

    def test_verify_rejects_inventory_change(self):
        with patch('hermine.orchestrator.runtime.identity.identify', return_value=self.record):
            self.assertEqual(verify_runtime(self.record), self.record)
        changed = dict(self.record, identity={'packages': []})
        with patch('hermine.orchestrator.runtime.identity.identify', return_value=changed):
            with self.assertRaises(PythonRuntimeError):
                verify_runtime(self.record)

    def test_existing_execution_without_runtime_is_rejected(self):
        (self.root / 'execution.json').write_text('{}')
        with self.assertRaises(PythonRuntimeError):
            freeze_runtime(self.root, self.record)
        self.assertFalse((self.root / 'runtime.json').exists())

    def test_nonisolated_runtime_is_rejected(self):
        old = dict(self.record, isolated=False)
        with patch('hermine.orchestrator.runtime.identity.identify', return_value=self.record):
            with self.assertRaises(PythonRuntimeError):
                verify_runtime(old)

    def test_environment_discards_python_overrides(self):
        overrides = {key: '/untrusted' for key in ('PYTHONPATH', 'PYTHONHOME', 'PYTHONSTARTUP')}
        with patch.dict(os.environ, overrides):
            env = runtime_environment(sys.executable)
        for key in overrides:
            self.assertNotIn(key, env)
        self.assertEqual(env['PYTHONDONTWRITEBYTECODE'], '1')


if __name__ == '__main__':
    unittest.main()
