"""Model synchronization package integration checks, without network access."""

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine import configure
from hermine.models import __main__ as cli
from hermine.models.synchronize import ModelSync, synchronize_and_report


ROOT = configure.ROOT
CONFIG = {
    'url': 'https://example.org/dav/',
    'username': 'example',
    'password': 'test-only',
    'report_root': 'jobs'
}


class ModelPackageTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.destination = self.root / 'weights'
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))

    def test_module_entry_point(self):
        result = subprocess.run([sys.executable, '-m', 'hermine.models', '--help'],
                                cwd=ROOT, capture_output=True, text=True, check=True)
        for option in ('--dry-run', '--remote-root', '--config', '--environment', '--state-dir'):
            self.assertIn(option, result.stdout)
        self.assertFalse((ROOT / 'sync_models.py').exists())

    def test_cli_dispatch(self):
        environment = self.root / 'environment.json'
        environment.write_text(json.dumps({'MODELS_DIR': str(self.destination)}))
        environment.chmod(0o600)
        options = [str(ROOT / 'models'), '--environment', str(environment),
                   '--remote-root', 'weights', '--state-dir', str(self.root / 'state')]
        with patch.object(cli.os, 'umask'), \
                patch.object(cli, 'load_webdav_config', return_value=CONFIG), \
                patch.object(cli, 'ModelSync') as sync, \
                patch.object(cli, 'synchronize_and_report', return_value=0) as report:
            sync.return_value.run.return_value = 0
            with patch.object(sys, 'argv', [*options, '--dry-run']):
                self.assertEqual(cli.main(), 0)
            sync.assert_called_once_with(CONFIG, 'weights', self.destination, dry_run=True)
            sync.return_value.run.assert_called_once()
            report.assert_not_called()
            sync.reset_mock()
            with patch.object(sys, 'argv', options):
                self.assertEqual(cli.main(), 0)
            sync.assert_called_once_with(CONFIG, 'weights', self.destination, dry_run=False)
            report.assert_called_once_with(sync.return_value, CONFIG, 'weights',
                                           self.root / 'state/state.json')

    def test_dry_run_and_download(self):
        data = b'weight content'
        rows = [('model.pt', False, len(data), '"test-etag"')]
        target = self.destination / 'model.pt'
        sync = ModelSync(CONFIG, 'weights', self.destination, dry_run=True)
        with patch.object(sync, 'list_directory', return_value=rows), \
                patch.object(sync, 'request', side_effect=AssertionError):
            self.assertEqual(sync.run(), 0)
        self.assertEqual(sync.counts['planned'], 1)
        self.assertFalse(self.destination.exists())

        response = io.BytesIO(data)
        response.status = 200
        response.headers = {'ETag': '"test-etag"'}
        sync = ModelSync(CONFIG, 'weights', self.destination)
        with patch.object(sync, 'list_directory', return_value=rows), \
                patch.object(sync, 'request', return_value=response):
            self.assertEqual(sync.run(), 0)
        self.assertEqual(target.read_bytes(), data)
        self.assertEqual(sync.counts['downloaded'], 1)
        with patch.object(sync, 'list_directory', return_value=rows), \
                patch.object(sync, 'request', side_effect=AssertionError):
            self.assertEqual(sync.run(), 0)
        self.assertEqual(target.read_bytes(), data)
        self.assertEqual(sync.counts['existing'], 1)

    def test_existing_different_size_is_not_overwritten(self):
        self.destination.mkdir()
        target = self.destination / 'model.pt'
        target.write_bytes(b'old')
        sync = ModelSync(CONFIG, 'weights', self.destination)
        with patch.object(sync, 'request', side_effect=AssertionError):
            sync.download(sync.base + 'model.pt', target, 8, '"etag"')
        self.assertEqual(target.read_bytes(), b'old')
        self.assertEqual(sync.warnings[0]['reason'], 'size_mismatch')

    def test_weak_etag_is_rejected(self):
        sync = ModelSync(CONFIG, 'weights', self.destination)
        with patch.object(sync, 'request', side_effect=AssertionError):
            for etag in (None, '', 'W/"weak"', 'unquoted', '"' + 'x' * 1024 + '"'):
                with self.subTest(etag=etag), self.assertRaises(ValueError):
                    sync.download(sync.base + 'model.pt', self.destination / 'model.pt', 8, etag)
        self.assertFalse(self.destination.exists())

    def test_failed_downloads_leave_no_partial_file(self):
        sync = ModelSync(CONFIG, 'weights', self.destination)
        target = self.destination / 'model.pt'
        for data, etag in ((b'abc', '"changed"'), (b'ab', '"etag"'),
                           (b'abcd', '"etag"')):
            with self.subTest(data=data, etag=etag):
                response = io.BytesIO(data)
                response.status = 200
                response.headers = {'ETag': etag}
                with patch.object(sync, 'request', return_value=response):
                    with self.assertRaises(ValueError):
                        sync.download(sync.base + 'model.pt', target, 3, '"etag"')
                self.assertEqual(list(self.destination.iterdir()), [])

    def test_concurrent_file_creation_preserves_existing_file(self):
        sync = ModelSync(CONFIG, 'weights', self.destination)
        target = self.destination / 'model.pt'
        response = io.BytesIO(b'new')
        response.status = 200
        response.headers = {'ETag': '"etag"'}
        def competing_writer(source, destination):
            destination.write_bytes(b'other writer')
            raise FileExistsError
        with patch.object(sync, 'request', return_value=response), \
                patch('hermine.models.synchronize.os.link', side_effect=competing_writer):
            sync.download(sync.base + 'model.pt', target, 3, '"etag"')
        self.assertEqual(target.read_bytes(), b'other writer')
        self.assertEqual(list(self.destination.iterdir()), [target])
        self.assertEqual(sync.counts['existing'], 1)

    def test_symlink_destination_is_rejected(self):
        self.destination.mkdir()
        outside = self.root / 'outside'
        outside.write_bytes(b'keep')
        target = self.destination / 'model.pt'
        target.symlink_to(outside)
        sync = ModelSync(CONFIG, 'weights', self.destination)
        with patch.object(sync, 'request', side_effect=AssertionError):
            with self.assertRaises(ValueError):
                sync.download(sync.base + 'model.pt', target, 3, '"etag"')
        self.assertEqual(outside.read_bytes(), b'keep')

    def test_report_and_state_preserved(self):
        sync = ModelSync(CONFIG, 'weights', self.destination)
        state = self.root / 'state/state.json'
        with patch.object(sync, 'list_directory', return_value=[]), \
                patch('hermine.models.synchronize.publish_status') as publish:
            self.assertEqual(synchronize_and_report(sync, CONFIG, 'weights', state), 0)
        report = publish.call_args.args[2]
        self.assertEqual(report['status'], 'success')
        self.assertEqual(report['available_files'], [])
        self.assertEqual(json.loads(state.read_text())['last_successful_sync'],
                         report['last_successful_sync'])

    def test_installer_and_templates(self):
        args = configure.parse_args(['--with-models', '--dry-run'])
        units = configure.render_units(args)
        expected = configure.command_line([configure.absolute(sys.executable), '-u', '-m', 'hermine.models'])
        self.assertIn('ExecStart=' + expected, units[configure.MODEL_SERVICE])
        self.assertIn('Unit=' + configure.MODEL_SERVICE, units[configure.MODEL_TIMER])
        self.assertIn('OnCalendar=hourly', units[configure.MODEL_TIMER])
        self.assertTrue((ROOT / 'models' / (configure.MODEL_SERVICE + '.example')).is_file())
        self.assertFalse((ROOT / 'orchestrator' / (configure.MODEL_SERVICE + '.example')).exists())


if __name__ == '__main__':
    unittest.main()
