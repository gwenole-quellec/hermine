"""Install configuration tests: no live service manager or network access."""

import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hermine import configure as installer


class ConfigureTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.home = Path(temporary.name)
        self.config = self.home / '.config/hermine'
        self.config.mkdir(parents=True)
        self.unit_dir = self.home / '.config/systemd/user'
        self.enterContext(patch.object(Path, 'home', return_value=self.home))
        self.enterContext(patch.dict(os.environ, {'XDG_CONFIG_HOME': str(self.home / '.config')}))
        self.enterContext(patch.object(installer.os, 'geteuid', return_value=1000))
        self.enterContext(patch.object(installer.subprocess, 'run', return_value=
                                       subprocess.CompletedProcess([], 0, 'yes\n', '')))
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.write_config('webdav.json', {
            'url': 'https://example.org/dav/', 'login': 'example',
            'password': 'secret-test-password', 'report_root': 'jobs'
        })
        self.write_config('environment.json', {'MODELS_DIR': str(self.home / 'models')})

    def write_config(self, name, value):
        path = self.config / name
        path.write_text(json.dumps(value))
        path.chmod(0o600)
        return path

    def args(self, *options):
        return installer.parse_args(options)

    def test_intervals_and_removed_options(self):
        with contextlib.redirect_stderr(io.StringIO()):
            for options in (['--ubuntu'], ['--rhel'], ['--model-sync'], ['--enable-linger'], ['--poll-interval-s', 'nan'],
                            ['--report-interval-s', '0'], ['--diagnostics-interval-s', '-1'],
                            ['--diagnostics-interval-s', 'nan'], ['--diagnostics-interval-s', 'inf'],
                            ['--model-interval-s', '0'],
                            ['--model-interval-s', '-1'], ['--model-interval-s', 'nan'],
                            ['--model-interval-s', '1.5']):
                with self.assertRaises(SystemExit):
                    self.args(*options)
        self.assertEqual(self.args().report_interval_s, 900)
        self.assertEqual(self.args().diagnostics_interval_s, 3600)
        self.assertEqual(self.args().model_interval_s, 3600)
        self.assertTrue(self.args().enable_linger)
        self.assertFalse(self.args('--no-linger').enable_linger)

    def test_diagnostics_interval_passed_to_service(self):
        args = self.args('--poll-interval-s', '600', '--report-interval-s', '120',
                         '--diagnostics-interval-s', '300')
        unit = installer.render_units(args)[installer.ORCHESTRATOR]
        self.assertIn('"--poll-interval-s" "600.0"', unit)
        self.assertIn('"--report-interval-s" "120.0"', unit)
        self.assertIn('"--diagnostics-interval-s" "300.0"', unit)

    def test_model_timer_intervals(self):
        default = installer.render_units(self.args('--with-models'))[installer.MODEL_TIMER]
        template = installer.ROOT / 'models' / (installer.MODEL_TIMER + '.example')
        self.assertEqual(default, template.read_text())
        self.assertIn('OnCalendar=hourly', default)
        self.assertIn('Persistent=true', default)
        for interval in (120, 450):
            with self.subTest(interval=interval):
                args = self.args('--with-models', '--model-interval-s', str(interval))
                self.assertEqual(args.model_interval_s, interval)
                timer = installer.render_units(args)[installer.MODEL_TIMER]
                self.assertIn(f'OnActiveSec={interval}s\n', timer)
                self.assertIn(f'OnUnitInactiveSec={interval}s\n', timer)
                self.assertIn('AccuracySec=1s\n', timer)
                self.assertNotIn('OnCalendar=', timer)
                self.assertNotIn('Persistent=', timer)
                self.assertIn('Unit=' + installer.MODEL_SERVICE, timer)
        self.assertNotIn(installer.MODEL_TIMER, installer.render_units(self.args('--model-interval-s', '120')))

    def test_install_custom_model_timer(self):
        args = self.args('--with-models', '--model-interval-s', '120', '--start')
        with patch.object(installer, 'invoke', return_value=0), \
                patch.object(installer, 'require_inactive'):
            self.assertEqual(installer.configure(args), 0)
            timer_path = self.unit_dir / installer.MODEL_TIMER
            self.assertEqual(timer_path.read_text(), installer.render_units(args)[installer.MODEL_TIMER])
            self.assertIn('OnUnitInactiveSec=120s', timer_path.read_text())

    def test_dry_run_is_read_only(self):
        out = io.StringIO()
        with patch.object(installer, 'invoke', side_effect=AssertionError), \
                patch.object(installer.subprocess, 'run', side_effect=AssertionError), \
                patch.object(installer, 'validate_configuration', side_effect=AssertionError), \
                patch.object(installer, 'write_text_atomic', side_effect=AssertionError), \
                contextlib.redirect_stdout(out):
            self.assertEqual(installer.configure(self.args('--sudo', '--with-models', '--dry-run')), 0)
        self.assertIn(installer.ORCHESTRATOR, out.getvalue())
        self.assertIn(installer.MODEL_TIMER, out.getvalue())
        self.assertNotIn('secret-test-password', out.getvalue())
        self.assertIn('User-bus fallback if required: sudo systemctl', out.getvalue())
        self.assertIn('Lingering fallback if required: sudo loginctl', out.getvalue())
        self.assertIn('If lingering is not enabled: loginctl enable-linger', out.getvalue())
        self.assertFalse(self.unit_dir.exists())

    def test_direct_and_authorized_fallback(self):
        with patch.object(installer, 'invoke', return_value=0) as call:
            self.assertEqual(installer.user_manager(self.args('--sudo'), 'user'),
                             ['systemctl', '--user'])
            self.assertEqual(call.call_count, 1)
        with patch.object(installer, 'invoke', side_effect=[1, 0]) as call:
            result = installer.user_manager(self.args('--sudo'), 'user')
            self.assertEqual(result, ['sudo', 'systemctl', '--user', '--machine=user@.host'])
            self.assertEqual(call.call_count, 2)
        with patch.object(installer, 'invoke', return_value=1) as call:
            with self.assertRaises(RuntimeError):
                installer.user_manager(self.args(), 'user')
            self.assertEqual(call.call_count, 1)
        with patch.object(installer, 'invoke', return_value=1) as call:
            with self.assertRaises(RuntimeError):
                installer.user_manager(self.args('--sudo'), 'user')
            self.assertEqual(call.call_count, 2)

    def test_lingering_already_enabled(self):
        with patch.object(installer, 'invoke', side_effect=AssertionError):
            installer.enable_linger(self.args('--sudo'), 'user')
        installer.subprocess.run.assert_called_once_with(
            ['loginctl', 'show-user', 'user', '--property=Linger', '--value'],
            text=True, capture_output=True)

    def test_lingering_fallback(self):
        command = ['loginctl', 'enable-linger', 'user']
        with patch.object(installer.subprocess, 'run', return_value=
                          subprocess.CompletedProcess([], 0, 'no\n', '')):
            with patch.object(installer, 'invoke', return_value=0) as call:
                installer.enable_linger(self.args('--sudo'), 'user')
                call.assert_called_once_with(command, check=False)
            with patch.object(installer, 'invoke', side_effect=[1, 0]) as call:
                installer.enable_linger(self.args('--sudo'), 'user')
                call.assert_any_call(command, check=False)
                call.assert_any_call(['sudo', *command])
                self.assertEqual(call.call_count, 2)
            with patch.object(installer, 'invoke', return_value=1) as call:
                with self.assertRaises(RuntimeError):
                    installer.enable_linger(self.args(), 'user')
                call.assert_called_once_with(command, check=False)

    def test_lingering_check_failure_still_attempts_enable(self):
        with patch.object(installer.subprocess, 'run', return_value=
                          subprocess.CompletedProcess([], 1, '', 'not logged in')), \
                patch.object(installer, 'invoke', return_value=0) as call:
            installer.enable_linger(self.args(), 'user')
            call.assert_called_once_with(['loginctl', 'enable-linger', 'user'], check=False)

    def test_lingering_default_and_opt_out(self):
        with patch.object(installer, 'invoke', return_value=0), \
                patch.object(installer, 'require_inactive'), \
                patch.object(installer, 'enable_linger') as linger:
            self.assertEqual(installer.configure(self.args('--start')), 0)
            linger.assert_called_once()
            linger.reset_mock()
            self.assertEqual(installer.configure(self.args('--no-linger', '--start')), 0)
            linger.assert_not_called()
        out = io.StringIO()
        with contextlib.redirect_stdout(out), \
                patch.object(installer, 'invoke', side_effect=AssertionError), \
                patch.object(installer.subprocess, 'run', side_effect=AssertionError):
            self.assertEqual(installer.configure(self.args('--no-linger', '--sudo', '--dry-run')), 0)
        self.assertNotIn('loginctl', out.getvalue())

    def test_lingering_failure_does_not_install_units(self):
        with patch.object(installer, 'enable_linger', side_effect=RuntimeError), \
                patch.object(installer, 'user_manager', side_effect=AssertionError):
            with self.assertRaises(RuntimeError):
                installer.configure(self.args('--start'))
        self.assertFalse(self.unit_dir.exists())

    def test_models_are_opt_in(self):
        (self.config / 'environment.json').unlink()
        args = self.args('--start')
        self.assertFalse(args.with_models)
        self.assertEqual(set(installer.render_units(args)), {installer.ORCHESTRATOR})
        with patch.object(installer, 'invoke', return_value=0) as call, \
                patch.object(installer, 'require_inactive') as inactive:
            self.assertEqual(installer.configure(args), 0)
            self.assertTrue((self.unit_dir / installer.ORCHESTRATOR).is_file())
            self.assertFalse((self.unit_dir / installer.MODEL_SERVICE).exists())
            self.assertFalse((self.unit_dir / installer.MODEL_TIMER).exists())
            call.assert_any_call(['systemctl', '--user', 'enable', '--now', installer.ORCHESTRATOR])
            inactive.assert_called_once_with(['systemctl', '--user'], installer.ORCHESTRATOR)
            for invocation in call.call_args_list:
                self.assertNotIn(installer.MODEL_SERVICE, invocation.args[0])
                self.assertNotIn(installer.MODEL_TIMER, invocation.args[0])

    def test_install_and_repeat(self):
        self.write_config('repositories.json', {})
        args = self.args('--with-models', '--start')
        with patch.object(installer, 'invoke', return_value=0) as call, \
                patch.object(installer, 'require_inactive') as inactive:
            self.assertEqual(installer.configure(args), 0)
            for name in (installer.ORCHESTRATOR, installer.MODEL_SERVICE, installer.MODEL_TIMER):
                self.assertTrue((self.unit_dir / name).is_file())
            text = (self.unit_dir / installer.ORCHESTRATOR).read_text()
            self.assertIn('repositories.json', text)
            self.assertIn('environment.json', text)
            self.assertNotIn('secret-test-password', text)
            call.assert_any_call(['systemctl', '--user', 'enable', '--now',
                                  installer.ORCHESTRATOR, installer.MODEL_TIMER])
            self.assertEqual(inactive.call_count, 3)
            inactive.reset_mock()
            with patch.object(installer, 'write_text_atomic', side_effect=AssertionError):
                self.assertEqual(installer.configure(args), 0)
            inactive.assert_not_called()

    def test_replace_only_inactive_units(self):
        self.unit_dir.mkdir(parents=True)
        path = self.unit_dir / installer.ORCHESTRATOR
        path.write_text('old')
        with patch.object(installer, 'invoke', side_effect=AssertionError):
            with self.assertRaises(ValueError):
                installer.configure(self.args())
        with patch.object(installer, 'invoke', return_value=0), \
                patch.object(installer, 'require_inactive', side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                installer.configure(self.args('--replace'))
        self.assertEqual(path.read_text(), 'old')

    def test_active_timer_protects_model_service(self):
        args = self.args('--with-models', '--replace')
        self.unit_dir.mkdir(parents=True)
        for name, content in installer.render_units(args).items():
            (self.unit_dir / name).write_text(content)
        service = self.unit_dir / installer.MODEL_SERVICE
        service.write_text('old')
        with patch.object(installer, 'invoke', return_value=0), \
                patch.object(installer, 'require_inactive', side_effect=RuntimeError) as inactive:
            with self.assertRaises(RuntimeError):
                installer.configure(args)
            inactive.assert_called_once_with(['systemctl', '--user'], installer.MODEL_TIMER)
        self.assertEqual(service.read_text(), 'old')

    def test_inactive_check_rejects_transitional_and_unknown_errors(self):
        for status, code in [('inactive', 3), ('failed', 3), ('unknown', 4),
                             ('active', 0), ('activating', 3), ('deactivating', 3), ('', 1)]:
            with self.subTest(status=status), patch.object(installer.subprocess, 'run', return_value=
                    subprocess.CompletedProcess([], code, status + '\n', '')):
                if status in ('inactive', 'failed', 'unknown'):
                    installer.require_inactive(['systemctl', '--user'], installer.ORCHESTRATOR)
                else:
                    with self.assertRaises(RuntimeError):
                        installer.require_inactive(['systemctl', '--user'], installer.ORCHESTRATOR)

    def test_symlink_not_replaced(self):
        self.unit_dir.mkdir(parents=True)
        target = self.home / 'target'
        target.write_text('untouched')
        (self.unit_dir / installer.ORCHESTRATOR).symlink_to(target)
        with patch.object(installer, 'invoke', side_effect=AssertionError):
            with self.assertRaises(ValueError):
                installer.configure(self.args('--replace'))
        self.assertEqual(target.read_text(), 'untouched')

    def test_missing_model_dir_and_unsafe_remote_root(self):
        with self.assertRaises(ValueError):
            installer.validate_configuration(self.args('--with-models', '--remote-model-root', '../models'))
        self.write_config('environment.json', {})
        with self.assertRaises(ValueError):
            installer.validate_configuration(self.args('--with-models'))

    def test_literal_systemd_arguments(self):
        self.assertEqual(installer.command_line(['a b', 'a%b', 'a$b', 'a"b', 'a\\b']),
                         r'"a b" "a%%b" "a$$b" "a\"b" "a\\b"')
        with self.assertRaises(ValueError):
            installer.command_line(['a\nb'])
        python = str(self.home / 'my venv/bin/python')
        with patch.object(installer.sys, 'executable', python):
            self.assertIn('ExecStart="' + python + '"', installer.render_units(self.args())[installer.ORCHESTRATOR])


if __name__ == '__main__':
    unittest.main()
