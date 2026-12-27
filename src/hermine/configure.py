#!/usr/bin/env python3

"""Install the orchestrator and optional model synchronization as user services."""

import argparse
import math
import os
import pwd
import shlex
import stat
import subprocess
import sys
from pathlib import Path

from hermine.common.state import write_text_atomic
from hermine.common.webdav import _remote_folder, load_webdav_config
from hermine.orchestrator.jobs.environment import load_environment
from hermine.orchestrator.jobs.inbox import MAX_JSON_BYTES, json_object
from hermine.orchestrator.jobs.queue import read_private
from hermine.orchestrator.runtime.repositories import overlaps


ROOT = Path(__file__).resolve().parent
ORCHESTRATOR = 'hermine-orchestrator.service'
MODEL_SERVICE = 'hermine-model-sync.service'
MODEL_TIMER = 'hermine-model-sync.timer'
DEFAULT_MODEL_INTERVAL_S = 3600


def positive(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError('Expected a positive finite interval')
    return value


def absolute(path):
    return Path(path).expanduser().absolute()


def parse_args(argv=None):
    home = Path.home()
    config_dir = home / '.config/hermine'
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--config', type=Path, default=config_dir / 'webdav.json')
    parser.add_argument('--environment', type=Path, help='Default: environment.json when present')
    parser.add_argument('--repositories', type=Path, help='Default: repositories.json when present')
    parser.add_argument('--state-dir', type=Path, default=home / '.local/state/hermine')
    parser.add_argument('--poll-interval-s', type=positive, default=3600.)
    parser.add_argument('--report-interval-s', type=positive, default=900.)
    parser.add_argument('--diagnostics-interval-s', type=positive, default=3600.,
                        help='Server diagnostics publication interval in seconds (default: 3600)')
    parser.add_argument('--with-models', action='store_true',
                        help='Install the optional model synchronization service and timer (off by default)')
    parser.add_argument('--remote-model-root', default='models', help='WebDAV model folder')
    parser.add_argument('--model-interval-s', type=int, default=DEFAULT_MODEL_INTERVAL_S,
                        help='Model synchronization interval in seconds (default: 3600, hourly calendar timer; '
                             'custom intervals are measured after completion of each synchronization)')
    parser.add_argument('--model-sync-state-dir', type=Path, default=home / '.local/state/hermine-model-sync')
    parser.add_argument('--no-linger', dest='enable_linger', action='store_false',
                        help='Do not enable lingering (enabled by default; existing setting is left unchanged)')
    parser.add_argument('--sudo', action='store_true', help='Allow authorized sudo if direct lingering or user-bus access fails')
    parser.add_argument('--replace', action='store_true', help='Replace different existing inactive unit files')
    parser.add_argument('--start', action='store_true', help='Start enabled units immediately')
    parser.add_argument('--dry-run', action='store_true', help='Preview units without writing files or calling systemd')
    args = parser.parse_args(argv)
    if args.model_interval_s <= 0:
        parser.error('--model-interval-s must be a positive integer')
    for key in ('environment', 'repositories'):
        default = config_dir / (key + '.json')
        if getattr(args, key) is None and (default.exists() or default.is_symlink()):
            setattr(args, key, default)
    for key in ('config', 'environment', 'repositories', 'state_dir', 'model_sync_state_dir'):
        value = getattr(args, key)
        if value is not None:
            setattr(args, key, absolute(value))
    if args.with_models and args.environment is None:
        # Show the expected environment path in dry-run output too.
        args.environment = config_dir / 'environment.json'
    return args


def unit_value(value):
    value = str(value)
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError('Control characters are not allowed in unit values')
    return value.replace('%', '%%')


def command_line(argv):
    # systemd parses ExecStart itself, not through a shell. Escape specifiers,
    # variable expansion, backslashes and quotes in each literal argument.
    return ' '.join('"' + unit_value(arg).replace('\\', '\\\\').replace('"', '\\"').replace('$', '$$') + '"'
                    for arg in argv)


def render_service(template, argv):
    template = template.read_text(encoding='utf-8')
    substitutions = {'WorkingDirectory': unit_value(ROOT), 'ExecStart': command_line(argv)}
    lines = []
    for line in template.splitlines():
        key = line.partition('=')[0]
        if key in substitutions:
            line = key + '=' + substitutions.pop(key)
        lines.append(line)
    if substitutions:
        raise ValueError('Incomplete service template')
    return '\n'.join(lines) + '\n'


def render_model_timer(interval):
    template = (ROOT / 'models' / (MODEL_TIMER + '.example')).read_text(encoding='utf-8')
    if interval == DEFAULT_MODEL_INTERVAL_S:
        return template
    # Custom schedules wait for the service to finish before starting a new interval.
    # Persistent= is meaningful only for calendar timers.
    schedule = 'OnCalendar=hourly\nPersistent=true\n'
    if schedule not in template:
        raise ValueError('Incomplete model timer template')
    return template.replace(schedule, f'OnActiveSec={interval}s\n'
                                      f'OnUnitInactiveSec={interval}s\n'
                                      'AccuracySec=1s\n', 1)


def render_units(args):
    # Do NOT resolve sys.executable: a venv's executable can be a symlink.
    python = absolute(sys.executable)
    cmd = [python, '-u', '-m', 'hermine.orchestrator', '--state-dir', args.state_dir,
           '--config', args.config, '--poll-interval-s', str(args.poll_interval_s),
           '--report-interval-s', str(args.report_interval_s),
           '--diagnostics-interval-s', str(args.diagnostics_interval_s)]
    for name in ('environment', 'repositories'):
        path = getattr(args, name)
        if path is not None:
            cmd.extend(('--' + name, path))
    units = {ORCHESTRATOR: render_service(ROOT / 'orchestrator' / (ORCHESTRATOR + '.example'), cmd)}
    if args.with_models:
        sync = [python, '-u', '-m', 'hermine.models', '--config', args.config, '--environment', args.environment,
                '--remote-root', args.remote_model_root, '--state-dir', args.model_sync_state_dir]
        units[MODEL_SERVICE] = render_service(ROOT / 'models' / (MODEL_SERVICE + '.example'), sync)
        units[MODEL_TIMER] = render_model_timer(args.model_interval_s)
    return units


def validate_configuration(args):
    protected = [ROOT]
    if any(overlaps(path, args.state_dir.resolve()) for path in protected):
        raise ValueError('The orchestrator state directory must be outside the package')
    config = load_webdav_config(args.config)
    environment = load_environment(args.environment)
    if args.repositories is not None:
        # Validate readability and private JSON. The controller checks repo policy.
        json_object(read_private(args.repositories, MAX_JSON_BYTES))
    if args.with_models:
        if not environment.get('MODELS_DIR') or not Path(environment['MODELS_DIR']).is_absolute():
            raise ValueError('Model sync requires an absolute MODELS_DIR in environment.json')
        _remote_folder(config['url'], args.remote_model_root)
        if (any(overlaps(path, args.model_sync_state_dir.resolve()) for path in protected)
                or overlaps(args.state_dir.resolve(), args.model_sync_state_dir.resolve())):
            raise ValueError('Model sync state must be separate from the package and orchestrator state')


def invoke(argv, *, check=True, quiet=False):
    return subprocess.run(argv, check=check, stdout=subprocess.DEVNULL if quiet else None,
                          stderr=subprocess.DEVNULL if quiet else None).returncode


def user_manager(args, username):
    direct = ['systemctl', '--user']
    if invoke([*direct, 'show-environment'], check=False, quiet=True) == 0:
        return direct
    if args.sudo:
        fallback = ['sudo', 'systemctl', '--user', f'--machine={username}@.host']
        # Do not log the environment (it may contain private values).
        if invoke([*fallback, 'show-environment'], check=False, quiet=True) == 0:
            return fallback
    raise RuntimeError('Cannot reach systemd user manager; check login/lingering or use --sudo if authorized')


def enable_linger(args, username):
    status = subprocess.run(['loginctl', 'show-user', username, '--property=Linger', '--value'],
                            text=True, capture_output=True)
    if status.returncode == 0 and status.stdout.strip() == 'yes':
        return
    command = ['loginctl', 'enable-linger', username]
    if invoke(command, check=False) == 0:
        return
    if args.sudo:
        invoke(['sudo', *command])
        return
    raise RuntimeError('Cannot enable lingering; use --sudo if authorized or --no-linger for session-bound operation')


def require_inactive(manager, name):
    result = subprocess.run([*manager, 'is-active', name], text=True, capture_output=True)
    if result.returncode not in (3, 4) or result.stdout.strip() not in ('inactive', 'failed', 'unknown'):
        raise RuntimeError(f'Unit must be inactive before installation: {name}')


def changed_units(directory, units, replace):
    changes = {}
    for name, content in units.items():
        path = directory / name
        if path.exists() or path.is_symlink():
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
                raise ValueError(f'Not an owned regular unit file: {path}')
            if path.read_text(encoding='utf-8') == content:
                continue
            if not replace:
                raise ValueError(f'Unit differs: {path}; inspect it and use --replace after stopping the unit')
        changes[name] = content
    return changes


def configure(args):
    units = render_units(args)
    unit_dir = absolute(os.environ.get('XDG_CONFIG_HOME') or Path.home() / '.config') / 'systemd/user'
    enabled = [ORCHESTRATOR] + ([MODEL_TIMER] if args.with_models else [])
    enable = ['enable', *(['--now'] if args.start else []), *enabled]
    username = pwd.getpwuid(os.getuid()).pw_name
    linger = ['loginctl', 'enable-linger', username]
    if args.dry_run:
        for name, content in units.items():
            print(f'--- {unit_dir / name} ---\n{content}', end='')
        if args.enable_linger:
            print(shlex.join(['loginctl', 'show-user', username, '--property=Linger', '--value']))
            print('If lingering is not enabled: ' + shlex.join(linger))
        for command in (['systemctl', '--user', 'daemon-reload'], ['systemctl', '--user', *enable]):
            print(shlex.join(command))
        if args.sudo:
            print('User-bus fallback if required: sudo systemctl --user --machine=' + username + '@.host')
            if args.enable_linger:
                print('Lingering fallback if required: ' + shlex.join(['sudo', *linger]))
        return 0
    if os.geteuid() == 0:
        raise ValueError('Run hermine-configure as the dedicated service user, not as root')
    validate_configuration(args)
    changes = changed_units(unit_dir, units, args.replace)
    if args.enable_linger:
        enable_linger(args, username)
    manager = user_manager(args, username)
    # A running timer could start the model service during its replacement.
    # Check it first, even if its own contents have not changed.
    guarded = set(changes)
    if MODEL_SERVICE in guarded:
        guarded.add(MODEL_TIMER)
    for name in (MODEL_TIMER, MODEL_SERVICE, ORCHESTRATOR):
        if name in guarded:
            require_inactive(manager, name)
    if changes:
        unit_dir.mkdir(parents=True, exist_ok=True)
        for name, content in changes.items():
            write_text_atomic(unit_dir / name, content)
            print(f'Installed {unit_dir / name}')
    invoke([*manager, 'daemon-reload'])
    invoke([*manager, *enable])
    print('Services enabled' + (' and started' if args.start else '; use --start to launch them now'))
    return 0


def main(argv=None):
    os.umask(0o077)
    args = parse_args(argv)
    try:
        return configure(args)
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f'Configuration failed: {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
