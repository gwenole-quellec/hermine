"""Run the HERMINE orchestrator: inbox, sequential jobs and publication."""

import argparse
import math
import os
import signal
import sys
from pathlib import Path

from hermine.common.state import StateError, TaskLockedError
from hermine.orchestrator.campaigns.supervisor import attempt_worker, run_campaign
from hermine.orchestrator.jobs.execution import execute, worker
from hermine.orchestrator.jobs.results import DEFAULT_MAX_RESULTS_BYTES, valid_limit
from hermine.orchestrator.resources import (DEFAULT_DISK_MAX_USED_PERCENT, DEFAULT_DISK_MIN_FREE_GIB,
                                    valid_disk_limits)
from hermine.orchestrator.runtime.identity import load_runtime
from hermine.orchestrator.runtime.repositories import VersionError


def main():
    # Private process entry points. Only the service CLI is public.
    argv = sys.argv[1:]
    if len(argv) == 3:
        action, path, value = argv
        if action == '_worker':
            return worker(Path(path), int(value))
        if action == '_attempt':
            return attempt_worker(Path(path), int(value))
    if len(argv) == 6 and argv[0] == '_campaign':
        return run_campaign(Path(argv[1]), Path(argv[2]), Path(argv[3]), argv[4],
                            load_runtime(Path(argv[5])))
    executor = bool(argv and argv[0] == '_execute')
    if executor:
        argv = argv[1:]
    parser = argparse.ArgumentParser(prog="python -m hermine.orchestrator", description=__doc__, allow_abbrev=False)
    parser.add_argument('--repositories', type=Path, help='Private registry of approved scientific repositories')
    parser.add_argument('--state-dir', type=Path, default=Path.home()/'.local/state/hermine')
    parser.add_argument('--config', type=Path, default=Path.home()/'.config/hermine/webdav.json')
    parser.add_argument('--environment', type=Path)
    for name, default in [('poll-interval-s', 3600.), ('report-interval-s', 60.),
                          ('diagnostics-interval-s', 3600.),
                          ('check-interval-s', 5.), ('retry-interval-s', 60.),
                          ('timeout-s', 20.), ('git-timeout-s', 120.)]:
        parser.add_argument('--'+name, type=float, default=default)
    parser.add_argument('--max-results-bytes', type=int, default=DEFAULT_MAX_RESULTS_BYTES)
    parser.add_argument('--disk-max-used-percent', type=float, default=DEFAULT_DISK_MAX_USED_PERCENT,
                        help='Stop at this block or inode usage percentage (default: 90)')
    parser.add_argument('--disk-min-free-gib', type=float, default=DEFAULT_DISK_MIN_FREE_GIB,
                        help='Minimum available filesystem space in GiB (default: 1)')
    args = parser.parse_args(argv)
    if not valid_disk_limits(args.disk_max_used_percent, args.disk_min_free_gib):
        parser.error('Invalid disk protection limits')
    if not valid_limit(args.max_results_bytes) or not all(math.isfinite(x) and x > 0 for x in
            (args.poll_interval_s, args.report_interval_s, args.diagnostics_interval_s, args.check_interval_s,
             args.retry_interval_s, args.timeout_s, args.git_timeout_s)):
        parser.error('Invalid interval or result size limit')
    for name in ('config', 'environment', 'repositories'):
        value = getattr(args, name)
        if value is not None:
            setattr(args, name, value.expanduser().absolute())
    os.umask(0o077)
    if executor:
        return execute(args)
    # Private campaign/worker processes do not need the inbox service
    # or its diagnostics package.
    from hermine.orchestrator.service import Service

    try:
        service = Service(args)
        signal.signal(signal.SIGINT, lambda *_: service.stop.set())
        signal.signal(signal.SIGTERM, lambda *_: service.stop.set())
        service.run()
        return 0
    except TaskLockedError:
        print('Service already running', flush=True)
        return 3
    except (StateError, VersionError, OSError, ValueError, RuntimeError):
        print('Service unavailable; check local configuration/state', flush=True)
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
