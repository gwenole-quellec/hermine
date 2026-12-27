"""Local cancellation of an admitted job and its detached processes."""

import os
import re
import signal
import time
from pathlib import Path

from hermine.common.state import StateError
from hermine.orchestrator.campaigns.supervisor import busy


CANCEL_INTERVAL_S = 900.
PROCESS_TOKEN = 'HERMINE_JOB_PROCESS_TOKEN'
# Only during cancellation, not during ordinary job execution.
SIGNAL_GRACE_S = 10.
DISK_SIGNAL_GRACE_S = 2.
KILL_GRACE_S = 5.
SCAN_INTERVAL_S = 0.2


def signal_processes(token, sig, signalled):
    """Find owned processes by an inherited job token; signal through pidfds.

    A campaign can start a new session and outlive its executor. Neither its
    numeric PID nor its process group alone is a safe identity after restart.
    """
    if not isinstance(token, str) or not re.fullmatch(r'[0-9a-f]{32}', token):
        raise StateError('Invalid job process token')
    marker = f'{PROCESS_TOKEN}={token}'.encode()
    found = False
    for proc in Path('/proc').iterdir():
        if not proc.name.isdecimal() or int(proc.name) == os.getpid():
            continue
        pid = int(proc.name)
        try:
            if proc.stat().st_uid != os.getuid():
                continue
            fd = os.pidfd_open(pid)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        try:
            if marker not in (proc / 'environ').read_bytes().split(b'\0'):
                continue
            found = True
            if pid not in signalled:
                signal.pidfd_send_signal(fd, sig)
                signalled.add(pid)
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            # A process can exit between enumeration and inspection. Other
            # users' or non-dumpable processes must never be signalled blindly.
            continue
        finally:
            os.close(fd)
    return found


def active_locks(root):
    """Check all persisted supervisor/scientific-attempt locks of this job."""
    for pattern in ('campaign-*/attempts/*/attempt.lock',
                    'campaign-*/run/.task.lock',
                    'campaign-*/run/attempts/*/*/attempt.lock'):
        if any(busy(path) for path in root.glob(pattern)):
            return True
    return False


def stop_processes(root, token, *, urgent=False):
    """Interrupt, escalate if necessary, and verify quiescence.

    No lock file is removed. An untagged surviving worker (for example one
    launched before an upgrade) blocks completion rather than risking a
    signal to an unrelated process or the start of the next job.
    """
    if not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal'):
        raise StateError('Job cancellation requires Linux pidfd support')
    quiet = 0
    graceful_wait = DISK_SIGNAL_GRACE_S if urgent else SIGNAL_GRACE_S
    for sig, grace in ((signal.SIGINT, graceful_wait),
                       (signal.SIGTERM, graceful_wait),
                       (signal.SIGKILL, KILL_GRACE_S)):
        deadline = time.monotonic() + grace
        signalled = set()
        while True:
            found = signal_processes(token, sig, signalled) if token is not None else False
            if not found and not active_locks(root):
                quiet += 1
                if quiet >= 2:
                    return True
            else:
                quiet = 0
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(SCAN_INTERVAL_S, remaining))
    return False
