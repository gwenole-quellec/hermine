"""Persist and order received HERMINE jobs. No scientific execution."""

from contextlib import contextmanager
from datetime import datetime
import json
import os
import re
import stat

from hermine.orchestrator.jobs.inbox import (
    MAX_JSON_BYTES, InvalidJob, file_hashes, json_object, manifest,
    private_directory
)
from hermine.common.state import StateError, task_lock, utc_now, write_json_atomic
from hermine.common.validation import valid_id
from hermine.common.webdav import publish_files
from hermine.orchestrator.resources import valid_disk_observation


ACTIVE = {'preparing', 'running'}
TERMINAL = {'success', 'failed', 'rejected', 'interrupted', 'cancelled'}
MAX_PREPARATION_FAILURES = 3
TRANSITIONS = {
    'preparing': {'running', 'failed', 'rejected'},
    'running': {'success', 'failed', 'interrupted', 'cancelled'},
}


class QueueError(StateError):
    """An inconsistent local queue or submission."""


def timestamp(value):
    try:
        result = datetime.fromisoformat(value)
        if result.utcoffset() is None:
            raise ValueError
        return result
    except (TypeError, ValueError):
        raise QueueError('Invalid timestamp') from None


def read_private(path, limit):
    """Read an owned regular file, without following a symbolic link."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077):
            raise QueueError('Invalid private file')
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise QueueError('Private file exceeds size limit')
    return data


def read_snapshot(path):
    """Verify the complete receipt and the exact submitted bytes."""
    if not path.exists():
        raise QueueError('Missing local snapshot')
    private_directory(path)
    receipt = json_object(read_private(path / 'receipt.json', MAX_JSON_BYTES))
    data = read_private(path / 'job.json', MAX_JSON_BYTES)
    spec = manifest(data)
    files = {'job.json': data}
    for name in spec['campaigns']:
        files[name] = read_private(path / name, MAX_JSON_BYTES)
        campaign = json_object(files[name])
        if (not isinstance(campaign.get('name'), str)
                or not isinstance(campaign.get('tasks'), list)
                or not campaign['tasks']):
            raise QueueError('Invalid local campaign')
    if (receipt.get('version') != 1 or receipt.get('job_id') != path.name
            or receipt.get('status') != 'received'
            or receipt.get('repository') != spec['repository']
            or receipt.get('git_ref') != spec['git_ref']
            or receipt.get('files_sha256') != file_hashes(files)):
        raise QueueError('Snapshot does not match receipt')
    timestamp(receipt.get('received_at'))
    return dict({key: receipt[key] for key in ('job_id', 'git_ref', 'received_at', 'files_sha256')},
                repository=spec['repository'])


class JobQueue:
    """Single-writer queue; use only inside locked_queue().

    Submission IDs are permanent. A terminal record is never requeued.
    Reserving a job is persisted before returning it to a future executor.
    This module deliberately does not spawn or recover scientific processes.
    """

    def __init__(self, root):
        self.path = root / 'queue.json'
        self.rows = {}
        if self.path.exists() or self.path.is_symlink():
            data = json_object(read_private(self.path, 64 * MAX_JSON_BYTES))
            if data.get('version') != 1 or not isinstance(data.get('jobs'), list):
                raise QueueError('Invalid queue schema')
            for row in data['jobs']:
                self._validate(row)
                if row['job_id'] in self.rows:
                    raise QueueError('Duplicate job in persisted queue')
                self.rows[row['job_id']] = row
            if sum(row['status'] in ACTIVE for row in self.rows.values()) > 1:
                raise QueueError('Multiple active jobs')

    @staticmethod
    def _validate(row):
        if isinstance(row, dict) and row.get('status') == 'removed':
            if ((set(row) - {'removal_reported_at'} != {'job_id', 'status', 'updated_at', 'confirmation_id'})
                    or not valid_id(row['job_id'])
                    or not isinstance(row['confirmation_id'], str)
                    or not re.fullmatch(r'[0-9a-f]{32}', row['confirmation_id'])):
                raise QueueError('Invalid removed job record')
            timestamp(row['updated_at'])
            if 'removal_reported_at' in row:
                timestamp(row['removal_reported_at'])
            return
        if (not isinstance(row, dict) or not valid_id(row.get('job_id'))
                or not isinstance(row.get('status'), str)
                or row['status'] not in ACTIVE | TERMINAL | {'queued'}
                or not valid_id(row.get('repository'))
                or not isinstance(row.get('git_ref'), str)
                or not isinstance(row.get('files_sha256'), dict)):
            raise QueueError('Invalid persisted job')
        if 'git_commit' in row and (not isinstance(row['git_commit'], str)
                or not re.fullmatch(r'[0-9a-f]{40}', row['git_commit'])):
            raise QueueError('Invalid pinned Git commit')
        if ('git_commit' in row
                and (not isinstance(row.get('git_origin'), str)
                     or not isinstance(row.get('source_root'), str))):
            raise QueueError('Missing pinned repository identity')
        for field in ('received_at', 'queued_at', 'updated_at'):
            timestamp(row.get(field))
        if 'preparation_failures' in row and (
                type(row['preparation_failures']) is not int
                or not 1 <= row['preparation_failures'] <= MAX_PREPARATION_FAILURES):
            raise QueueError('Invalid preparation failure count')
        if 'cancel_requested_at' in row:
            timestamp(row['cancel_requested_at'])
            if (row['status'] not in ('running', 'cancelled')
                    or row.get('cancel_reason') not in ('manual', 'disk_pressure')):
                raise QueueError('Invalid cancellation state')
        elif row['status'] == 'cancelled':
            raise QueueError('Missing cancellation request')
        if 'cancel_reason' in row and 'cancel_requested_at' not in row:
            raise QueueError('Invalid cancellation reason')
        if 'disk_guard' in row:
            if (not valid_disk_observation(row['disk_guard'])
                    or (row['status'] not in ('queued', 'preparing')
                        and row.get('cancel_reason') != 'disk_pressure')):
                raise QueueError('Invalid disk protection record')
        elif row.get('cancel_reason') == 'disk_pressure':
            raise QueueError('Missing disk protection record')

    def save(self):
        write_json_atomic(self.path, {'version': 1, 'jobs': list(self.rows.values())})

    def admit(self, spool):
        """Import verified local snapshots; never change an admitted submission."""
        counts = dict(admitted=0, unchanged=0, errors=0)
        candidates = []
        for path in sorted(spool.iterdir()):
            if not valid_id(path.name):
                continue
            if self.rows.get(path.name, {}).get('status') == 'removed':
                continue
            try:
                submission = read_snapshot(path)
                old = self.rows.get(path.name)
                if old is not None:
                    if any(old[key] != value for key, value in submission.items()):
                        raise QueueError('Admitted submission changed')
                    counts['unchanged'] += 1
                else:
                    candidates.append(submission)
            except (OSError, InvalidJob, ValueError, StateError):
                counts['errors'] += 1
                print(f'{path.name}: invalid local snapshot', flush=True)
        for submission in sorted(candidates, key=lambda x: (timestamp(x['received_at']), x['job_id'])):
            now = utc_now()
            self.rows[submission['job_id']] = dict(submission, status='queued', queued_at=now, updated_at=now)
            counts['admitted'] += 1
        # Missing admitted snapshots are errors, never grounds for re-admission.
        for job_id in self.rows:
            if self.rows[job_id]['status'] != 'removed' and not (spool / job_id).exists():
                counts['errors'] += 1
                print(f'{job_id}: missing local snapshot', flush=True)
        if counts['admitted'] or not self.path.exists():
            self.save()
        return counts

    def waiting(self):
        return sorted((row for row in self.rows.values() if row['status'] == 'queued'),
                      key=lambda x: (timestamp(x['received_at']), x['job_id']))

    def active(self):
        return next((dict(row) for row in self.rows.values() if row['status'] in ACTIVE), None)

    def claim(self, spool):
        """Reserve the next intact job; do not start a process."""
        waiting = self.waiting()
        if self.active() is not None or not waiting:
            return None
        row = waiting[0]
        submission = read_snapshot(spool / row['job_id'])
        if any(row[key] != value for key, value in submission.items()):
            raise QueueError('Queued submission changed')
        row.update(status='preparing', updated_at=utc_now())
        self.save()
        return dict(row)

    def pin_commit(self, job_id, commit, *, git_origin, source_root):
        """Freeze an approved commit before creating its worktree."""
        row = self.rows.get(job_id)
        if (row is None or row['status'] != 'preparing'
                or not isinstance(commit, str) or not re.fullmatch(r'[0-9a-f]{40}', commit)):
            raise QueueError('Invalid Git pin')
        if row.get('git_commit', commit) != commit:
            raise QueueError('Pinned Git commit cannot change')
        if ('git_commit' in row and
                (row.get('git_origin') != git_origin
                 or row.get('source_root') != source_root)):
            raise QueueError('Pinned repository identity cannot change')
        if 'git_commit' not in row:
            row.update(git_commit=commit, git_origin=git_origin,
                       source_root=source_root, updated_at=utc_now())
            self.save()

    def mark_disk_blocked(self, job_id, violation):
        """Keep a not-yet-started job reserved without consuming retries."""
        if not valid_disk_observation(violation):
            raise QueueError('Invalid disk protection record')
        row = self.rows.get(job_id)
        if row is None or row['status'] not in ('queued', 'preparing'):
            return False
        if row.get('disk_guard') != violation:
            row.update(disk_guard=violation, updated_at=utc_now())
            self.save()
        return True

    def request_cancel(self, job_id, *, reason='manual', disk_guard=None):
        """Persist an idempotent request for the currently running job."""
        if (reason not in ('manual', 'disk_pressure')
                or (reason == 'disk_pressure') != (disk_guard is not None)
                or (disk_guard is not None and not valid_disk_observation(disk_guard))):
            raise QueueError('Invalid cancellation reason')
        row = self.rows.get(job_id)
        if row is None or row['status'] != 'running' or 'cancel_requested_at' in row:
            return False
        now = utc_now()
        row.update(cancel_requested_at=now, cancel_reason=reason, updated_at=now)
        if disk_guard is not None:
            row['disk_guard'] = disk_guard
        self.save()
        return True

    def transition(self, job_id, status, *, expected):
        """Compare-and-set a reserved job's state (future executor API)."""
        row = self.rows.get(job_id)
        if (row is None or row['status'] != expected
                or status not in TRANSITIONS.get(expected, set())):
            raise QueueError('Invalid job state transition')
        if ('cancel_requested_at' in row) != (status == 'cancelled'):
            raise QueueError('Cancellation request and terminal state do not match')
        if 'cancel_requested_at' not in row:
            row.pop('disk_guard', None)
        row.update(status=status, updated_at=utc_now())
        self.save()

    def preparation_failed(self, job_id):
        """Bound failed preparation attempts across executor/service restarts."""
        row = self.rows.get(job_id)
        if row is None or row['status'] != 'preparing':
            raise QueueError('Expected a preparing job')
        failures = row.get('preparation_failures', 0) + 1
        row['preparation_failures'] = failures
        if failures >= MAX_PREPARATION_FAILURES:
            self.transition(job_id, 'failed', expected='preparing')
        else:
            row['updated_at'] = utc_now()
            self.save()
        return failures

    def mark_removed(self, job_id, confirmation_id):
        row = self.rows.get(job_id)
        if row is None or row['status'] not in TERMINAL:
            raise QueueError('Only terminal jobs can be removed')
        record = dict(job_id=job_id, status='removed', updated_at=utc_now(),
                      confirmation_id=confirmation_id)
        self._validate(record)
        self.rows[job_id] = record
        self.save()

    def mark_removal_reported(self, job_id, confirmation_id):
        row = self.rows.get(job_id)
        if (row is None or row['status'] != 'removed'
                or row['confirmation_id'] != confirmation_id):
            raise QueueError('Removal acknowledgement differs from tombstone')
        if 'removal_reported_at' not in row:
            row['removal_reported_at'] = utc_now()
            self.save()

    def statuses(self):
        positions = {row['job_id']: index for index, row in enumerate(self.waiting(), 1)}
        for row in self.rows.values():
            if row['status'] == 'removed':
                yield dict({k: v for k, v in row.items() if k != 'removal_reported_at'},
                           version=1, queue_position=None)
                continue
            public = {key: row[key] for key in ('job_id', 'repository', 'git_ref', 'received_at',
                      'files_sha256', 'status', 'queued_at', 'updated_at')}
            if 'preparation_failures' in row:
                public['preparation_failures'] = row['preparation_failures']
            if 'git_commit' in row:
                public['git_commit'] = row['git_commit']
                public['git_origin'] = row['git_origin']
            if 'cancel_requested_at' in row:
                public['cancel_requested_at'] = row['cancel_requested_at']
                public['cancel_reason'] = row['cancel_reason']
            if 'disk_guard' in row:
                public['disk_guard'] = row['disk_guard']
            yield dict(public, version=1, queue_position=positions.get(row['job_id']))


@contextmanager
def locked_queue(root):
    private_directory(root)
    with task_lock(root):
        yield JobQueue(root)


def publish_status(config, row, timeout_s):
    if not valid_id(row['job_id']):
        raise QueueError('Invalid public job ID')
    target = dict(config, report_root=config['report_root'] + '/' + row['job_id'])
    data = (json.dumps(row, indent=2, allow_nan=False) + '\n').encode('utf-8')
    publish_files([('status.json', data, 'application/json')], **target, timeout_s=timeout_s)
