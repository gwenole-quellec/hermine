"""Two-phase removal of terminal jobs, using only local execution records.

The approved scientific task contract is explicit paths and declared outputs.
No remote request supplies a filesystem path. Ambiguous ownership is refused.
"""

import hashlib
import json
import os
import re
import shutil
import stat
import uuid
from pathlib import Path

from hermine.common.state import StateError, TaskLockedError, sync_directory, task_lock, write_json_atomic
from hermine.common.validation import valid_id
from hermine.common.webdav import WebDAVError, publish_files
from hermine.orchestrator.campaigns.supervisor import busy
from hermine.orchestrator.jobs.control import active_locks
from hermine.orchestrator.jobs.environment import expand_argument, load_environment
from hermine.orchestrator.jobs.execution import command_key
from hermine.orchestrator.jobs.outputs import output_directory, planned_output, plan_outputs
from hermine.orchestrator.jobs.inbox import (MAX_JSON_BYTES, InvalidJob, json_object, manifest,
                                     private_directory)
from hermine.orchestrator.jobs.queue import (TERMINAL, JobQueue, locked_queue, read_private,
                                     read_snapshot, timestamp)
from hermine.orchestrator.runtime.repositories import overlaps


ERRORS = (StateError, InvalidJob, OSError, ValueError, KeyError, TypeError, RecursionError)
TOKEN = re.compile(r'[0-9a-f]{32}')


class RemovalError(StateError):
    """Removal cannot be proved safe from the available local records."""

def read_record(path):
    # Scientific records can exceed the submission JSON limit.
    return json_object(read_private(path, 256 * MAX_JSON_BYTES))


def mounted_paths():
    # st_dev alone misses bind mounts. Decode Linux mountinfo octal escapes.
    return tuple(Path(re.sub(r'\\([0-7]{3})', lambda m: chr(int(m[1], 8)), line.split()[4]))
                 for line in Path('/proc/self/mountinfo').read_text().splitlines())


def tree_inventory(root, *, allowed=None):
    """Fingerprint metadata and count allocated bytes, never follow links."""
    if root != root.resolve() or any(p.is_relative_to(root) for p in mounted_paths()):
        raise RemovalError('Symbolic link or mounted filesystem in removal tree')
    digest = hashlib.sha256()
    size = 0
    files = set()
    directories = ({p.as_posix() for name in allowed for p in Path(name).parents}
                   if allowed is not None else None)
    base = root.lstat()

    def visit(path):
        nonlocal size
        info = path.lstat()
        rel = path.relative_to(root).as_posix()
        if info.st_uid != os.getuid() or info.st_dev != base.st_dev:
            raise RemovalError('Foreign owner or filesystem')
        if stat.S_ISDIR(info.st_mode):
            if directories is not None and rel != '.' and rel not in directories:
                raise RemovalError('Undeclared directory')
        elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
            if allowed is not None and rel not in allowed:
                raise RemovalError('Undeclared file')
            files.add(rel)
        else:
            raise RemovalError('Link or special file in removal tree')
        digest.update(json.dumps([rel, info.st_dev, info.st_ino, info.st_mode, info.st_size,
                                  info.st_mtime_ns, info.st_ctime_ns, info.st_blocks]).encode())
        size += info.st_blocks * 512
        if stat.S_ISDIR(info.st_mode):
            for child in sorted(path.iterdir()):
                visit(child)

    if not stat.S_ISDIR(base.st_mode):
        raise RemovalError('Removal root is not a directory')
    visit(root)
    return dict(path=str(root), device=base.st_dev, inode=base.st_ino,
                fingerprint=digest.hexdigest(), allocated_bytes=size), files


def absolute_paths(command, *, omit_output=False):
    """Path-bearing arguments in the existing explicit-path task contract."""
    args = iter(command[4:])
    for arg in args:
        if omit_output and arg == '--output':
            next(args, None)
            continue
        if omit_output and arg.startswith('--output='):
            continue
        value = arg.split('=', 1)[1] if arg.startswith('--') and '=' in arg else arg
        if value.startswith('/'):
            yield Path(value).resolve()
        elif '/' in value or value.startswith('~'):
            raise RemovalError('Unresolved relative path in another job')


def submitted_commands(spool, row, run, defaults):
    receipt = read_snapshot(spool)
    if row is not None and any(row[k] != v for k, v in receipt.items()):
        raise RemovalError('Submission differs from receipt')
    spec = manifest(read_private(spool / 'job.json', MAX_JSON_BYTES))
    env_path = run / 'environment.json'
    environment = load_environment(env_path) if env_path.exists() else defaults
    variables = dict(environment, JOB_ID=spool.name, RESULTS_FILE=str(run / 'results.json'))
    for name in spec['campaigns']:
        raw = read_record(spool / name)
        commands = []
        for task in raw['tasks']:
            command = command_key(task['command'])
            commands.append(command_key([*command[:4],
                                         *(expand_argument(x, variables) for x in command[4:])]))
        yield name, commands


def execution_records(run, row, submissions):
    """Read immutable normalized commands and their already persisted plans."""
    state = read_record(run / 'execution.json')
    if (state['version'] != 1 or state['job_id'] != row['job_id']
            or state['git_commit'] != row['git_commit']
            or state.get('repository') != row['repository']
            or [c['name'] for c in state['campaigns']] != [n for n, _ in submissions]):
        raise RemovalError('Execution identity differs from submission')
    for index, (_, commands) in enumerate(submissions, 1):
        campaign = run / f'campaign-{index:03d}'
        normalized = read_record(campaign / 'campaign.json')['tasks']
        if [command_key(t['command']) for t in normalized] != commands:
            raise RemovalError('Normalized commands differ from submission')
        plan_path = campaign / 'run' / 'campaign_plan.json'
        if not plan_path.exists():
            yield index, commands, None
            continue
        plan = read_record(plan_path)
        try:
            plan_outputs(commands, plan)
        except (ValueError, KeyError, TypeError, OSError) as error:
            raise RemovalError('Plan differs from normalized command or output boundary') from error
        yield index, commands, plan


def owned_output(root, entry, first_started_at, finished_at, *, cancelled=False):
    """Match the task manifest and unit attempts to the frozen plan."""
    plan = entry['plan']
    task = read_record(root / 'task.json')
    if (any(task[k] != plan[k] for k in ('version', 'task', 'output_root', 'n_units'))
            or len(task['units']) != len(plan['units']) or len(task['units']) != plan['n_units']):
        raise RemovalError('Task manifest differs from campaign plan')
    allowed = {'task.json', 'progress.json', '.task.lock'}
    units = []
    for expected, unit in zip(plan['units'], task['units']):
        if (any(unit[k] != expected[k] for k in ('id', 'inputs', 'output_dir', 'expected_outputs'))
                or unit['signature']['configuration'] != expected['configuration']
                or unit['signature']['code'] != entry['code']):
            raise RemovalError('Unit signatures differ from campaign plan')
        if any(not Path(p).is_absolute() or Path(p).resolve().is_relative_to(root) for p in unit['inputs']):
            raise RemovalError('Task reads inputs inside its own output root')
        directory = Path(unit['output_dir'])
        if directory != directory.resolve() or not directory.is_relative_to(root):
            raise RemovalError('Invalid unit directory')
        relative = directory.relative_to(root)
        state = (relative / 'status.json').as_posix()
        outputs = set()
        for name in unit['expected_outputs']:
            path = directory / name
            if (Path(name).is_absolute() or '..' in Path(name).parts or path != path.resolve()
                    or not path.is_relative_to(root) or path == directory):
                raise RemovalError('Invalid declared output')
            outputs.add(path.relative_to(root).as_posix())
        if allowed.intersection(outputs | {state}) or state in outputs:
            raise RemovalError('Overlapping declaration')
        allowed.update(outputs | {state})
        units.append((unit, state, outputs))
    record, files = tree_inventory(root, allowed=allowed)
    if busy(root / '.task.lock'):
        raise RemovalError('Task still locked')
    for unit, name, outputs in units:
        if name not in files:
            if files.intersection(outputs):
                raise RemovalError('Outputs without an attempt record')
            continue
        status = read_record(root / name)
        if (status['unit_id'] != unit['id'] or status['signature'] != unit['signature']
                or status['expected_outputs'] != unit['expected_outputs']
                or not first_started_at
                or not timestamp(first_started_at) <= timestamp(status['started_at']) <= timestamp(finished_at)
                or (status['status'] not in ('success', 'failed', 'interrupted')
                    and not (cancelled and status['status'] == 'running'))):
            raise RemovalError('Reused, foreign or unfinished unit attempt')
        if status['status'] == 'success':
            for output in outputs:
                path = root / output
                fp = status['output_fingerprints'][path.relative_to(Path(unit['output_dir'])).as_posix()]
                info = path.stat()
                if (fp['path'] != str(path) or fp['size'] != info.st_size
                        or fp['mtime_ns'] != info.st_mtime_ns):
                    raise RemovalError('Output fingerprint differs from attempt')
    return record


def unstarted_terminal(row, run):
    """Only terminal jobs with no evidence of a scientific execution."""
    if row is None or row['status'] not in ('rejected', 'failed') or run.is_symlink():
        return False
    if not run.exists():
        return True
    return run.is_dir() and all(
        p.name in ('environment.json', 'runtime.json', 'preparation-errors.json') and p.is_file() and not p.is_symlink()
        for p in run.iterdir()
    )


class JobRemoval:
    def __init__(self, state, environment, protected):
        self.spool, self.queue, self.runs, self.journals = (
            state / name for name in ('inbox', 'queue', 'runs', 'removals'))
        self.environment = environment
        self.published_reports = {}
        value = environment.get('ARTIFACTS_DIR')
        self.artifacts = Path(value).resolve() if value and Path(value).is_absolute() else None
        self.protected = [state, *protected]
        # Every configured absolute path may be an input of an application.
        # Only ARTIFACTS_DIR defines the permitted deletion boundary instead.
        for name, value in environment.items():
            if name != 'ARTIFACTS_DIR' and value and Path(value).is_absolute():
                self.protected.append(Path(value).resolve())

    def references(self, queue, job):
        """Include non-admitted snapshots and both inputs and outputs of other jobs."""
        paths = []
        ids = set(queue.rows) | {p.name for p in self.spool.iterdir() if valid_id(p.name)}
        for other in sorted(ids - {job}):
            row = queue.rows.get(other)
            if row is not None and row['status'] == 'removed':
                continue
            run = self.runs / other
            if active_locks(run):
                raise RemovalError('Another scientific process is still active')
            if unstarted_terminal(row, run):
                continue
            submissions = list(submitted_commands(self.spool / other, row, run, self.environment))
            for _, commands in submissions:
                for cmd in commands:
                    paths.extend(absolute_paths(cmd))
            if (run / 'execution.json').exists():
                for _, commands, plan in execution_records(run, row, submissions):
                    if plan is not None:
                        for command, entry in zip(commands, plan['plans']):
                            paths.append(planned_output(command, entry['plan']))
                            for unit in entry['plan']['units']:
                                for value in unit['inputs']:
                                    if not Path(value).is_absolute():
                                        raise RemovalError('Non-absolute input in another job plan')
                                    paths.append(Path(value).resolve())
        return paths

    def crosses_mount(self, root):
        return any(p != self.artifacts and p.is_relative_to(self.artifacts)
                   and root.is_relative_to(p) for p in mounted_paths())

    def inspect(self, queue, row):
        job = row['job_id']
        run = self.runs / job
        if (self.artifacts is None or Path(self.environment['ARTIFACTS_DIR']).resolve() != self.artifacts):
            raise RemovalError('ARTIFACTS_DIR is not configured or has changed; restart service')
        if active_locks(run):
            raise RemovalError('Job still has active workers')
        metadata = []
        for path in (run, self.spool / job):
            if path.exists() or path.is_symlink():
                metadata.append(tree_inventory(path)[0])
        if unstarted_terminal(row, run):
            # The executor never launched; do not interpret invalid commands
            # or attribute any pre-existing scientific outputs to this job.
            return [], metadata
        refs = self.references(queue, job)
        submissions = list(submitted_commands(self.spool / job, row, run, self.environment))
        if not (run / 'execution.json').exists():
            # A rejected/unstarted job owns no artifact tree. Existing
            # commanded roots cannot be attributed to it.
            if any(output_directory(cmd).exists() for _, commands in submissions for cmd in commands):
                raise RemovalError('Existing outputs without an execution record')
            return [], metadata
        roots = []
        for index, commands, plan in execution_records(run, row, submissions):
            for i, cmd in enumerate(commands):
                boundary = output_directory(cmd)
                if not boundary.is_relative_to(self.artifacts):
                    raise RemovalError(f'Campaign {index}, task {i + 1}: command output outside approved storage')
                if plan is None:
                    # No plan is not proof of ownership, even if a directory
                    # with the commanded name happens to exist.
                    if boundary.exists():
                        raise RemovalError(f'Campaign {index}, task {i + 1}: output has no frozen task plan')
                    continue
                root = planned_output(cmd, plan['plans'][i]['plan'])
                if (root == self.artifacts or not root.is_relative_to(self.artifacts)
                        or any(overlaps(root, p) for p in self.protected + refs)
                        or any(overlaps(root, Path(r['path'])) for r in roots)):
                    raise RemovalError(f'Campaign {index}, task {i + 1}: output outside approved storage or referenced by another job')
                if self.crosses_mount(root):
                    raise RemovalError(f'Campaign {index}, task {i + 1}: output crosses a nested mount')
                if not root.exists():
                    state = read_record(run / f'campaign-{index:03d}' / 'run' / 'campaign_state.json')
                    if state['tasks'][i]['first_started_at'] is not None:
                        raise RemovalError(f'Campaign {index}, task {i + 1}: started output is missing')
                    continue
                # Ignore the explicit output boundary itself (it may be a
                # parent). All other absolute arguments still protect data,
                # including a separate input argument equal to that boundary.
                if any(overlaps(root, p) for p in absolute_paths(cmd, omit_output=True)):
                    raise RemovalError(f'Campaign {index}, task {i + 1}: output overlaps a declared argument')
                state = read_record(run / f'campaign-{index:03d}' / 'run' / 'campaign_state.json')
                try:
                    record = owned_output(root, plan['plans'][i], state['tasks'][i]['first_started_at'],
                                          row['updated_at'], cancelled=row['status'] == 'cancelled')
                except RemovalError as error:
                    raise RemovalError(f'Campaign {index}, task {i + 1}: {error}') from None
                record['output'] = root.relative_to(self.artifacts).as_posix()
                roots.append(record)
        return roots, metadata

    def report(self, job, journal, status, reason=None):
        public = dict(version=1, job_id=job, status=status, reclaimable_bytes=0)
        if journal:
            public['confirmation_id'] = journal['confirmation_id']
            public['outputs'] = [{'directory': r['output'], 'allocated_bytes': r['allocated_bytes']}
                                 for r in journal['roots']]
            public['reclaimable_bytes'] = sum(r['allocated_bytes'] for r in journal['roots'])
            public['estimated_gib'] = round(public['reclaimable_bytes'] / 1024**3, 3)
        if reason:
            public['reason'] = reason
        return public

    def process(self, job, confirmation):
        """Local transaction; no network while holding executor/queue locks."""
        if not valid_id(job):
            raise RemovalError('Invalid job ID')
        private_directory(self.journals)
        path = self.journals / (job + '.json')
        with task_lock(self.runs), locked_queue(self.queue) as queue:
            row = queue.rows.get(job)
            if row is None:
                return self.report(job, None, 'blocked', 'Job is not admitted')
            if row['status'] == 'removed':
                if path.exists():
                    journal = read_record(path)
                    self.validate_journal(job, journal)
                    if journal['confirmation_id'] != row['confirmation_id'] or journal['phase'] != 'removing':
                        raise RemovalError('Removal journal differs from tombstone')
                    self.finish_metadata(job, journal)
                    path.unlink()
                    sync_directory(path.parent)
                return dict(self.report(job, None, 'removed'), confirmation_id=row['confirmation_id'])
            if row['status'] not in TERMINAL or any(r['status'] == 'running' for r in queue.rows.values()):
                return self.report(job, None, 'blocked', 'Waiting for scientific jobs to stop')
            previous = read_record(path) if path.exists() else None
            if previous:
                self.validate_journal(job, previous)
            if previous and previous.get('phase') == 'removing':
                if confirmation != previous['confirmation_id']:
                    return self.report(job, previous, 'interrupted', 'Original confirmation required')
                return self.commit(queue, row, path, previous)
            try:
                roots, metadata = self.inspect(queue, row)
            except RemovalError as error:
                if path.exists():
                    path.unlink()
                    sync_directory(path.parent)
                return self.report(job, None, 'blocked', str(error))
            journal = dict(version=1, job_id=job, roots=roots, metadata=metadata,
                           phase='ready', confirmation_id=uuid.uuid4().hex)
            if previous and previous['roots'] == roots and previous['metadata'] == metadata:
                if confirmation == previous['confirmation_id']:
                    return self.commit(queue, row, path, previous)
                journal = previous
            else:
                write_json_atomic(path, journal)
            return self.report(job, journal, 'ready')

    @staticmethod
    def validate_journal(job, journal):
        if (journal.get('version') != 1 or journal.get('job_id') != job
                or not isinstance(journal.get('confirmation_id'), str)
                or not TOKEN.fullmatch(journal['confirmation_id'])
                or journal.get('phase') not in ('ready', 'removing')):
            raise RemovalError('Invalid local removal journal')

    def commit(self, queue, row, path, journal):
        """Move approved roots aside before deletion; resume only exact staged inodes."""
        job = row['job_id']
        if journal['phase'] == 'ready':
            journal['phase'] = 'removing'
            for i, record in enumerate(journal['roots']):
                root = Path(record['path'])
                record['stage'] = str(root.parent / ('.hermine-remove-' + journal['confirmation_id'] + '-' + str(i)))
                record['phase'] = 'pending'
            write_json_atomic(path, journal)
        if (self.artifacts is None or Path(self.environment['ARTIFACTS_DIR']).resolve() != self.artifacts
                or active_locks(self.runs / job)):
            raise RemovalError('Removal no longer authorized')
        refs = self.references(queue, job) if journal['roots'] else []
        for i, record in enumerate(journal['roots']):
            root, stage = Path(record['path']), Path(record['stage'])
            if (root == self.artifacts or not root.is_relative_to(self.artifacts)
                    or root != root.resolve() or stage != stage.resolve()
                    or self.crosses_mount(root) or self.crosses_mount(stage)
                    or stage != root.parent / ('.hermine-remove-' + journal['confirmation_id'] + '-' + str(i))
                    or any(overlaps(p, r) for p in (root, stage) for r in self.protected + refs)):
                raise RemovalError('Removal path no longer authorized')
            if record['phase'] not in ('pending', 'staged', 'deleted'):
                raise RemovalError('Invalid removal phase')
            if record['phase'] == 'deleted':
                if root.exists() or stage.exists():
                    raise RemovalError('Removed path has reappeared')
                continue
            if record['phase'] == 'pending':
                if not stage.exists():
                    current, _ = tree_inventory(root)
                    if any(current[k] != record[k] for k in current):
                        raise RemovalError('Output changed before removal')
                    if busy(root / '.task.lock'):
                        raise RemovalError('Task still locked')
                    root.rename(stage)
                    sync_directory(root.parent)
                elif root.exists():
                    raise RemovalError('Both original and staged outputs exist')
                staged, _ = tree_inventory(stage)
                if any(staged[k] != record[k] for k in ('device', 'inode')):
                    raise RemovalError('Staged output identity changed')
                record['phase'] = 'staged'
                write_json_atomic(path, journal)
            if stage.exists():
                current, _ = tree_inventory(stage)
                if any(current[k] != record[k] for k in ('device', 'inode')):
                    raise RemovalError('Staged output identity changed')
                if busy(stage / '.task.lock') or not shutil.rmtree.avoids_symlink_attacks:
                    raise RemovalError('Unsafe or busy staged output')
                shutil.rmtree(stage)
                sync_directory(stage.parent)
            if root.exists():
                raise RemovalError('Original path has reappeared')
            record['phase'] = 'deleted'
            write_json_atomic(path, journal)
        queue.mark_removed(job, journal['confirmation_id'])
        self.finish_metadata(job, journal)
        path.unlink()
        sync_directory(path.parent)
        return self.report(job, journal, 'removed')

    def finish_metadata(self, job, journal):
        # The tombstone precedes deletion; restart can never re-admit the ID.
        for record in journal['metadata']:
            root = Path(record['path'])
            if root not in (self.runs / job, self.spool / job):
                raise RemovalError('Invalid metadata path')
            if root.exists() or root.is_symlink():
                current, _ = tree_inventory(root)
                if any(current[k] != record[k] for k in ('device', 'inode')):
                    raise RemovalError('Metadata identity changed')
                if not shutil.rmtree.avoids_symlink_attacks:
                    raise RemovalError('Safe deletion unavailable')
                shutil.rmtree(root)
                sync_directory(root.parent)

    def poll(self, inbox, jobs, rows, guard, *, listings):
        """Called only by the ordinary inbox cycle, including when idle."""
        for job in jobs:
            if rows.get(job, {}).get('status') not in TERMINAL | {'removed'}:
                continue
            try:
                removed = rows[job]['status'] == 'removed'
                if removed and 'removal_reported_at' in rows[job]:
                    continue
                names = listings.get(job, {})
                if not removed and 'remove-request.json' not in names:
                    self.published_reports.pop(job, None)
                    continue
                request = None if removed else inbox.read_json(job, 'remove-request.json')
                if not removed and request is None:
                    self.published_reports.pop(job, None)
                    continue
                if not removed and json_object(request) != {}:
                    raise InvalidJob('Invalid removal request')
                raw = (None if removed or 'remove.json' not in names
                       else inbox.read_json(job, 'remove.json'))
                confirmation = None
                if raw is not None:
                    value = json_object(raw)
                    if (set(value) != {'confirmation_id'} or not isinstance(value['confirmation_id'], str)
                            or not TOKEN.fullmatch(value['confirmation_id'])):
                        raise InvalidJob('Invalid removal confirmation')
                    confirmation = value['confirmation_id']
                try:
                    with guard:
                        report = self.process(job, confirmation)
                except TaskLockedError:
                    report = self.report(job, None, 'blocked', 'Waiting for executor to become idle')
                except RemovalError as error:
                    report = self.report(job, None, 'blocked', str(error))
                except ERRORS:
                    report = self.report(job, None, 'blocked', 'Local state unavailable or removal interrupted; retry later')
                target = dict(inbox.config, report_root=inbox.config['report_root'] + '/' + job)
                data = (json.dumps(report, indent=2, allow_nan=False) + '\n').encode()
                files = [('remove-report.json', data, 'application/json')]
                if report['status'] == 'removed':
                    # Publish both final files before persisting the acknowledgement.
                    # A failed publication is retried without reading remote requests.
                    status = next(r for r in JobQueue(self.queue).statuses() if r['job_id'] == job)
                    files.insert(0, ('status.json', (json.dumps(status, indent=2, allow_nan=False)
                                                       + '\n').encode(), 'application/json'))
                digest = hashlib.sha256(data).digest()
                if (report['status'] == 'removed' or self.published_reports.get(job) != digest
                        or 'remove-report.json' not in names):
                    publish_files(files, **target, timeout_s=inbox.timeout_s)
                    if report['status'] == 'removed':
                        with locked_queue(self.queue) as queue:
                            queue.mark_removal_reported(job, report['confirmation_id'])
                        self.published_reports.pop(job, None)
                    else:
                        self.published_reports[job] = digest
            except (WebDAVError, *ERRORS):
                print(f'{job}: removal check unavailable', flush=True)
