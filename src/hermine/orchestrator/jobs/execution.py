"""Execute a queued job against its approved, pinned repository."""

import os
import re
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from hermine.orchestrator.campaigns.reporting import markdown_text
from hermine.orchestrator.campaigns.supervisor import CAMPAIGN_FIELDS, acquire, busy
from hermine.orchestrator.jobs.control import PROCESS_TOKEN, stop_processes
from hermine.orchestrator.jobs.errors import exception_entry, record, record_preparation
from hermine.orchestrator.jobs.outputs import canonical_output, output_directory, plan_outputs
from hermine.orchestrator.runtime.dependencies import (
    PROJECT_FILENAME, DependencyError, ProvisioningError,
    ensure_environment,
)
from hermine.orchestrator.jobs.environment import (
    expand_argument,
    frozen_environment, load_environment
)
from hermine.orchestrator.jobs.inbox import MAX_JSON_BYTES, InvalidJob, json_object, manifest, private_directory
from hermine.orchestrator.jobs.queue import (MAX_PREPARATION_FAILURES, JobQueue, locked_queue,
                                     read_private, read_snapshot)
from hermine.orchestrator.jobs.results import report_result
from hermine.orchestrator.runtime.identity import (
    PythonRuntimeError, controller_environment, freeze_runtime,
    load_runtime, verify_runtime
)
from hermine.orchestrator.runtime.repositories import (
    RepositoryRegistry, UnapprovedRef, VersionError, overlaps, prepare, source_directory
)
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.resources import DISK_CHECK_INTERVAL_S, disk_violation
from hermine.common.state import StateError, TaskLockedError, read_json, task_lock, utc_now, write_json_atomic
from hermine.common.validation import valid_public_label


MAX_SUPERVISOR_RESTARTS = 3


class ExecutionError(StateError):
    """An invalid local execution state or campaign."""


def command_key(command):
    if (not isinstance(command, list) or not all(isinstance(x, str) and x and '\0' not in x for x in command)
            or not command or command[0] not in ('python', 'python3')):
        raise ExecutionError('Only Python module commands are supported')
    args = command[1:]
    if args[:1] == ['-u']:
        args = args[1:]
    if (len(args) < 2 or args[0] != '-m'
            or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*', args[1])):
        raise ExecutionError('Only Python module commands are supported')
    if any(x.split('=', 1)[0] in ('--plan', '--overwrite', '--') for x in args[2:]):
        raise ExecutionError('Unsafe task execution mode')
    return ('python', '-u', *[x for x in args if x != '--reuse'])


def validate_module(module, versions, checkout, commit):
    """Require a Python entry point actually tracked at the pinned revision.

    Standard packages and standalone modules are supported; no imports are
    performed by the controller. This is not a sandbox for trusted code.
    """
    source = source_directory(checkout, versions.source_root)
    parts = module.split('.')
    if source != checkout and ((checkout / parts[0]).exists()
                               or (checkout / (parts[0] + '.py')).exists()
                               or (checkout / parts[0]).is_symlink()
                               or (checkout / (parts[0] + '.py')).is_symlink()):
        raise ExecutionError('Task module is shadowed at the repository root')

    def tracked(path):
        return versions.tracked_file(checkout, commit, path.relative_to(checkout).as_posix())

    for i in range(1, len(parts)):
        if not tracked(source.joinpath(*parts[:i], '__init__.py')):
            raise ExecutionError('Task module is not a tracked package in the selected repository')
    stem = source.joinpath(*parts)
    # Python prefers a package with __init__.py to a same-named .py file.
    if (stem / '__init__.py').exists():
        valid = tracked(stem / '__init__.py') and tracked(stem / '__main__.py')
    else:
        valid = tracked(stem.with_suffix('.py'))
    if not valid:
        raise ExecutionError('Task module is not a tracked entry point in the selected repository')


def campaign_outputs(campaigns):
    return tuple(output_directory(task['command']) for _, config in campaigns
                 for task in config['tasks'])


def persisted_outputs(root, row, plan_cache=None):
    """Monitor commanded and frozen planned roots, including newly made plans.

    Reuse the derived roots while an immutable plan file has the same metadata;
    do not reread large scientific manifests on every disk-protection cycle.
    """
    state = read_json(root / 'execution.json')
    if (state.get('job_id') != row['job_id'] or state.get('git_commit') != row['git_commit']
            or state.get('repository') != row['repository'] or state.get('version') != 1):
        raise ExecutionError('Invalid persisted execution identity')
    cache = {} if plan_cache is None else plan_cache
    outputs = []
    for i, campaign in enumerate(state['campaigns'], 1):
        directory = root / f'campaign-{i:03d}'
        config = json_object(read_private(directory / 'campaign.json', MAX_JSON_BYTES))
        commands = tuple(command_key(task['command']) for task in config['tasks'])
        outputs.extend(output_directory(cmd) for cmd in commands)
        path = directory / 'run' / 'campaign_plan.json'
        try:
            info = path.lstat()
        except FileNotFoundError:
            if (path in cache or campaign['status'] == 'success'
                    or (directory / 'run' / 'campaign_state.json').exists()):
                raise ExecutionError('Frozen campaign plan disappeared')
            continue  # Campaign not yet planned.
        key = (info.st_dev, info.st_ino, info.st_mode, info.st_size,
               info.st_mtime_ns, info.st_ctime_ns, commands)
        if path not in cache or cache[path][0] != key:
            frozen = json_object(read_private(path, 256 * MAX_JSON_BYTES))
            planned = plan_outputs(commands, frozen)
            if path in cache and planned != cache[path][1]:
                raise ExecutionError('Frozen campaign output roots changed')
            cache[path] = (key, planned)
        for output in cache[path][1]:
            outputs.append(canonical_output(output))
    return tuple(dict.fromkeys(outputs))


def job_disk_violation(args, state, outputs):
    return disk_violation(state, outputs, args.disk_max_used_percent, args.disk_min_free_gib)


def approved_campaigns(snapshot, row, versions, checkout, commit, protected, results_file, environment=None):
    """Check all commands and output paths before campaign planning."""
    if any(row[key] != value for key, value in read_snapshot(snapshot).items()):
        raise ExecutionError('Submission changed')
    spec = manifest(read_private(snapshot / 'job.json', MAX_JSON_BYTES))

    defaults = dict(environment or {}, JOB_ID=row['job_id'], RESULTS_FILE=str(results_file))
    result, outputs = [], []
    for name in spec['campaigns']:
        raw = json_object(read_private(snapshot / name, MAX_JSON_BYTES))

        if set(raw) - CAMPAIGN_FIELDS:
            raise ExecutionError('Invalid campaign configuration fields')
        if not valid_public_label(raw.get('name')):
            raise ExecutionError('Invalid public campaign name: expected 1–128 printable characters')
        if not isinstance(raw.get('tasks'), list) or not raw['tasks']:
            raise ExecutionError('Campaign requires a nonempty task list')
        for task in raw['tasks']:
            if not isinstance(task, dict):
                raise ExecutionError('Invalid task')
            if not valid_public_label(task.get('label')):
                raise ExecutionError('Invalid public task label: expected 1–128 printable characters')
            command = command_key(task.get('command'))
            validate_module(command[3], versions, checkout, commit)
            args = tuple(expand_argument(value, defaults) for value in command[4:])
            command = command_key(list((*command[:4], *args)))
            try:
                path = output_directory(command)
            except ValueError as error:
                raise ExecutionError(str(error)) from error
            if any(overlaps(path, other) for other in (*protected, *outputs)):
                raise ExecutionError('Output overlaps control files or another task output')
            outputs.append(path)
            task['command'] = list(command)
        result.append((name, raw))
    return result


def child_env():
    env = controller_environment()
    env.pop('HERMINE_RESULTS_FILE', None)
    return env


def worker(directory, fd):
    """Persist the campaign exit even when the job supervisor is no longer alive."""
    try:
        spec = read_json(directory / 'attempt.json')
        try:
            env = child_env()
            env['HERMINE_RESULTS_FILE'] = spec['results_file']
            child = subprocess.Popen(spec['command'], cwd=spec['cwd'], env=env,
                                     stdin=subprocess.DEVNULL, pass_fds=(fd,))
            code = child.wait()
        except (OSError, StateError, ValueError, KeyError, TypeError) as error:
            print(f'Campaign launch unavailable: {error}', flush=True)
            record(directory / 'errors.json', [exception_entry(error)])
            code = 2
        write_json_atomic(directory / 'exit.json', {'exit_code': code, 'finished_at': utc_now()})
    finally:
        os.close(fd)
    return 0


class Execution:
    def __init__(self, root, job, commit, checkout, campaigns, *,
                 repository, source_root):
        self.root, self.job, self.commit, self.checkout = root, job, commit, checkout
        self.repository, self.source_root = repository, source_root
        private_directory(root)
        self.path = root / 'execution.json'
        self.campaigns = campaigns
        if self.path.exists():
            self.state = read_json(self.path)
            if (self.state.get('version') != 1 or self.state.get('job_id') != job
                    or self.state.get('git_commit') != commit
                    or self.state.get('repository') != repository
                    or self.state.get('source_root') != source_root
                    or [r['name'] for r in self.state['campaigns']] != [n for n, _ in campaigns]):
                raise ExecutionError('Execution state does not match submission')
        else:
            self.state = dict(version=1, job_id=job, git_commit=commit,
                              repository=repository, source_root=source_root,
                              process_token=uuid.uuid4().hex,
                              campaigns=[dict(name=n, status='pending', attempts=0, active=None,
                                              last_exit_code=None) for n, _ in campaigns])
        for i, (_, config) in enumerate(campaigns):
            directory = self.directory(i)
            private_directory(directory)
            path = directory / 'campaign.json'
            if path.exists():
                if json_object(read_private(path, MAX_JSON_BYTES)) != config:
                    raise ExecutionError('Normalized campaign changed')
            else:
                if self.path.exists():
                    raise ExecutionError('Missing normalized campaign')
                write_json_atomic(path, config)
        if not isinstance(self.state.get('process_token'), str) or not re.fullmatch(r'[0-9a-f]{32}', self.state['process_token']):
            raise ExecutionError('Invalid persisted job process token')
        self.save()
        self.children = []

    def directory(self, i):
        return self.root / f'campaign-{i+1:03d}'

    def save(self):
        self.state['updated_at'] = utc_now()
        write_json_atomic(self.path, self.state)

    def launch(self, i):
        row = self.state['campaigns'][i]
        if row['attempts'] >= 1 + MAX_SUPERVISOR_RESTARTS:
            row['status'] = 'failed'
            self.save()
            return
        directory = self.directory(i)
        attempt = directory / 'attempts' / uuid.uuid4().hex
        attempt.mkdir(mode=0o700, parents=True)
        fd = acquire(attempt / 'attempt.lock')
        try:
            command = [sys.executable, '-u', '-m', 'hermine.orchestrator',
                       '_campaign', str(directory / 'campaign.json'), str(directory / 'run'),
                       str(self.checkout), self.source_root, str(self.root / 'runtime.json')]
            spec = dict(command=command, cwd=str(CONTROLLER),
                        results_file=str(self.root / 'results.json'))
            write_json_atomic(attempt / 'attempt.json', spec)
            row.update(status='running', active=attempt.name, attempts=row['attempts']+1)
            self.save()
            with (attempt / 'supervisor.log').open('ab') as stream:
                try:
                    child = subprocess.Popen([sys.executable, '-u', '-m', 'hermine.orchestrator', '_worker',
                                              str(attempt), str(fd)], cwd=CONTROLLER,
                                             env=dict(child_env(), **{PROCESS_TOKEN: self.state['process_token']}),
                                             stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                             start_new_session=True, pass_fds=(fd,))
                    self.children.append(child)
                except OSError as error:
                    record(attempt / 'errors.json', [exception_entry(error)])
                    write_json_atomic(attempt / 'exit.json', dict(exit_code=2, finished_at=utc_now()))
            print(f"{self.job}: campaign {i+1}, supervisor attempt {row['attempts']}", flush=True)
        finally:
            os.close(fd)  # Do not unlock the inherited open file description.

    def step(self):
        """Return terminal job state or None; never reset scientific retry budgets."""
        self.children = [p for p in self.children if p.poll() is None]
        for i, row in enumerate(self.state['campaigns']):
            if row['status'] == 'success':
                continue
            if row['status'] in ('failed', 'interrupted', 'cancelled'):
                return row['status']
            if row['active'] is None:
                # A surviving external supervisor holds the campaign lock.
                if not busy(self.directory(i) / 'run' / '.task.lock'):
                    self.launch(i)
                return None
            if not re.fullmatch(r'[0-9a-f]{32}', row['active']):
                raise ExecutionError('Invalid attempt ID')
            attempt = self.directory(i) / 'attempts' / row['active']
            if busy(attempt / 'attempt.lock'):
                return None
            receipt = attempt / 'exit.json'
            code = read_json(receipt)['exit_code'] if receipt.exists() else None
            if code is not None and type(code) is not int:
                raise ExecutionError('Invalid supervisor exit receipt')
            row.update(active=None, last_exit_code=code)
            state_path = self.directory(i) / 'run/campaign_state.json'
            campaign = read_json(state_path) if state_path.exists() else {}
            if code == 0:
                row['status'] = 'success' if campaign.get('status') == 'success' else 'failed'
            elif code == 130 and campaign.get('status') != 'paused':
                row['status'] = 'interrupted'
            elif code in (None, 3, 130) or (code is not None and code < 0):
                # Supervisor lost, lock contention or pause: resume the existing campaign state.
                row['status'] = 'pending'
                if code == 3:
                    row['attempts'] -= 1
            else:
                row['status'] = 'failed'  # Campaign already exhausted scientific retries or rejected the plan.
            self.save()
            if row['status'] == 'success':
                continue
            if row['status'] in ('failed', 'interrupted', 'cancelled'):
                return row['status']
            return None
        return 'success'

    def progress(self):
        return job_progress(self.root, self.state)


def job_progress(root, state):
    """Publish operational counts only, never raw logs/paths or task manifests."""
    rows = []
    for i, row in enumerate(state['campaigns']):
        path = (root / f'campaign-{i+1:03d}') / 'run/reports/progress.json'
        public = {key: row[key] for key in ('name', 'status', 'attempts')}
        public.update(planned_units=None, successful_units=None, tasks=[])
        try:
            raw = read_json(path)['campaign']
            tasks = []
            for task in raw['tasks']:
                label = task['label']
                if not valid_public_label(label):
                    raise ValueError
                status = task['status']
                if status not in ('pending', 'running', 'waiting_lock', 'retry_wait', 'success',
                                  'failed', 'configuration_error', 'interrupted'):
                    raise ValueError
                if row['status'] == 'cancelled' and status in ('pending', 'running', 'waiting_lock', 'retry_wait'):
                    status = 'cancelled'
                counts = {k: task[k] for k in ('planned_units', 'observed_successful_units',
                                               'attempts', 'failed_attempts')}
                if any(type(n) is not int or n < 0 for n in counts.values()):
                    raise ValueError
                if counts['observed_successful_units'] > counts['planned_units']:
                    raise ValueError
                tasks.append(dict(label=label, status=status, **counts))
            public.update(planned_units=sum(t['planned_units'] for t in tasks),
                          successful_units=sum(t['observed_successful_units'] for t in tasks), tasks=tasks)
        except (StateError, KeyError, TypeError, ValueError):
            pass
        rows.append(public)
    total = sum(r['planned_units'] or 0 for r in rows)
    done = sum(r['successful_units'] or 0 for r in rows)
    complete_denominator = all(r['planned_units'] is not None for r in rows)
    return dict(version=1, job_id=state['job_id'], repository=state['repository'],
                git_commit=state['git_commit'], updated_at=utc_now(),
                campaigns=rows, known_planned_units=total, successful_units=done,
                progress_fraction=done/total if complete_denominator and total else None)


def progress_markdown(report):
    lines = ['# HERMINE — Job progress', '', f"Job: {report['job_id']}",
             f"Repository: {report['repository']}",
             f"Commit: {report['git_commit']}", '',
             '| Campaign | Status | Successful / planned units |', '| --- | --- | --- |']
    for row in report['campaigns']:
        lines.append(f"| {markdown_text(row['name'])} | {row['status']} | {row['successful_units']} / {row['planned_units']} |")
    return ('\n'.join(lines)+'\n').encode()


def save_progress(execution):
    write_json_atomic(execution.root / 'progress.json', execution.progress())


def cancellation_requested(queue_root, job):
    return 'cancel_requested_at' in JobQueue(queue_root).rows[job]


def cancel_run(queue_root, root, job, *, children=()):
    """Stop only this job, without reopening its pinned scientific runtime."""
    path = root / 'execution.json'
    state = read_json(path)
    if state.get('job_id') != job or state.get('version') != 1:
        raise ExecutionError('Invalid execution state during cancellation')
    row = JobQueue(queue_root).rows[job]
    if row['status'] != 'running' or 'cancel_requested_at' not in row:
        raise ExecutionError('No pending cancellation')
    if not stop_processes(root, state.get('process_token'), urgent=row.get('cancel_reason') == 'disk_pressure'):
        print(f'{job}: cancellation pending; a process or inherited lock remains active',
              flush=True)
        return 3
    # Reap directly owned supervisor wrappers as well as verifying the
    # detached scientific processes and inherited locks.
    for child in children:
        try:
            child.wait(timeout=1)
        except subprocess.TimeoutExpired:
            print(f'{job}: cancellation pending; supervisor has not exited', flush=True)
            return 3
    for row in state['campaigns']:
        if row['status'] not in ('success', 'failed', 'interrupted'):
            row.update(status='cancelled', active=None)
    state['updated_at'] = utc_now()
    write_json_atomic(path, state)
    write_json_atomic(root / 'progress.json', job_progress(root, state))
    with locked_queue(queue_root) as queue:
        queue.transition(job, 'cancelled', expected='running')
    print(f'{job}: cancelled', flush=True)
    return 0


def defer_for_disk(queue_root, job, violation):
    print(f'{job}: launch deferred by disk protection: {violation}', flush=True)
    with locked_queue(queue_root) as queue:
        queue.mark_disk_blocked(job, violation)
    return 3


def cancel_for_disk(queue_root, root, job, violation, *, children=()):
    """Reuse durable cancellation; try to stop even if local storage is full."""
    print(f'{job}: disk protection triggered: {violation}', flush=True)
    try:
        with locked_queue(queue_root) as queue:
            queue.request_cancel(job, reason='disk_pressure', disk_guard=violation)
    except (OSError, TaskLockedError):
        # No additional scientific launches are allowed when persistence
        # fails. Attempt emergency interruption before retrying the journal.
        state = read_json(root / 'execution.json')
        if state.get('job_id') != job or state.get('version') != 1:
            raise ExecutionError('Invalid execution state during disk protection')
        stop_processes(root, state.get('process_token'), urgent=True)
        try:
            with locked_queue(queue_root) as queue:
                queue.request_cancel(job, reason='disk_pressure', disk_guard=violation)
        except (OSError, TaskLockedError):
            print(f'{job}: disk cancellation could not be persisted; inspect storage', flush=True)
            return 3
    return cancel_run(queue_root, root, job, children=children)


def disk_preflight(args, state, outputs, queue_root, run_root, row):
    violation = job_disk_violation(args, state, outputs)
    if violation is None:
        return None
    if row['status'] == 'preparing':
        return defer_for_disk(queue_root, row['job_id'], violation)
    return cancel_for_disk(queue_root, run_root, row['job_id'], violation)


def prepare_runtime(state, root, row, versions, checkout, commit):
    """Select, provision or reopen the frozen runtime of a job."""
    runtime_file = root / 'runtime.json'

    if runtime_file.exists() or runtime_file.is_symlink():
        return verify_runtime(load_runtime(runtime_file))

    if row['status'] == 'running' or (root / 'execution.json').exists():
        raise PythonRuntimeError('Missing frozen scientific runtime')

    if not versions.tracked_file(checkout, commit, PROJECT_FILENAME):
        raise ExecutionError(
            'Pinned scientific repository has no tracked pyproject.toml'
        )

    content = (checkout / PROJECT_FILENAME).read_bytes()

    try:
        runtime = ensure_environment(state, content)
    except DependencyError as error:
        raise ExecutionError(str(error)) from error

    return freeze_runtime(root, runtime)


def run(args):
    state = args.state_dir.expanduser().resolve()
    spool, queue_root, version_root, runs = (state / name for name in ('inbox', 'queue', 'versions', 'runs'))
    roots = [spool, queue_root, version_root, runs]
    resolved = [p.resolve() for p in roots]
    if any(overlaps(a, b) for i, a in enumerate(resolved) for b in resolved[i+1:]):
        raise ExecutionError('Control directories must be disjoint')
    environment_path = args.environment
    environment = load_environment(environment_path.expanduser() if environment_path else None)
    registry = RepositoryRegistry(state, args.repositories, args.git_timeout_s)
    private_directory(runs)
    protected = [*resolved, *registry.protected, CONTROLLER]
    protected.append(state)  # includes the permanent service lock
    if args.config:
        protected.append(args.config.expanduser().resolve())
    if environment_path:
        protected.append(environment_path.expanduser().resolve())
    with task_lock(runs):
        plan_cache = {}
        local_queue = JobQueue(queue_root)
        active = local_queue.active()
        candidate = active or next(iter(local_queue.waiting()), None)
        if candidate is not None:
            job = candidate['job_id']
            if candidate['status'] == 'running':
                if 'cancel_requested_at' in candidate:
                    return cancel_run(queue_root, runs / job, job)
                try:
                    outputs = persisted_outputs(runs / job, candidate, plan_cache)
                except (StateError, InvalidJob, OSError, ValueError, KeyError, TypeError):
                    outputs = None  # Fail closed if normalized outputs cannot be verified.
                violation = job_disk_violation(args, state, outputs)
                if violation is not None:
                    return cancel_for_disk(queue_root, runs / job, job, violation)
            else:
                violation = job_disk_violation(args, state, ())
                if violation is not None:
                    return defer_for_disk(queue_root, job, violation)
        with locked_queue(queue_root) as queue:
            row = queue.active()
            if row is None or row['status'] == 'preparing':
                try:
                    prepared = prepare(queue, spool, registry)
                except UnapprovedRef as error:
                    # prepare already persisted a permanent rejection.
                    if candidate is not None:
                        record_preparation(runs / candidate['job_id'], error)
                    raise
                except VersionError as error:
                    active = queue.active()
                    if active is not None and active['status'] == 'preparing':
                        record_preparation(runs / active['job_id'], error)
                        failures = queue.preparation_failed(active['job_id'])
                        print(f"{active['job_id']}: Git preparation failure {failures}/{MAX_PREPARATION_FAILURES}", flush=True)
                    raise
                if prepared is None:
                    print('No waiting job')
                    return 0
                job, commit, checkout = prepared
                row = queue.rows[job]
                versions = registry.select(row)
            elif row['status'] == 'running':
                job, commit = row['job_id'], row['git_commit']
                versions = registry.select(row)
                with task_lock(version_root):
                    checkout = versions.ensure(commit)
            else:
                raise ExecutionError('Unexpected active job state')
        try:
            frozen = frozen_environment(runs / job, environment)
            campaigns = approved_campaigns(
                spool / job, row, versions, checkout, commit,
                protected, runs / job / 'results.json', frozen,
            )
            outputs = campaign_outputs(campaigns)
            blocked = disk_preflight(args, state, outputs, queue_root, runs / job, row)
            if blocked is not None:
                return blocked
            prepare_runtime(
                state, runs / job, row, versions, checkout, commit
            )
            # Provisioning can consume local storage; check again before
            # creating or starting any scientific execution.
            blocked = disk_preflight(args, state, outputs, queue_root, runs / job, row)
            if blocked is not None:
                return blocked
            execution = Execution(
                runs / job, job, commit, checkout, campaigns,
                repository=row['repository'],
                source_root=versions.source_root,
            )
        except (ProvisioningError, PythonRuntimeError, VersionError) as error:
            if row['status'] == 'preparing':
                record_preparation(runs / job, error)
                with locked_queue(queue_root) as queue:
                    failures = queue.preparation_failed(job)
                print(f'{job}: preparation failure {failures}/{MAX_PREPARATION_FAILURES}', flush=True)
            raise
        except (ExecutionError, InvalidJob, ValueError) as error:
            if row['status'] == 'preparing':
                record_preparation(runs / job, error)
                with locked_queue(queue_root) as queue:
                    queue.transition(job, 'rejected', expected='preparing')
            raise

        if row['status'] == 'preparing':
            with locked_queue(queue_root) as queue:
                queue.transition(job, 'running', expected='preparing')

        paused = False
        def pause(*_):
            nonlocal paused
            paused = True
        signal.signal(signal.SIGINT, pause)
        signal.signal(signal.SIGTERM, pause)
        next_report = 0.
        while not paused:
            if cancellation_requested(queue_root, job):
                return cancel_run(queue_root, execution.root, job, children=execution.children)
            try:
                monitored = persisted_outputs(execution.root, row, plan_cache)
            except (StateError, InvalidJob, OSError, ValueError, KeyError, TypeError):
                monitored = None  # Fail closed if normalized or frozen paths cannot be verified.
            violation = job_disk_violation(args, state, monitored)
            if violation is not None:
                return cancel_for_disk(queue_root, execution.root, job, violation, children=execution.children)
            status = execution.step()
            if status or time.monotonic() >= next_report:
                save_progress(execution)
                next_report = time.monotonic() + args.report_interval_s
            if status:
                if status == 'success':
                    # Freeze before making success visible to the independent publisher.
                    report_result(execution.root, job, None, args.max_results_bytes, args.timeout_s)
                with locked_queue(queue_root) as queue:
                    cancel = 'cancel_requested_at' in queue.rows[job]
                    if not cancel:
                        queue.transition(job, status, expected='running')
                if cancel:
                    return cancel_run(queue_root, execution.root, job, children=execution.children)
                print(f'{job}: {status}', flush=True)
                return 0 if status == 'success' else 1
            time.sleep(min(args.check_interval_s, DISK_CHECK_INTERVAL_S))
        print(f'{job}: supervision paused; campaign may still be running', flush=True)
        return 130


def execute(args):
    try:
        return run(args)
    except TaskLockedError:
        print('Execution or queue locked', flush=True)
        return 3
    except (StateError, VersionError, InvalidJob, OSError, ValueError, TypeError, KeyError) as error:
        print(str(error) if isinstance(error, (ExecutionError, VersionError, PythonRuntimeError, ProvisioningError)) else 'Execution unavailable; check local configuration/state', flush=True)
        return 2
