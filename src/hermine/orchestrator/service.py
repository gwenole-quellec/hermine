"""Receive jobs, supervise the executor and publish progress."""

import hashlib
import json
import math
import subprocess
import sys
import threading
import time

from hermine.common.state import StateError, task_lock
from hermine.common.webdav import WebDAVError, load_webdav_config, publish_files
from hermine.diagnostics.snapshot import collect_snapshot
from hermine.orchestrator.jobs.acquisition import scan
from hermine.orchestrator.jobs.control import CANCEL_INTERVAL_S
from hermine.orchestrator.jobs.environment import load_environment
from hermine.orchestrator.jobs.errors import job_errors
from hermine.orchestrator.jobs.execution import (child_env, job_disk_violation, persisted_outputs,
                                         progress_markdown)
from hermine.orchestrator.jobs.inbox import InvalidJob, JobInbox, json_object, private_directory
from hermine.orchestrator.jobs.queue import JobQueue, locked_queue, publish_status, read_private
from hermine.orchestrator.jobs.removal import JobRemoval
from hermine.orchestrator.jobs.results import report_result
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.resources import DISK_CHECK_INTERVAL_S
from hermine.orchestrator.runtime.repositories import RepositoryRegistry


class Service:
    def __init__(self, args):
        self.args = args
        self.stop = threading.Event()
        self.admission_needed = threading.Event()
        self.admission_needed.set()
        self.config = load_webdav_config(args.config)
        environment = load_environment(args.environment)
        self.diagnostic_directories = {
            label: environment[key]
            for label, key in (('Artifacts', 'ARTIFACTS_DIR'), ('Models', 'MODELS_DIR'))
            if environment.get(key)
        }
        self.root = args.state_dir.expanduser().resolve()
        private_directory(self.root)
        self.spool, self.queue, self.versions, self.runs, self.lock = (
            self.root / name for name in ('inbox', 'queue', 'versions', 'runs', 'service'))
        for path in (self.spool, self.queue, self.versions, self.runs, self.lock):
            private_directory(path)
        registry = RepositoryRegistry(self.root, args.repositories, args.git_timeout_s)
        self.removal = JobRemoval(
            self.root, environment, [CONTROLLER, *registry.protected,
                                     *(p.resolve() for p in (args.config, args.environment) if p)])
        self.removal_lock = threading.Lock()
        # Only the inbox thread replaces this snapshot; the publisher reads it.
        self.remote_jobs = {}
        self.publication_generations = {}
        self.sent = {}
        self.results = set()
        self.next_cancel_check = 0.
        self.pending_cancel = None
        self.disk_paths = None

    def scan_once(self):
        try:
            inbox = JobInbox(self.config, self.args.timeout_s)
            job_ids = inbox.list_jobs()
            # Keep the last successful listing on a network failure. A new
            # generation means a directory has appeared or been restored.
            previous = self.remote_jobs
            generation = object()
            self.remote_jobs = {job: previous[job] for job in job_ids if job in previous}
            rows = JobQueue(self.queue).rows
            listings = {}
            counts = scan(inbox, self.spool, job_ids=job_ids, rows=rows, listings=listings)
            # Do not publish into a conflicting or unverified submission.
            # Missing status can also mean a directory was restored in place.
            self.remote_jobs = {job: (previous.get(job, generation)
                                      if 'status.json' in files else generation)
                                for job, files in listings.items()}
            print('Inbox:', json.dumps(counts, sort_keys=True), flush=True)
            # Do not destroy anything while a remote submission is incomplete
            # or unavailable: it might declare a dependency.
            if not any(counts[k] for k in ('incomplete', 'rejected', 'errors')):
                self.removal.poll(inbox, job_ids, JobQueue(self.queue).rows, self.removal_lock,
                                  listings=listings)
        except WebDAVError as error:
            print(f'Inbox unavailable ({error}); local queue retained', flush=True)
        except (StateError, InvalidJob, OSError, ValueError):
            print('Inbox unavailable; local queue retained', flush=True)
        finally:
            # Even a partially successful scan can have committed snapshots.
            self.admission_needed.set()

    def publish_diagnostics(self):
        """Collect and publish a fresh snapshot without reading the remote inbox."""
        if self.stop.is_set():
            return
        try:
            report = collect_snapshot(self.diagnostic_directories)
            data = (json.dumps(report, indent=4, ensure_ascii=False,
                               allow_nan=False) + '\n').encode('utf-8')
            if not self.stop.is_set():
                publish_files([('diagnostics.json', data, 'application/json')],
                              **self.config, timeout_s=self.args.timeout_s)
                print('Diagnostics published', flush=True)
        except Exception as error:
            # Optional monitoring must not terminate the diagnostics worker.
            # Do not print exception messages containing local paths.
            print(f'Diagnostics unavailable ({type(error).__name__})', flush=True)

    def periodic_loop(self, action, interval):
        deadline = time.monotonic()

        while not self.stop.is_set():
            action()

            deadline += interval
            now = time.monotonic()

            # Skip missed deadlines without shifting the original cadence.
            if deadline < now:
                deadline += math.ceil(
                    (now - deadline) / interval
                ) * interval

            self.stop.wait(max(0., deadline - time.monotonic()))

    def inbox_loop(self):
        self.periodic_loop(self.scan_once, self.args.poll_interval_s)

    def diagnostics_loop(self):
        self.periodic_loop(self.publish_diagnostics, self.args.diagnostics_interval_s)

    def admit(self):
        if not self.admission_needed.is_set():
            return
        self.admission_needed.clear()
        try:
            with locked_queue(self.queue) as queue:
                counts = queue.admit(self.spool)
            print('Queue:', json.dumps(counts, sort_keys=True), flush=True)
        except (StateError, InvalidJob, OSError, ValueError):
            self.admission_needed.set()
            print('Queue admission deferred', flush=True)

    def statuses(self):
        # queue.json is replaced atomically. Read a consistent snapshot without
        # blocking the executor (or holding its lock across network requests).
        return list(JobQueue(self.queue).statuses())

    def send_changed(self, key, data, send):
        digest = hashlib.sha256(data).digest()
        if self.sent.get(key) != digest:
            send()
            self.sent[key] = digest

    def record_cancel(self):
        # A transient local queue lock must not require another remote GET.
        # The publication thread stores the request; the service retries
        # persistence locally on its ordinary executor-supervision cycle.
        job = self.pending_cancel
        if job is None:
            return
        try:
            with locked_queue(self.queue) as queue:
                if queue.request_cancel(job):
                    print(f'{job}: cancellation requested', flush=True)
        except (StateError, OSError, ValueError):
            return
        self.pending_cancel = None

    def poll_cancel(self, rows):
        """At most one remote read per 15 minutes, solely for a running job."""
        if self.stop.is_set() or self.pending_cancel is not None:
            return
        row = next((r for r in rows if r['status'] == 'running'
                    and 'cancel_requested_at' not in r), None)
        if row is None:
            return
        now = time.monotonic()
        if now < self.next_cancel_check:
            # At the normal 900-second publication cadence, avoid skipping an
            # entire cycle because of slight differences in scheduling.
            if self.args.report_interval_s < CANCEL_INTERVAL_S:
                return
            if self.stop.wait(self.next_cancel_check - now):
                return
            # The job may have finished during that local wait.
            try:
                row = next((r for r in self.statuses() if r['status'] == 'running'
                            and 'cancel_requested_at' not in r), None)
            except (StateError, OSError, ValueError):
                return
            if row is None:
                return
        self.next_cancel_check = time.monotonic() + CANCEL_INTERVAL_S
        job = row['job_id']
        try:
            data = JobInbox(self.config, self.args.timeout_s).read_json(job, 'cancel.json')
            if data is not None and json_object(data) == {}:
                self.pending_cancel = job
            elif data is not None:
                print(f'{job}: invalid cancel.json (expected an empty JSON object)', flush=True)
        except (WebDAVError, InvalidJob, OSError, ValueError):
            print(f'{job}: cancellation check unavailable', flush=True)

    def publish_once(self):
        try:
            rows = self.statuses()
        except (StateError, OSError, ValueError):
            print('Queue status unavailable', flush=True)
            return
        self.poll_cancel(rows)
        with self.removal_lock:
            try:
                # The inbox worker may have removed jobs during poll_cancel.
                rows = self.statuses()
            except (StateError, OSError, ValueError):
                print('Queue status unavailable', flush=True)
                return
            for row in rows:
                if self.stop.is_set():
                    break
                self.publish_row(row)

    def publish_row(self, row):
        if row['status'] == 'removed':
            return  # The removal protocol owns the final acknowledgement.
        job = row['job_id']
        generation = self.remote_jobs.get(job)
        if generation is None:
            return
        if self.publication_generations.get(job) is not generation:
            self.sent.pop((job, 'status'), None)
            self.sent.pop((job, 'progress'), None)
            self.sent.pop((job, 'errors'), None)
            self.results.discard(job)
            self.publication_generations[job] = generation
        try:
            data = json.dumps(row, sort_keys=True).encode()
            self.send_changed((job, 'status'), data,
                              lambda: publish_status(self.config, row, self.args.timeout_s))
        except WebDAVError as error:
            print(f'{job}: status publication unavailable ({error})', flush=True)
        except (StateError, OSError, ValueError):
            print(f'{job}: status publication unavailable', flush=True)
        try:
            path = self.runs / job / 'progress.json'
            if path.exists():
                private_directory(path.parent)
                data = read_private(path, 8 * 1024 * 1024)
                report = json_object(data)
                if (report.get('job_id') != job or report.get('git_commit') != row.get('git_commit')
                        or report.get('repository') != row['repository']):
                    raise ValueError('Progress does not match job')
                md = progress_markdown(report)
                target = dict(self.config, report_root=self.config['report_root'] + '/' + job)
                self.send_changed((job, 'progress'), data,
                                  lambda: publish_files([('progress.json', data, 'application/json'),
                                                         ('progress.md', md, 'text/markdown')],
                                                        **target, timeout_s=self.args.timeout_s))
        except WebDAVError as error:
            print(f'{job}: progress publication unavailable ({error})', flush=True)
        except (StateError, OSError, ValueError, KeyError, TypeError):
            print(f'{job}: progress publication unavailable', flush=True)
        try:
            report = job_errors(self.runs / job, row)
            if report is not None:
                data = (json.dumps(report, indent=4, ensure_ascii=False) + '\n').encode('utf-8')
                target = dict(self.config, report_root=self.config['report_root'] + '/' + job)
                self.send_changed((job, 'errors'), data,
                                  lambda: publish_files([('errors.json', data, 'application/json')],
                                                        **target, timeout_s=self.args.timeout_s))
        except Exception as error:
            # Optional error reporting is independent of scientific state
            # and the publication of status, progress and results.
            print(f'{job}: error publication unavailable ({type(error).__name__})', flush=True)
        if row['status'] == 'success' and job not in self.results:
            root = self.runs / job
            # The executor freezes the export before committing success.
            # No active scientific writer exists for a successful job.
            if any((root / name).exists() or (root / name).is_symlink()
                   for name in ('results.json', 'results.export.json', 'results_publication.json')):
                status = report_result(root, job, self.config, self.args.max_results_bytes,
                                       self.args.timeout_s, republish=True)
                if status == 'published':
                    self.results.add(job)

    def publication_loop(self):
        self.periodic_loop(self.publish_once, self.args.report_interval_s)

    def protect_running_job(self, row):
        """Check storage even if the executor has died but its workers live."""
        if row is None or row['status'] != 'running' or 'cancel_requested_at' in row:
            self.disk_paths = None
            return
        job = row['job_id']
        key = (job, row.get('git_commit'))
        if self.disk_paths is None or self.disk_paths[0] != key:
            try:
                outputs = persisted_outputs(self.runs / job, row)
                self.disk_paths = (key, outputs)
            except (StateError, InvalidJob, OSError, ValueError, KeyError, TypeError):
                outputs = None
        else:
            outputs = self.disk_paths[1]
        violation = job_disk_violation(self.args, self.root, outputs)
        if violation is not None:
            try:
                with locked_queue(self.queue) as queue:
                    if queue.request_cancel(job, reason='disk_pressure', disk_guard=violation):
                        print(f'{job}: disk protection triggered: {violation}', flush=True)
            except (StateError, OSError):
                # If state storage itself cannot be written, the executor
                # independently detects the condition and attempts to stop.
                print(f'{job}: disk cancellation could not yet be persisted', flush=True)
        return violation

    def executor_command(self):
        args = self.args
        cmd = [sys.executable, '-u', '-m', 'hermine.orchestrator', '_execute']
        for key, value in (('state-dir', self.root), ('config', args.config),
                           ('check-interval-s', args.check_interval_s), ('report-interval-s', args.report_interval_s),
                           ('timeout-s', args.timeout_s), ('git-timeout-s', args.git_timeout_s),
                           ('max-results-bytes', args.max_results_bytes),
                           ('disk-max-used-percent', args.disk_max_used_percent),
                           ('disk-min-free-gib', args.disk_min_free_gib)):
            cmd.extend(('--' + key, str(value)))
        if args.environment:
            cmd.extend(('--environment', str(args.environment)))
        if args.repositories:
            cmd.extend(('--repositories', str(args.repositories)))
        return cmd

    def run(self):
        with task_lock(self.lock):
            self.admit()  # Resume local jobs even if WebDAV is offline.
            threads = [threading.Thread(target=target, daemon=True) for target in
                       (self.inbox_loop, self.publication_loop, self.diagnostics_loop)]
            for thread in threads:
                thread.start()
            child, previous_job, retry_at = None, None, 0.
            urgent_restart = None
            print('HERMINE service started', flush=True)
            try:
                while not self.stop.is_set():
                    if not all(thread.is_alive() for thread in threads):
                        raise RuntimeError('Cloud worker stopped unexpectedly')
                    self.record_cancel()
                    self.admit()
                    if child is not None and child.poll() is not None:
                        print(f'Executor exited ({child.returncode})', flush=True)
                        retry_at = time.monotonic() + self.args.retry_interval_s
                        child = None
                    disk_detected = None
                    try:
                        queue = JobQueue(self.queue)
                        disk_detected = self.protect_running_job(queue.active())
                    except (StateError, OSError, ValueError):
                        print('Disk protection check deferred', flush=True)
                    if child is None:
                        try:
                            queue = JobQueue(self.queue)
                            row = queue.active() or next(iter(queue.waiting()), None)
                            cancellation = ((row['job_id'], row['cancel_requested_at'])
                                            if row is not None and 'cancel_requested_at' in row else None)
                            if cancellation is None and disk_detected is not None and row is not None and row['status'] == 'running':
                                cancellation = (row['job_id'], 'unpersisted_disk_pressure')
                            urgent = cancellation is not None and cancellation != urgent_restart
                            if row is not None and (urgent or row['job_id'] != previous_job
                                                    or time.monotonic() >= retry_at):
                                previous_job = row['job_id']
                                if urgent:
                                    urgent_restart = cancellation
                                child = subprocess.Popen(self.executor_command(), cwd=CONTROLLER,
                                                         env=child_env(), stdin=subprocess.DEVNULL)
                        except (StateError, OSError, ValueError):
                            retry_at = time.monotonic() + self.args.retry_interval_s
                            print('Executor start deferred', flush=True)
                    self.stop.wait(min(self.args.check_interval_s, DISK_CHECK_INTERVAL_S))
            finally:
                self.stop.set()
                if child is not None and child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
                # Threads have bounded individual network requests; do not
                # wait indefinitely for an entire scan on service shutdown.
                for thread in threads:
                    thread.join(timeout=1)
                print('HERMINE service stopped', flush=True)
