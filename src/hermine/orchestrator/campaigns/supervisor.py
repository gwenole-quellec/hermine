"""Supervise resumable HERMINE tasks and generate local campaign reports.

Linux only. Scientific workers survive the supervisor's exit; a new
supervisor observes the same attempt.
"""

import fcntl
import json
import math
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

from hermine.orchestrator.runtime.repositories import VersionError, overlaps, source_directory
from hermine.orchestrator.runtime.identity import runtime_environment, verify_runtime
from hermine.orchestrator.campaigns.reporting import (
    collect_progress, generate_report,
    markdown_text, render_markdown
)
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.jobs.outputs import planned_output, plan_outputs, validate_unit_outputs
from hermine.orchestrator.jobs.errors import (
    error_entry, exception_entry, extract_errors, log_errors, record, record_event,
)
from hermine.common.signatures import canonical_json, code_signature
from hermine.common.validation import valid_id, valid_public_label
from hermine.common.state import (
    StateError, TaskLockedError, read_json, task_lock, utc_now,
    write_json_atomic, write_text_atomic
)


VERSION = 1
TERMINAL = {"failed", "configuration_error", "interrupted"}

CAMPAIGN_DEFAULTS = {
    "check_interval_s": 60,
    "report_interval_s": 900,
    "retry_delay_s": 60,
    "max_retries": 3,
    "stale_after_s": 120,
    "plan_timeout_s": 300
}
CAMPAIGN_FIELDS = set(CAMPAIGN_DEFAULTS) | {"name", "tasks"}


class CampaignError(RuntimeError):
    """An invalid campaign or a conflicting persisted plan."""

    def __init__(self, message, *, task=None, diagnostics=None):
        super().__init__(message)
        self.task = task
        self.diagnostics = diagnostics


def record_campaign_error(root, error, task=None):
    task = getattr(error, 'task', None) or task
    entries = getattr(error, 'diagnostics', None)
    if not entries:
        entries = [exception_entry(error, task)]
    record_event(root / 'errors', entries)


def log(message):

    print(f"[{utc_now()}] {message}", flush=True)


def public_label(value):

    if not valid_public_label(value):
        raise CampaignError("Public labels must contain 1–128 printable characters and must not be blank")

    return value


def positive(value, name, *, zero=False):

    if type(value) not in (int, float) or not math.isfinite(value) or value < 0 or (not zero and value == 0):
        raise CampaignError(f"Invalid {name}")

    return float(value)


def load_config(path, python):
    """Normalize a trusted local configuration; never execute through a shell."""

    raw = read_json(path)

    if not isinstance(raw, dict) or set(raw) - CAMPAIGN_FIELDS:
        raise CampaignError("Invalid campaign configuration fields")

    config = {**CAMPAIGN_DEFAULTS, **raw}
    public_label(config.get("name"))

    for key in CAMPAIGN_DEFAULTS:

        if key.endswith("_s"):
            config[key] = positive(config[key], key, zero=key == "retry_delay_s")

    if type(config["max_retries"]) is not int or config["max_retries"] < 0:
        raise CampaignError("max_retries must be a non-negative integer")

    if not isinstance(config.get("tasks"), list) or not config["tasks"]:
        raise CampaignError("Declare at least one task")

    ids = set()
    labels = set()

    for task in config["tasks"]:

        if not isinstance(task, dict) or set(task) - {"id", "label", "command", "max_retries"}:
            raise CampaignError("Invalid task configuration fields")

        task_id = task.get("id")

        if not valid_id(task_id):
            raise CampaignError("Invalid local task ID")

        label = public_label(task.get("label"))

        if task_id in ids or label in labels:
            raise CampaignError("Duplicate task ID or public label")

        ids.add(task_id)
        labels.add(label)
        command = task.get("command")

        if not isinstance(command, list) or not command or any(not isinstance(x, str) or not x or "\0" in x for x in command):
            raise CampaignError("A command must be a non-empty array of strings")

        if any(x.split("=", 1)[0] in {"--plan", "--overwrite"} for x in command):
            raise CampaignError("Campaign commands must not contain --plan or --overwrite")

        # External tasks use the approved scientific runtime, not the controller.
        if command[0] in {"python", "python3"}:
            command[0] = python
        else:
            raise CampaignError("External command must select the approved Python interpreter")

        task["command"] = [x for x in command if x != "--reuse"]
        task["max_retries"] = task.get("max_retries", config["max_retries"])

        if type(task["max_retries"]) is not int or task["max_retries"] < 0:
            raise CampaignError("Task max_retries must be a non-negative integer")

    return config


def task_environment(checkout, source_root, python):
    """Import the pinned source tree in the isolated scientific environment."""
    source = source_directory(checkout, source_root)
    env = runtime_environment(python)
    env['PYTHONPATH'] = str(source)
    return env


def describe(task, timeout, checkout, source_root, python):
    """Call the shared --plan interface and freeze scientific code hashes."""

    try:

        result = subprocess.run(
            [*task["command"], "--plan"], cwd=checkout,
            env=task_environment(checkout, source_root, python),
            stdin=subprocess.DEVNULL, capture_output=True, text=True,
            timeout=timeout, check=False
        )

    except (OSError, subprocess.TimeoutExpired) as error:
        raise CampaignError(f"Cannot plan {task['id']}: {error}", task=task['id'],
                            diagnostics=[exception_entry(error, task['id'])]) from error

    if result.returncode != 0:
        # The subprocess output is private; only the structured diagnostics
        # can leave the machine. Preserve the existing local failure message.
        try:
            diagnostics = extract_errors(result.stderr[-16 * 1024 * 1024:].splitlines(),
                                         checkout, task['id'])
        except Exception:
            diagnostics = []
        raise CampaignError(f"Planning failed for {task['id']} (exit {result.returncode}): {result.stderr[-4000:]}",
                            task=task['id'],
                            diagnostics=diagnostics or [error_entry(task=task['id'])])

    try:

        plan = json.loads(result.stdout)

        if plan["version"] != 1 or plan["planning_only"] is not True:
            raise ValueError("Unsupported plan schema")

        if type(plan["n_units"]) is not int or plan["n_units"] < 1 or plan["n_units"] != len(plan["units"]):
            raise ValueError("Invalid unit count")

        root = planned_output(task["command"], plan)
        validate_unit_outputs(root, plan)

        if len({unit["id"] for unit in plan["units"]}) != plan["n_units"]:
            raise ValueError("Duplicate unit IDs")

        module = task["command"][task["command"].index("-m") + 1]
        stem = source_directory(checkout, source_root).joinpath(*module.split("."))
        entry = stem / "__main__.py" if (stem / "__init__.py").is_file() else stem.with_suffix(".py")
        if str(entry) not in plan["code_files"]:
            raise ValueError("Plan does not sign the pinned module entry point")

        return {"plan": plan, "code": code_signature(plan["code_files"])}

    except (KeyError, TypeError, ValueError, OSError, RuntimeError) as error:
        raise CampaignError(f"Invalid plan for {task['id']}: {error}", task=task['id'],
                            diagnostics=[exception_entry(error, task['id'])]) from error


def make_plan(config, root, checkout, source_root, python):

    plans = []
    roots = []

    for task in config["tasks"]:

        entry = describe(task, config["plan_timeout_s"], checkout, source_root, python)
        output = Path(entry["plan"]["output_root"])

        if overlaps(output, root) or any(overlaps(output, other) for other in roots):
            raise CampaignError("Campaign and scientific task output roots must be disjoint", task=task["id"])

        roots.append(output)
        plans.append(entry)

    result = {"version": VERSION, "configuration": config, "plans": plans}
    result["runtime"] = {"checkout": str(checkout), "source_root": source_root}
    return result


def initial_state(config):

    return {
        "version": VERSION,
        "status": "pending",
        "created_at": utc_now(),
        "updated_at": None,
        "tasks": [
            {
                "id": task["id"], "status": "pending", "attempts": 0,
                "failures": 0, "last_exit_code": None, "active_attempt": None,
                "first_started_at": None, "next_attempt_at": None
            }
            for task in config["tasks"]
        ]
    }


def acquire(path):
    """Acquire a Linux lock whose open file description may be inherited."""

    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)

    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    except BaseException:
        os.close(fd)
        raise

    return fd


def busy(path):
    """Probe without deleting or replacing the lock file."""

    if not path.exists():
        return False

    fd = acquire(path)

    if fd is None:
        return True

    os.close(fd)
    return False


def attempt_worker(directory, fd):
    """Record an exit receipt even if the original supervisor has disappeared."""

    # The lock also passes to the scientific process. If this wrapper dies,
    # a surviving child still holds it, and the next supervisor waits.
    try:

        spec = read_json(directory / "attempt.json")

        try:

            child = subprocess.Popen(
                spec["command"], cwd=spec["cwd"], stdin=subprocess.DEVNULL,
                env=task_environment(Path(spec["cwd"]), spec["source_root"], spec["python"]), pass_fds=(fd,)
            )
            # Diagnostic only: a PID is never used as proof of ownership.
            try:
                write_json_atomic(directory / "worker.json", {
                    "wrapper_pid": os.getpid(), "child_pid": child.pid,
                    "started_at": utc_now()
                })
            except OSError:
                pass

            code = child.wait()

        except (FileNotFoundError, PermissionError, VersionError) as error:
            code = 2
            record(directory / "errors.json", [exception_entry(error, directory.parent.name)])
        except OSError as error:
            code = 1
            record(directory / "errors.json", [exception_entry(error, directory.parent.name)])
        else:
            if code not in (0, 3, 130, -signal.SIGINT, -signal.SIGTERM):
                record(directory / "errors.json",
                       log_errors(directory / "worker.log", Path(spec["cwd"]), directory.parent.name))

        write_json_atomic(directory / "exit.json", {
            "exit_code": code, "finished_at": utc_now()
        })

    finally:
        os.close(fd)

    return 0


class Campaign:
    """Run ordered tasks, persist decisions and resume interrupted supervision."""

    def __init__(self, root, config, checkout, source_root, python_runtime):

        self.root = root
        self.config = config
        self.checkout, self.source_root = checkout, source_root
        self.python_runtime = python_runtime
        self.python = python_runtime["python"]
        runtime = {
            "checkout": str(checkout), "source_root": source_root
        }
        self.plan_path = root / "campaign_plan.json"
        self.state_path = root / "campaign_state.json"
        self.reports = root / "reports"
        self.children = []
        self.paused = False
        self.next_report = 0.0

        if self.plan_path.exists():

            self.frozen = read_json(self.plan_path)

            if (self.frozen.get("version") != VERSION
                    or canonical_json(self.frozen.get("configuration")) != canonical_json(config)
                    or self.frozen.get("runtime") != runtime):
                raise CampaignError("Campaign configuration changed; use a new campaign directory")

            # Revalidate the authoritative plan before observing or launching work.
            planned = plan_outputs([t["command"] for t in config["tasks"]], self.frozen)
            if any(overlaps(path, root) for path in planned):
                raise CampaignError("Campaign and scientific task output roots must be disjoint")
            for path, entry in zip(planned, self.frozen["plans"]):
                validate_unit_outputs(path, entry["plan"])

        else:

            if self.state_path.exists():
                raise CampaignError("Campaign state exists without its plan")

            self.frozen = make_plan(config, root, checkout, source_root, self.python)
            write_json_atomic(self.plan_path, self.frozen)

        self.plans = self.frozen["plans"]

        if self.state_path.exists():
            self.state = read_json(self.state_path)
        else:
            self.state = initial_state(config)

        if self.state.get("version") != VERSION or [row["id"] for row in self.state["tasks"]] != [task["id"] for task in config["tasks"]]:
            raise CampaignError("Invalid campaign state")

        self.save()

    def save(self):

        self.state["updated_at"] = utc_now()
        write_json_atomic(self.state_path, self.state)

    def request_pause(self, *_):

        self.paused = True

    def launch(self, index):

        task = self.config["tasks"][index]
        row = self.state["tasks"][index]
        frozen = self.plans[index]

        # Do not silently change the declared corpus, scientific parameters
        # or code between attempts, including tasks not yet started.
        try:

            verify_runtime(self.python_runtime)
            entry = describe(task, self.config["plan_timeout_s"], self.checkout, self.source_root, self.python)
            if canonical_json(entry) != canonical_json(frozen):
                raise CampaignError("Task plan or scientific code changed")

        except (CampaignError, StateError) as error:
            log(f"{task['id']}: {error}")
            record_campaign_error(self.root, error, task["id"])
            row.update(status="configuration_error", last_exit_code=2)
            self.save()
            return

        if self.paused:
            return

        directory = self.root / "attempts" / task["id"] / f"{row['attempts'] + 1:04d}-{uuid.uuid4().hex[:12]}"
        directory.mkdir(parents=True, mode=0o700)
        fd = acquire(directory / "attempt.lock")

        try:

            spec = {"command": [*task["command"], "--reuse"], "cwd": str(self.checkout),
                    "source_root": self.source_root, "python": self.python}
            write_json_atomic(directory / "attempt.json", spec)
            row.update(
                status="running", attempts=row["attempts"] + 1,
                active_attempt=str(directory.relative_to(self.root)), next_attempt_at=None
            )

            if row["first_started_at"] is None:
                row["first_started_at"] = utc_now()

            # Commit the attempt before spawning. A crash in this window
            # leaves a recoverable, unreceipted attempt, never a hidden one.
            self.save()

            with (directory / "worker.log").open("ab") as stream:

                try:

                    child = subprocess.Popen(
                        [sys.executable, "-u", "-m", "hermine.orchestrator", "_attempt", str(directory), str(fd)],
                        cwd=CONTROLLER, stdin=subprocess.DEVNULL, stdout=stream,
                        stderr=subprocess.STDOUT, start_new_session=True, pass_fds=(fd,)
                    )
                    self.children.append(child)

                except OSError as error:
                    record(directory / "errors.json", [exception_entry(error, task["id"])])
                    write_json_atomic(directory / "exit.json", {"exit_code": 1, "finished_at": utc_now()})

            log(f"{task['id']}: attempt {row['attempts']} launched")

        finally:
            # Do NOT explicitly unlock: the child owns the same description.
            os.close(fd)

    def confirmed_success(self, index):
        """Check the execution manifest and final snapshot against the plan."""

        entry = self.plans[index]
        plan = entry["plan"]
        root = Path(plan["output_root"])

        try:

            actual = read_json(root / "task.json")

            if any(actual[key] != plan[key] for key in ("version", "task", "output_root", "n_units")):
                return False

            if len(actual["units"]) != plan["n_units"]:
                return False

            for expected, unit in zip(plan["units"], actual["units"]):

                if any(expected[key] != unit[key] for key in ("id", "inputs", "output_dir", "expected_outputs")):
                    return False

                if canonical_json(unit["signature"]["configuration"]) != canonical_json(expected["configuration"]):
                    return False

                if unit["signature"]["code"] != entry["code"]:
                    return False

            report = collect_progress({"Task": root})["tasks"][0]
            return report["status"] == "success" and report["successful_units"] == plan["n_units"]

        except (StateError, KeyError, TypeError, ValueError, OSError):
            return False

    def observe(self, index):

        row = self.state["tasks"][index]
        task = self.config["tasks"][index]
        directory = (self.root / row["active_attempt"]).resolve()

        if not directory.is_relative_to(self.root / "attempts" / task["id"]):
            raise CampaignError("Invalid persisted attempt path")

        if busy(directory / "attempt.lock"):
            return

        receipt = directory / "exit.json"
        code = None

        if receipt.exists():
            code = read_json(receipt)["exit_code"]

            if type(code) is not int:
                raise CampaignError("Invalid attempt exit receipt")

        if code == 0 and not self.confirmed_success(index):
            log(f"{task['id']}: exit 0 without a matching successful execution manifest")
            record(directory / "errors.json", [error_entry(task=task["id"])])
            code = 2

        row.update(active_attempt=None, last_exit_code=code, next_attempt_at=None)

        if code == 0:
            row["status"] = "success"
        elif code == 2:
            row["status"] = "configuration_error"
        elif code in (130, -signal.SIGINT):
            row["status"] = "interrupted"
        elif code == 3:
            row["status"] = "waiting_lock"
        else:

            row["failures"] += 1
            row["status"] = "retry_wait" if row["failures"] <= task["max_retries"] else "failed"

        if row["status"] in {"waiting_lock", "retry_wait"}:
            row["next_attempt_at"] = time.time() + self.config["retry_delay_s"]

        self.save()
        log(f"{task['id']}: exit {code if code is not None else 'unknown'}, {row['status']}")
        self.next_report = 0.0

    def report(self):
        """Generate local reports with sanitized counts and public labels."""

        try:

            roots = {
                task["label"]: Path(entry["plan"]["output_root"])
                for task, entry in zip(self.config["tasks"], self.plans)
            }
            report = collect_progress(roots, stale_after_s=self.config["stale_after_s"])
            rows = []

            for task, row, entry, snapshot in zip(self.config["tasks"], self.state["tasks"], self.plans, report["tasks"]):

                total = entry["plan"]["n_units"]
                observed = 0

                if row["status"] == "success":
                    observed = total
                elif row["first_started_at"] and snapshot["started_at"]:

                    started = datetime.fromisoformat(snapshot["started_at"])
                    first = datetime.fromisoformat(row["first_started_at"])

                    if started >= first and snapshot["total_units"] == total:
                        observed = snapshot["successful_units"]

                rows.append({
                    "label": task["label"], "status": row["status"],
                    "attempts": row["attempts"], "failed_attempts": row["failures"],
                    "last_exit_code": row["last_exit_code"], "planned_units": total,
                    "observed_successful_units": observed
                })

            total = sum(row["planned_units"] for row in rows)
            successful = sum(row["observed_successful_units"] for row in rows)
            report["campaign"] = {
                "name": self.config["name"], "status": self.state["status"],
                "planned_units": total, "observed_successful_units": successful,
                "progress_fraction": successful / total, "tasks": rows
            }

            # Keep the existing reporting schema and history intact. The
            # campaign section adds authoritative scheduling states and the
            # denominator of ALL planned tasks, including future ones.
            with task_lock(self.reports):

                generate_report(report, self.reports)
                lines = [
                    "# HERMINE — Campaign supervision", "",
                    f"Campaign: {markdown_text(self.config['name'])}",
                    f"Status: {self.state['status']}",
                    f"Observed successful units: {successful} / {total} ({100 * successful / total:.1f}%)", "",
                    "| Task | Scheduling status | Successful / planned | Attempts | Failed attempts | Last exit |",
                    "| --- | --- | ---: | ---: | ---: | ---: |"
                ]

                for row in rows:

                    exit_code = row["last_exit_code"] if row["last_exit_code"] is not None else "—"
                    lines.append(
                        f"| {markdown_text(row['label'])} | {row['status']} | {row['observed_successful_units']} / {row['planned_units']} | "
                        f"{row['attempts']} | {row['failed_attempts']} | {exit_code} |"
                    )

                lines.extend([
                    "", "Counts are observations, not a time-weighted estimate. Pending tasks count in the denominator.",
                    "The following table shows the latest local task snapshots, which can predate this campaign.", "",
                    render_markdown(report)
                ])
                write_text_atomic(self.reports / "progress.md", "\n".join(lines))

        except Exception as error:
            # A report error must never stop or retry scientific processing.
            log(f"Reporting unavailable ({type(error).__name__}); scientific state retained")

        self.next_report = time.monotonic() + self.config["report_interval_s"]

    def run(self):

        self.state["status"] = "running"
        self.save()
        code = 0

        while not self.paused:

            self.children = [child for child in self.children if child.poll() is None]
            index = next((i for i, row in enumerate(self.state["tasks"]) if row["status"] != "success"), None)

            if index is None:
                self.state["status"] = "success"
                break

            row = self.state["tasks"][index]

            if row["status"] in TERMINAL:
                self.state["status"] = row["status"]
                code = {"failed": 1, "configuration_error": 2, "interrupted": 130}[row["status"]]
                break

            if row["active_attempt"] is not None:
                self.observe(index)
            elif row["next_attempt_at"] is None or time.time() >= row["next_attempt_at"]:

                output = Path(self.plans[index]["plan"]["output_root"])

                if busy(output / ".task.lock"):

                    if row["status"] != "waiting_lock":
                        row["status"] = "waiting_lock"
                        self.save()

                else:
                    self.launch(index)
                    self.next_report = 0.0

            if time.monotonic() >= self.next_report:
                self.report()

            if row["status"] == "success" or row["status"] in TERMINAL:
                continue

            # Sleep in short increments for responsive pause and reporting.
            end = time.monotonic() + self.config["check_interval_s"]

            while not self.paused and time.monotonic() < end:

                if time.monotonic() >= self.next_report:
                    self.report()

                time.sleep(min(0.2, max(0.0, end - time.monotonic())))

        if self.paused:
            self.state["status"] = "paused"
            code = 130
            log("Supervision paused; any active scientific worker remains running")

        self.save()
        self.report()
        log(f"Campaign {self.state['status']}")
        return code


def run_campaign(config_path, root, checkout, source_root, python_runtime):
    """Run or resume a campaign for the selected pinned checkout."""

    root = root.expanduser().resolve()
    try:

        verify_runtime(python_runtime)
        config = load_config(config_path, python_runtime["python"])

        with task_lock(root):

            campaign = Campaign(root, config, checkout, source_root, python_runtime)
            signal.signal(signal.SIGINT, campaign.request_pause)
            signal.signal(signal.SIGTERM, campaign.request_pause)
            return campaign.run()

    except TaskLockedError:
        log("Another supervisor holds the campaign lock")
        return 3
    except KeyboardInterrupt:
        return 130
    except (CampaignError, StateError, ValueError, TypeError, KeyError, OSError, RuntimeError) as error:
        record_campaign_error(root, error)
        print(f"Campaign error: {error}", file=sys.stderr, flush=True)
        return 2
