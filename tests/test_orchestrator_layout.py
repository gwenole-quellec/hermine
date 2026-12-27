"""Offline regression tests of the controller's source layout and subprocesses."""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from hermine.common.state import read_json
from hermine.orchestrator.jobs.execution import Execution
from hermine.orchestrator.jobs.inbox import InvalidJob, manifest, private_directory, snapshot
from hermine.orchestrator.jobs.queue import JobQueue
from hermine.orchestrator.paths import CONTROLLER
from hermine.orchestrator.runtime.repositories import CONTROLLER as REPOSITORY_CONTROLLER
from hermine.orchestrator.service import Service
from test_application_fixture import fixture_runtime, pinned_application


# No scientific dependencies, data, system-resource sampling or network.
FIXTURE = '''import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--plan", action="store_true")
parser.add_argument("--reuse", action="store_true")
args = parser.parse_args()
root = args.output.resolve()
source = Path(__file__).resolve()
unit = dict(id="sample", inputs=[], output_dir=str(root / "sample"),
            expected_outputs=["result.txt"], configuration={})
plan = dict(version=1, task="fixture", planning_only=True, output_root=str(root),
            n_units=1, units=[unit], code_files=[str(source)], hash_inputs=False)
if args.plan:
    print(json.dumps(plan))
else:
    (root / "sample").mkdir(parents=True, exist_ok=True)
    (root / "sample/result.txt").write_text("success")
    unit["signature"] = dict(configuration=unit.pop("configuration"),
                            code={str(source): hashlib.sha256(source.read_bytes()).hexdigest()})
    for key in ("planning_only", "code_files", "hash_inputs"):
        plan.pop(key)
    (root / "task.json").write_text(json.dumps(plan))
    now = datetime.now(timezone.utc).isoformat()
    (root / "progress.json").write_text(json.dumps(dict(
        version=1, status="success", total_units=1, successful_units=1,
        computed_units=1, reused_units=0, failed_units=0, interrupted_units=0,
        running_units=0, pending_units=0, started_at=now, finished_at=now,
        last_heartbeat_at=now, last_progress_at=now, elapsed_s=0.,
        estimated_remaining_s=0.)))
'''


class LayoutTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()

    def config(self, output):
        return dict(name="Synthetic campaign", check_interval_s=0.02,
                    report_interval_s=0.1, retry_delay_s=0,
                    max_retries=0, tasks=[dict(
                        id="fixture", label="Synthetic task",
                        command=["python", "-u", "-m", "fixture", "--output", str(output)])])

    def run_command(self, command, *, cwd=CONTROLLER):
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        for key in ("PYTHONPATH", "PYTHONHOME", "PYTHONSTARTUP", "PYTHONINSPECT"):
            env.pop(key, None)
        result = subprocess.run(command, cwd=cwd, env=env, capture_output=True,
                                text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result.stdout

    def test_controller_root_and_cli(self):
        self.assertEqual(REPOSITORY_CONTROLLER, CONTROLLER)
        self.assertTrue((CONTROLLER / "diagnostics/__main__.py").is_file())
        self.assertFalse((CONTROLLER / "orchestrate.py").exists())
        self.assertFalse((CONTROLLER / "common/campaign.py").exists())
        result = self.run_command([sys.executable, "-m", "hermine.orchestrator", "--help"])
        for flag in ("--repositories", "--state-dir", "--poll-interval-s", "--report-interval-s"):
            self.assertIn(flag, result)

    def test_diagnostics_cli_options(self):
        help_text = self.run_command([sys.executable, "-m", "hermine.diagnostics", "--help"])
        for flag in ("--directory", "--sample-seconds"):
            self.assertIn(flag, help_text)
        for flag in ("--output", "--plan", "--reuse"):
            self.assertNotIn(flag, help_text)

    def test_repository_is_mandatory(self):
        with self.assertRaises(InvalidJob):
            manifest(b'{"git_ref":"v1","campaigns":["campaign.json"]}')

    def test_queue_state_roundtrip(self):
        spool, queue_dir = self.root / "inbox", self.root / "queue"
        for path in (spool, queue_dir):
            private_directory(path)
        # Match the controller's documented private umask for snapshot files.
        old = os.umask(0o077)
        try:
            snapshot(spool, "fixture", {
                "job.json": json.dumps({"repository": "application", "git_ref": "example", "campaigns": ["campaign.json"]}).encode(),
                "campaign.json": json.dumps(self.config(self.root / "artifact")).encode(),
            })
            q = JobQueue(queue_dir)
            q.admit(spool)
            self.assertEqual(q.claim(spool)["job_id"], "fixture")
            self.assertEqual(JobQueue(queue_dir).active()["status"], "preparing")
        finally:
            os.umask(old)

    def test_offline_pinned_job_execution(self):
        state = self.root / "state"
        commit, registry = pinned_application(self.root, state, FIXTURE)
        spool, queue_dir = state / "inbox", state / "queue"
        output = self.root / "artifact"
        old = os.umask(0o077)
        try:
            for path in (state, spool, queue_dir):
                private_directory(path)
            config = self.config(output)
            config["name"] = "Campagne d’essai (m) | <test>"
            label = "ByteTrack on one video (YOLO11m) – étape 1 | *test*"
            config["tasks"][0]["label"] = label
            snapshot(spool, "fixture", {
                "job.json": json.dumps({"repository": "application", "git_ref": commit, "campaigns": ["campaign.json"]}).encode(),
                "campaign.json": json.dumps(config).encode(),
            })
            q = JobQueue(queue_dir)
            q.admit(spool)
            q.claim(spool)
            # Exercise the persisted pin without fetching from a remote.
            q.pin_commit("fixture", commit, git_origin='example/application', source_root='src')
            self.run_command([sys.executable, "-u", "-m", "hermine.orchestrator", "_execute",
                              "--repositories", str(registry), "--state-dir", str(state),
                              "--check-interval-s", "0.02", "--report-interval-s", "0.1"])
            self.assertEqual(JobQueue(queue_dir).rows["fixture"]["status"], "success")
            self.assertEqual((output / "sample/result.txt").read_text(), "success")
            run = state / "runs/fixture"
            reports = run / "campaign-001/run/reports"
            local = read_json(reports / "progress.json")
            self.assertEqual(local["campaign"]["name"], config["name"])
            self.assertEqual(local["campaign"]["tasks"][0]["label"], label)
            self.assertEqual(local["tasks"][0]["label"], label)
            md = (reports / "progress.md").read_text(encoding="utf-8")
            self.assertIn(r"Campagne d’essai \(m\) \| \<test\>", md)
            self.assertEqual(md.count(r"ByteTrack on one video \(YOLO11m\) – étape 1 \| \*test\*"), 3)
            published = read_json(run / "progress.json")
            self.assertEqual(published["campaigns"][0]["tasks"][0]["label"], label)
            self.assertEqual(published["progress_fraction"], 1.0)
        finally:
            os.umask(old)

    def test_periodic_loop_immediate_and_stopped(self):
        import threading
        service = Service.__new__(Service)
        service.stop = threading.Event()
        calls = []
        def action():
            calls.append(True)
            service.stop.set()
        service.periodic_loop(action, 0.1)
        service.periodic_loop(action, 0.1)
        self.assertEqual(len(calls), 1)

    def execute_fixture(self, checkout, *, repository, source_root):
        output = self.root / "artifact"
        run = self.root / "run"
        config = self.config(output)
        old = os.umask(0o077)
        try:
            fixture_runtime(self.root, run)
            execution = Execution(run, "fixture", "a" * 40, checkout,
                                  [("campaign.json", config)], repository=repository,
                                  source_root=source_root)
            deadline = time.monotonic() + 15
            try:
                status = None
                while status is None and time.monotonic() < deadline:
                    status = execution.step()
                    time.sleep(0.02)
                logs = "\n".join(p.read_text(errors="replace") for p in run.rglob("*.log"))
                self.assertEqual(status, "success", logs)
                self.assertEqual((output / "sample/result.txt").read_text(), "success")
                attempts = list((run / "campaign-001/attempts").glob("*/attempt.json"))
                self.assertEqual(len(attempts), 1)
                # Reopen the persisted job: it must not start another attempt.
                resumed = Execution(run, "fixture", "a" * 40, checkout,
                                    [("campaign.json", config)], repository=repository,
                                    source_root=source_root)
                self.assertEqual(resumed.step(), "success")
                self.assertEqual(len(list((run / "campaign-001/attempts").glob("*/attempt.json"))), 1)
                return read_json(attempts[0])
            finally:
                for child in execution.children:
                    child.wait(timeout=5)
        finally:
            os.umask(old)

    def test_external_campaign_with_controller_shadow_in_checkout(self):
        checkout = self.root / "external"
        (checkout / "src").mkdir(parents=True)
        (checkout / "src/fixture.py").write_text(FIXTURE)
        # Importing this would be a regression: the controller must execute
        # from its own checkout, never from that of the scientific repository.
        (checkout / "hermine.py").write_text('raise RuntimeError("wrong controller")\n')
        spec = self.execute_fixture(checkout, repository="external", source_root="src")
        self.assertEqual(spec["cwd"], str(CONTROLLER))
        self.assertEqual(spec["command"][1:5], ["-u", "-m", "hermine.orchestrator", "_campaign"])


if __name__ == "__main__":
    unittest.main()
