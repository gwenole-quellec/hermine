# Orchestrator reference

For everyday operation, installation with `hermine-configure`, job submission and remote job management, see the [main README](../../../README.md). This reference describes the orchestrator's command-line options, manual service installation, safeguards and application interface.

## Command-line options

Run the installed controller with `python -m hermine.orchestrator`. The table lists the defaults of the module itself; the installer sets the reporting interval to 900 seconds instead of the module default of 60 seconds.

| Option | Default | Purpose |
| --- | --- | --- |
| `--config` | `~/.config/hermine/webdav.json` | Private WebDAV configuration. |
| `--environment` | None | Private JSON mapping of local application variables. |
| `--repositories` | None | Private approved repository registry. |
| `--state-dir` | `~/.local/state/hermine` | Persistent controller state, outside the installed package. |
| `--poll-interval-s` | 3600 | Inbox scan interval, including while idle. |
| `--report-interval-s` | 60 | Changed job status, progress, errors and result publication interval. |
| `--diagnostics-interval-s` | 3600 | Independent server diagnostics publication interval, including while idle. |
| `--check-interval-s` | 5 | Local executor supervision interval. |
| `--retry-interval-s` | 60 | Delay before retrying executor preparation or startup. |
| `--timeout-s` | 20 | WebDAV request timeout. |
| `--git-timeout-s` | 120 | Git operation timeout. |
| `--max-results-bytes` | 65536 | Maximum aggregate result JSON size (1–1048576 bytes). |
| `--disk-max-used-percent` | 90 | Maximum monitored block or inode usage percentage. |
| `--disk-min-free-gib` | 1 | Minimum space available to the service user, in GiB. |

All time intervals must be positive and finite. The disk usage limit must be strictly between 0 and 100 percent, and the minimum available space must be nonnegative and finite. For current options, run `python -m hermine.orchestrator --help`. Internal process entry points are not public commands.

The installer exposes the main configuration and communication intervals directly. Configure other orchestrator options in the installed unit's `ExecStart` (see below). Do not use very short network intervals without the server operator's approval. Manual cancellation is still limited to one check every 15 minutes for the running job; diagnostics use an independent hourly schedule by default.

## Manual installation

Use the [local configuration files](../../../README.md#local-configuration) and the desired controller environment. Run the following as the dedicated service user, using the installed package. Ensure no other orchestrator uses the same state directory.

### Foreground operation

```bash
python -u -m hermine.orchestrator \
    --environment ~/.config/hermine/environment.json \
    --repositories ~/.config/hermine/repositories.json \
    --report-interval-s 900
```

Omit the optional configuration arguments if the corresponding files do not exist. The process runs in the foreground; stopping it may leave detached scientific workers running.

### Systemd user service

Copy the [service template](hermine-orchestrator.service.example), then edit it to match the installed package and interpreter:

```bash
PACKAGE=$(python -c 'from pathlib import Path; import hermine; print(Path(hermine.__file__).parent)')
mkdir -p ~/.config/systemd/user
cp "$PACKAGE"/orchestrator/hermine-orchestrator.service.example \
    ~/.config/systemd/user/hermine-orchestrator.service
nano ~/.config/systemd/user/hermine-orchestrator.service
```

For example, with a Python 3.11 installation in `~/.venvs/hermine`, use the following settings in its existing `[Service]` section, retaining the other template directives:

```ini
WorkingDirectory=%h/.venvs/hermine/lib/python3.11/site-packages/hermine
ExecStart=%h/.venvs/hermine/bin/python -u -m hermine.orchestrator \
    --state-dir %h/.local/state/hermine \
    --config %h/.config/hermine/webdav.json \
    --environment %h/.config/hermine/environment.json \
    --repositories %h/.config/hermine/repositories.json \
    --poll-interval-s 3600 \
    --report-interval-s 900
```

Here `%h` is the service user's home directory. Set `WorkingDirectory` to the actual installed package directory printed above; the Python version in its path is only an example. Remove the optional environment or registry arguments if unused, adapt paths and add any advanced CLI options as needed.

The automatic installer enables lingering by default. For manual installation, check whether lingering is already enabled and enable it if necessary and authorized by the machine administrator:

```bash
loginctl show-user "$USER" -p Linger
loginctl enable-linger "$USER"
```

If necessary and authorized, use `sudo loginctl enable-linger "$USER"`.

```bash
systemctl --user daemon-reload
systemctl --user enable --now hermine-orchestrator.service
```

### Manage the service

```bash
systemctl --user status hermine-orchestrator.service
journalctl --user -u hermine-orchestrator.service -f
systemctl --user stop hermine-orchestrator.service
systemctl --user start hermine-orchestrator.service
```

Finish active jobs before stopping the service for an upgrade. Stopping the systemd service also stops its scientific processes; restarting resumes from persisted state. `Ctrl+C` exits the log viewer without stopping the service.

If the regular user-bus connection fails (observed on RHEL), an authorized administrator can target the current user's manager, for example:

```bash
sudo systemctl --user --machine="$USER@.host" daemon-reload
sudo systemctl --user --machine="$USER@.host" enable --now hermine-orchestrator.service
sudo systemctl --user --machine="$USER@.host" status hermine-orchestrator.service
sudo journalctl _UID="$(id -u)" _SYSTEMD_USER_UNIT=hermine-orchestrator.service -f
```

Use the same manager for stop and start operations. The services still run as the target user, not as root.

## Approved repositories

The private registry maps aliases to GitHub repositories, as illustrated in the [main README](../../../README.md#local-configuration).

- `github`: approved repository in `owner/name` form.
- `source_root`: relative Python source directory (default: `.`).

The controller creates a private bare Git cache under `git/<alias>.git` in the state directory, then fetches the requested revision and creates a detached worktree. Subsequent jobs reuse the cache. Remote jobs must specify an approved alias, never a URL, local path or Python interpreter. Restart the service after changing local configuration.

### Private repository authentication

HERMINE fetches approved repositories over HTTPS using Git as the service user, without interactive prompts. For private repositories, configure Git authentication before submitting a job. Do not put credentials in the repository registry, job submissions, repository URLs or application environment. HERMINE clears inherited `GIT_*` environment overrides, so use the service user's Git configuration and credential helper rather than session-specific variables.

Use a [fine-grained GitHub personal access token](https://github.com/settings/personal-access-tokens/new) limited to the required repositories, with repository Contents permission set to Read-only and an appropriate expiration date. Prefer an approved persistent credential helper backed by secure storage that is available to the systemd user service without interactive unlocking. Git's in-memory credential cache is not suitable for unattended operation after expiration or reboot.

On a headless Linux machine, if the local security policy permits storing a token unencrypted on disk, the [Git credential-store helper](https://git-scm.com/docs/git-credential-store) is a simple alternative. Its file is protected by filesystem permissions, not encryption. Configure it for each approved private repository rather than changing the default credential helper for all Git operations. Run the following as the service user, replacing the example repository with the approved GitHub repository:

```bash
umask 077
mkdir -p ~/.config/hermine
chmod 700 ~/.config/hermine
touch ~/.config/hermine/git-credentials
chmod 600 ~/.config/hermine/git-credentials

URL="https://github.com/owner/example-project.git"
KEY="credential.$URL"

git config --global --replace-all "$KEY.helper" ""
git config --global --add "$KEY.helper" \
    "store --file=$HOME/.config/hermine/git-credentials"
git config --global "$KEY.useHttpPath" true

git ls-remote "$URL" HEAD
```

When prompted, enter your GitHub login and the token as the password; never include the token in a command or shell history. The empty helper entry resets inherited helpers for this repository, and the URL path is included in credential matching. Repeat the repository-specific Git configuration and interactive connection test for each approved private repository; the same private credentials file can hold entries for multiple repositories.

Verify non-interactive access before submitting a job:

```bash
GIT_TERMINAL_PROMPT=0 git ls-remote "$URL" HEAD </dev/null
```

A successful command prints the remote HEAD commit. The configured helper must also work in the service user's systemd environment after logout and reboot. Keep TLS certificate verification enabled. Renew or revoke tokens as appropriate; a persistent helper does not extend their validity. If authentication fails, test Git directly as the service user to retrieve the underlying error, taking care not to disclose credentials. A terminally failed job must be resubmitted with a new job ID after correcting the configuration; do not reset the orchestrator's state.

## Supervision and safeguards

### Local state and recovery

The persistent state directory is authoritative:

- `queue/queue.json`: job ledger.
- `runs/<job>/campaign-NNN/run/`: campaign supervision.
- `git/<alias>.git`: managed bare repository caches.
- `versions/repositories/<alias>/<commit>/`: pinned worktrees.
- `environments/<identifier>/`: managed external Python environments.

Task/unit manifests, progress snapshots and logs reside with the tasks' local execution data. Do not edit active state or locks. Restarting preserves retry budgets and resumes valid work. Terminal failures require a new job ID. A definitively invalid Git reference or incompatible Python requirement is rejected immediately. Other Git or Python preparation failures are retried at the service retry interval, with a persistent limit of three failed preparation attempts per job; the job then fails and releases the queue. Disk-blocked preparation and lock contention do not consume this budget.

The controller's ordinary inbox scan also handles removal requests. The publication loop is independent of task execution; unchanged status and progress are not uploaded. Failed listings retain the last known folder set. A temporarily absent remote job folder is not a cancellation or removal request.

### Diagnostics cadence

Server diagnostics are collected in an independent worker, without listing the WebDAV inbox. The first collection starts when the orchestrator starts; subsequent collections follow `--diagnostics-interval-s` (3600 seconds by default), skipping missed deadlines if a collection or publication runs long. Failed measurements and publications are retried only at the next scheduled cycle. Check the measurement timestamp for freshness.

Directory sizes are measured with `du -x` without crossing filesystem boundaries; nested model and artifact directories can overlap, so their sizes should not be added. The CPU sample and directory scans neither hold executor/queue locks nor run in the five-second safety loop. Disk protection and diagnostics share `statvfs` accounting.

### Cancellation mechanism

Once a cancellation request is received, the controller persists `cancel_requested_at` and stops the job processes: SIGINT (up to ten seconds), then SIGTERM (up to ten seconds), then SIGKILL if needed. Successful units and other artifacts are retained. The next job waits until tagged processes and inherited attempt locks are no longer active.

Linux pidfds and a persistent random process token track scientific descendants, even in new sessions. Approved code must preserve the token environment and must not deliberately detach untracked processes. A live untagged attempt lock (e.g. from before upgrading) blocks cancellation completion: the controller does not guess which PID to signal.

### Disk protection

Before launching a job and during scientific execution, the controller checks the state filesystem and all declared task output filesystems. It uses `statvfs` (including the nearest existing ancestor of a future output directory), with at most five seconds between local checks under normal supervision. No directory scan or additional WebDAV request is made.

Use `--disk-max-used-percent` and `--disk-min-free-gib` to configure the block/inode usage and available-space limits locally. An unavailable monitored filesystem also triggers protection. A blocked job remains queued or preparing and is retried at the service retry interval without consuming scientific attempts. An automatic cancellation is terminal and uses the manual cancellation mechanism with two-second SIGINT and SIGTERM grace periods. The public status includes `disk_guard` (triggering capacity and limit, without local paths) and `cancel_reason: disk_pressure` when cancelled.

The checks do not protect arbitrary scratch directories or undeclared nested mounts. Dependency provisioning is checked before and after installation, not continuously interrupted. Leave headroom for writes during detection and shutdown: a burst of writes or storage failure can still exhaust a filesystem.

### Removal safety

The [two-step removal protocol](../../../README.md#5-remove-a-job-and-its-artifacts) uses the ordinary inbox scan. The controller publishes a report when the request is new or changed, or the report is missing. Before deleting, it revalidates the report, ownership, file metadata and dependencies.

- Only terminal jobs and proven job-owned roots under the canonical `ARTIFACTS_DIR` can authorize removal.
- Manually produced, shared or reused results, undeclared files, links, mounted subtrees and outputs without sufficient historical evidence are not removed.
- The artifact root itself, local repositories, runtime caches and all other absolute paths in the local environment configuration are protected from removal.
- Rejected or failed jobs with no scientific execution evidence are eligible for metadata-only removal; their commands cannot authorize deleting existing files or block another job's removal.

Incomplete or invalid inbox submissions defer removal. The controller uses explicit path arguments, frozen plans and unit records; it cannot infer dependencies of unrelated applications or prove content identity from metadata-only fingerprints. Allocated size is an estimate, not guaranteed reclaimed space.

An interruption leaves a durable local deletion journal. Keep the original confirmation to allow continuation; an inconsistent transaction may require local administrator intervention. After completing removal the controller publishes final `status.json` and `remove-report.json`, then persists the acknowledgement. If publication fails, it retries during the ordinary inbox cycle without reading the submission or removal requests again. After acknowledgement, no further individual WebDAV requests are made for that job, even after restart.

## Error reporting

HERMINE records diagnostics for preparation failures and failed campaign and task attempts. It recognizes ordinary Python tracebacks, including those printed by parallel workers, without importing the application or requiring a task library. The existing publication cycle uploads changed `errors.json` reports in each job directory; no additional remote poll is performed. Errors remain visible if a later retry succeeds. Occurrences count recognized traceback events (or preparation/launch failures), not distinct failed work units.

Each entry contains the submitted campaign filename, task ID, original exception type when recognized, optional static message template, repository-relative source file, function, line and occurrence count. Preparation failures have no campaign or task. Missing or unrecognized fields are null. A captured process failure without a recognizable exception has a null exception. The original cause of a chained traceback is preferred to its wrapper.

Logs and their dynamic exception messages never leave the processing machine. A message template is extracted only from an explicit raise with a literal string or f-string in the pinned Git source at the innermost traceback frame; expressions become `<value>`. A conservative filter rejects suspicious literals, paths, credentials and nonprintable text. Unsupported expressions have a null message. Source locations are restricted to tracked regular Python files in the selected commit. Built-in exception types and explicitly verified application exception types can be reported; other types may be null. Approved repository source and public campaign/task names must not contain confidential information, including in static exception strings. This is diagnostic filtering, not a general-purpose data anonymizer.

Error extraction is best effort and bounded: it examines at most the last 16 MiB of each failed worker log, limits individual lines, source files and distinct groups, and may omit errors from very large or malformed logs. Tracebacks emitted by a process that has not yet completed, or whose wrapper was lost before recording the report, may not be available. Occurrences are not necessarily exhaustive. Raw local logs remain the authoritative troubleshooting source. Failed or unavailable error reporting never changes the scientific retry or success decision.

## Application interface

Applications implement their own processing and artifact reuse, independently of the controller. Each task declares work units, input files, output directories, expected outputs, configuration and source-code signatures. The task is responsible for preserving authoritative unit state and reporting its progress.

[MARMOTTA](https://github.com/gwenole-quellec/marmotta) is an example of a task execution library implementing this protocol. It provides task and unit declarations, persistent state, input and output validation, restart support and progress reporting, so applications can focus on the processing logic. Using MARMOTTA is optional; the controller does not import it or require applications to use it.

The controller communicates with applications through the following command and reporting protocol:

| Option | Purpose |
| --- | --- |
| `--output` | Task output directory |
| `--plan` | Describe units without computing or fingerprinting inputs |
| `--reuse` | Reuse valid outputs and retry incomplete units |
| `--overwrite` | Recompute (manual execution only) |

Task IDs must be unique within a campaign and contain 1–64 ASCII letters, digits, underscores or hyphens, starting with an alphanumeric character. Campaign names and task labels must be nonblank, single-line printable Unicode text of 1–128 characters; task labels must be unique within a campaign. Public names and labels must not contain confidential information. Use distinct absolute output paths outside control directories. Obsolete campaign publication settings are not supported. The controller reads the version-1 JSON plan, task manifest and progress snapshot; it independently checks code hashes and exposes only allowlisted aggregate progress fields. Reuse and scientific unit states belong to the method, not the controller.

Each job selects one repository and one tag or full commit SHA for all its campaigns. The controller checks that the module is tracked at that revision. All jobs use the installed controller's campaign engine and execute from the pinned checkout root; for a `src/` layout, its pinned source directory is added to the Python search path. The plan must sign the selected module entry point.

The controller and campaign supervisor use the controller interpreter. Scientific module commands (both `--plan` and `--reuse`) use an automatically provisioned virtual environment, with the approved pinned source tree on `PYTHONPATH` and without the controller or user site-packages.

### Python runtime and reproducibility

Application repositories declare their scientific dependencies in the static `[project]` metadata of a tracked `pyproject.toml` file.

The controller supports package names and version constraints. Direct URLs, editable requirements, extras, environment markers and dynamic dependency declarations are not supported in these declarations.

At job preparation, the controller:

1. Reads the dependency declarations and Python version requirement from the pinned scientific revision.
2. Computes an environment identifier from these declarations, the provisioning policy and the local interpreter/platform identity.
3. Creates an isolated virtual environment if necessary.
4. Installs dependencies from PyPI using binary distributions and checks dependency consistency.
5. Records the installed distributions and freezes the job runtime.

Managed environments are stored under `environments/<identifier>/` in the local state directory. Each contains:

- `identity.json`: dependency declarations and environment identity.
- `runtime.json`: interpreter and installed distribution metadata.
- `requirements.resolved.txt`: resolved package versions.

Existing complete environments are verified and reused, never upgraded in place. Different dependency declarations can coexist in separate environments without requiring separate repository aliases.

Environment creation is protected by a per-environment lock. Incomplete environments can be rebuilt after a provisioning failure. A complete environment whose runtime identity has changed is refused.

The job also records its runtime in `runs/<job>/runtime.json`. The controller verifies this runtime on restart, before a campaign starts and before launching tasks. Environment directories are protected from task outputs. Do not edit persisted runtime records to force a resume.

The environment identifier describes the requested dependencies and local provisioning context, not a fully locked dependency resolution. Independent installations may resolve different package versions. Preserve the resolved dependency inventory for scientific reporting.

Runtime verification checks interpreter and distribution metadata, not the contents of every installed package file, model weights, OS libraries or GPU drivers. Runtime details remain local and are not included in cloud reports.

### Result export validation

The application may atomically write explicitly authorized aggregate information to the job-level result file, as described in the [main README](../../../README.md#retrieve-scientific-results).

After job success, an optional owned, regular, non-symlink UTF-8 JSON object (no duplicate keys, nonfinite numbers or world-write permission) is frozen and exported as `results.json`. The limit is 64 KiB by default (`--max-results-bytes`, up to 1 MiB). Invalid or failed exports do not alter scientific execution. Only authorized aggregate results may leave the server; no other scientific artifacts are exported automatically.

## Controller internals

- `orchestrator/__main__.py`: command-line arguments and private process entry points.
- `orchestrator/service.py`: inbox, sequential executor and publication loops.
- `orchestrator/resources.py`: local disk protection.
- `orchestrator/jobs/`: submissions, local queue, job execution, cancellation, removal, configuration and results.
- `orchestrator/campaigns/`: task supervision and progress reporting.
- `orchestrator/runtime/`: approved repositories, dependency provisioning and runtime identity.
- `common/`: shared persistence, signatures and WebDAV utilities, also used by other HERMINE tools.
- `diagnostics/`: resource collection and human-readable diagnostics.
- `models/`: standalone model synchronization and its user service and timer.

### Efficient inbox acquisition

The hourly inbox scan lists each non-removed job directory once, requesting the individual file ETags. New submissions and changed ETags require double-read validation; strong ETags are cached locally against the verified immutable receipt, including across service restarts. A server without strong ETags falls back to double-reading the submission. A folder observed absent is revalidated on restoration. Never edit an acquired submission: changed content is rejected, and a new experiment requires a new job ID. Receipts are published once, or retried if publication failed or the receipt is missing.
