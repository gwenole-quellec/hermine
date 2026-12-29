# Orchestrator reference

For installation with `hermine-configure`, a complete submission example and everyday remote operation, see the [main README](../../../README.md). This reference describes the execution model, application protocol, runtime, supervision and deployment options.

## Execution model

### Jobs, campaigns and tasks

A job is an immutable submission identifying one approved repository, one Git revision and an ordered list of campaign files. The inbox validates and snapshots submitted files before admitting jobs to a persistent local queue. The controller runs one job at a time; each job executes its campaigns and each campaign its tasks in order. Units within a task may run concurrently if the application supports it.

During preparation, the controller resolves the Git revision and local variables and provisions or verifies the scientific runtime. The supervisor freezes each campaign plan before executing its tasks. The application handles computation, unit-level validation and reuse independently of the controller.

### Job and campaign configuration

Each job directory contains `job.json` and the campaign JSON files named in it. Upload the campaigns first. All JSON submissions are limited to 1 MiB per file; duplicate keys and nonfinite numbers are rejected. Job IDs and repository aliases must contain 1–64 ASCII letters, digits, underscores or hyphens, beginning with an alphanumeric character.

| Job field | Meaning |
| --- | --- |
| `repository` | Required alias from the local approved repository registry. |
| `git_ref` | Required tag or full commit SHA from the approved origin, not a branch. |
| `campaigns` | Ordered nonempty list of up to 32 distinct campaign JSON filenames, not paths or reserved report/control filenames. |

A campaign declares the following fields. Defaults apply to omitted optional fields; times are in seconds. Unknown fields are rejected.

| Campaign field | Default | Meaning |
| --- | --- | --- |
| `name` | Required | Public campaign name. |
| `tasks` | Required | Nonempty ordered array of task definitions. |
| `check_interval_s` | 60 | Local supervision interval while a task is active or waiting. |
| `report_interval_s` | 900 | Local campaign progress reporting interval, independent of WebDAV publication. |
| `retry_delay_s` | 60 | Delay before retrying a failed task or a lock-contended attempt. Zero is allowed. |
| `max_retries` | 3 | Number of additional scientific attempts allowed after the first attempt. |
| `stale_after_s` | 120 | Heartbeat age above which a running task snapshot is reported as stale. |
| `plan_timeout_s` | 300 | Timeout for the application's individual `--plan` invocation. |

| Task field | Default | Meaning |
| --- | --- | --- |
| `id` | Required | Unique task identifier within the campaign, with the same syntax as a job ID. |
| `label` | Required | Unique public task label within the campaign. |
| `command` | Required | Python module invocation as a nonempty JSON array of argument strings. |
| `max_retries` | Campaign value | Override the campaign retry budget for this task. |

Times must be finite and positive except for `retry_delay_s`, which may be zero. Retry counts are nonnegative integers. Public campaign names and task labels must be nonblank, single-line printable Unicode text of 1–128 characters, without confidential information.

Commands invoke tracked modules with `python` or `python3`, optional `-u`, then `-m module`. Exactly one explicit `--output` argument is required. The controller replaces the interpreter with the approved scientific runtime and adds its execution flags. Submitted commands must not select `--plan` or `--overwrite`. Application-specific arguments determine the inputs, parameters and available parallelism.

Local variable names match uppercase letters, digits and underscores, beginning with an uppercase letter or underscore; values are strings. Arguments support `${NAME}` substitution without shell evaluation, including reserved `${JOB_ID}` and `${RESULTS_FILE}`. The mapping is frozen for the job and its retries. Undefined or malformed substitutions reject the command.

### Scheduling and retries

After planning, the campaign supervisor executes tasks with `--reuse`. Successful tasks advance to the next task immediately. Temporary failures are retried up to the configured task budget; lock contention does not consume that budget. A zero exit code is not sufficient for success: the supervisor also checks the execution manifest and final successful unit count against the frozen plan.

| Task exit code | Supervisor interpretation |
| --- | --- |
| 0 | Success only with the matching successful manifest and snapshot. |
| 1 (or other failure not listed below) | Retryable failure, terminal after exhausting the retry budget. |
| 2 | Configuration error; no scientific retry. |
| 3 | Lock contention; wait and retry without consuming the failure budget. |
| 130 or SIGINT | Interrupted task. |

A terminal task failure, configuration error or interruption stops the campaign; later tasks and campaigns do not run. All declared units must succeed under the current protocol; HERMINE cannot skip failed units.

A definitively invalid Git reference or incompatible Python requirement is rejected immediately. Other Git or Python preparation failures are retried at `--retry-interval-s`, with a persistent limit of three failed preparation attempts per job; the job then fails and releases the queue. Disk-blocked preparation and lock contention do not consume this budget.

### Local state and recovery

The persistent state directory is authoritative for the controller:

- `queue/queue.json`: job ledger.
- `runs/<job>/campaign-NNN/run/`: campaign plans, supervision state and local reports.
- `git/<alias>.git`: managed bare repository caches.
- `versions/repositories/<alias>/<commit>/`: pinned worktrees.
- `environments/<identifier>/`: managed application environments.

Task/unit manifests and progress snapshots reside in application output directories. Attempt logs and controller records remain local. Do not edit active state, runtime records or locks. If a supervisor is lost, its replacement can observe an existing attempt rather than launch it twice. Restarting preserves retry budgets and resumes the job from persisted state; a terminally failed job requires a new job ID.

### Efficient inbox acquisition

The inbox lists each non-removed job directory during its ordinary scan, requesting file ETags. New submissions and changed ETags require double-read validation; strong ETags are cached against the immutable receipt, including across service restarts. A server without strong ETags falls back to double-reading the submission. A folder observed absent is revalidated on restoration. Never edit an acquired submission: changed content is rejected, and a new experiment requires a new job ID. Receipts are published once, or retried if publication failed or the receipt is missing.

## Application interface

Applications implement their own processing and artifact reuse, independently of the controller. Each task declares work units, input files, output directories, expected outputs, configuration and source-code signatures. The application is responsible for preserving authoritative unit state and validating scientific outputs.

[MARMOTTA](https://github.com/gwenole-quellec/marmotta) is an example of a task execution library implementing this protocol. It provides task and unit declarations, signatures, persistent state, input and output validation, restart support, progress reporting and bounded parallel execution. Using MARMOTTA is optional: HERMINE neither imports it nor requires applications to use it.

### Command and planning protocol

| Option | Purpose |
| --- | --- |
| `--output` | Authorized task output directory; the plan may select a subdirectory. |
| `--plan` | Print a version-1 JSON execution plan without computing or fingerprinting inputs. |
| `--reuse` | Reuse valid previously computed outputs and retry incomplete units. |
| `--overwrite` | Recompute (manual application execution only, not a campaign option). |

A plan must declare a nonempty set of uniquely identified units, with the task name (`task`), `output_root`, `n_units`, `code_files`, and the ordered `units` array. Use `version: 1` and `planning_only: true`. Each unit declares its `id`, `inputs`, `output_dir`, `expected_outputs` and `configuration`. Planning must not perform the processing itself and should be possible before preceding tasks produce their outputs. The supervisor calculates the declared source-code hashes and verifies that the pinned module entry point is signed.

The normalized command's `--output` must be an absolute canonical local path outside protected control directories. Use distinct, non-overlapping output paths for tasks. The canonical planned `output_root` must equal or be inside its commanded `--output`; every unit directory and expected output must remain within that effective root.

### Artifact validation and reuse

The application writes a version-1 execution manifest (`task.json`) and unit states in its output tree. To confirm success, HERMINE checks the task identity, unit count, ordered unit IDs, input paths, output directories, expected output names, configurations and frozen code hashes against the plan.

The application must independently validate the inputs and expected outputs and decide whether existing units are valid for reuse. HERMINE does not infer a scientific dependency graph or determine the validity of individual scientific outputs. A task may use an existing compatible output directory across jobs; reuse does not establish exclusive ownership for removal.

### Progress reporting

The application maintains a version-1 `progress.json` snapshot under the effective task output root. HERMINE reads the snapshot to report the state of the task and observed unit counts. The snapshot is for monitoring, not a replacement for authoritative unit state.

The snapshot uses `version: 1` and `status` (one of `pending`, `running`, `success`, `failed`, `interrupted`). HERMINE reads the following fields:

- `total_units`, `successful_units`, `computed_units`, `reused_units`, `failed_units`, `interrupted_units`, `running_units`, `pending_units`: nonnegative integers. Successful units equal computed plus reused units; successful, failed, interrupted, running and pending units sum to the total.
- `started_at`, `finished_at`, `last_heartbeat_at`, `last_progress_at`: timezone-aware timestamps or null.
- `elapsed_s`, `estimated_remaining_s`: finite, nonnegative numbers or null.

An exit code of zero requires a matching manifest and a `success` snapshot with all planned units successful.

The supervisor produces local JSON and Markdown reports and a local CSV history. Remote job reports contain aggregate progress across campaigns, not raw application snapshots or unit data. A stale heartbeat is a warning rather than proof of process failure; unit fractions and elapsed times are observations, not estimates of total computational cost.

### Result export validation

The application may atomically write explicitly authorized aggregate information to the job-level result file, as described in the [main README](../../../README.md#retrieve-scientific-results).

After job success, an optional owned, regular, non-symlink UTF-8 JSON object (no duplicate keys, nonfinite numbers or world-write permission) is frozen and exported as `results.json`. The limit is 64 KiB by default (`--max-results-bytes`, up to 1 MiB). Invalid or failed exports do not alter scientific execution. Only authorized aggregate results may leave the server; no other scientific artifacts are exported automatically.

## Reproducible execution

### Approved repositories

The private registry maps aliases to GitHub repositories, as illustrated in the [main README](../../../README.md#local-configuration).

- `github`: approved repository in `owner/name` form.
- `source_root`: relative Python source directory (default: `.`).

The controller creates a private bare Git cache under `git/<alias>.git` in the state directory, then fetches the requested revision and creates a detached worktree. Subsequent jobs reuse the cache. Remote jobs must specify an approved alias, never a URL, local path or Python interpreter. Restart the service after changing local configuration.

Each job selects one repository and one tag or full commit SHA for all its campaigns. The controller checks that the module is tracked at the pinned revision. All jobs use the installed campaign engine. The controller and supervisors use the controller interpreter; applications run from the pinned checkout root in the managed runtime (both `--plan` and `--reuse`), with the configured source root on `PYTHONPATH` and without controller or user site-packages.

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

Runtime verification checks interpreter and distribution metadata, not the contents of every installed package file, model weights, OS libraries or GPU drivers. Runtime details remain local and are not included in cloud reports. A virtual environment isolates dependencies, not operating-system privileges: approved application code runs as the service user, not in a security sandbox.

## Monitoring

### Supervision and communication intervals

HERMINE separates local supervision, local campaign reports, WebDAV job communication and independent resource monitoring. With the default installed service, the principal schedules are:

| Operation | Interval | Configuration |
| --- | --- | --- |
| Local executor supervision and disk checks | 5 s | `--check-interval-s` for supervision; disk safety has its own five-second maximum cadence under normal operation. |
| Local campaign supervision | 60 s | Campaign `check_interval_s`. |
| Local campaign progress reports | 15 min | Campaign `report_interval_s`. |
| Inbox acquisition and removal requests | 1 h | `--poll-interval-s`. |
| Job progress snapshot and changed job status, progress, errors and results | 15 min | `--report-interval-s`. |
| Remote cancellation requests | At most once per 15 min | Active job only, during the publication cycle. |
| Independent server diagnostics | 1 h | `--diagnostics-interval-s`. |
| Optional model synchronization | 1 h | Independent systemd timer; see the [models reference](../models/README.md). |

The publication loop is independent of task execution; unchanged reports are not uploaded. Failed listings retain the last known folder set. A temporarily absent remote job folder is not a cancellation or removal request. Changes to the local campaign report interval affect the freshness of the snapshots available to the job publisher; they do not increase WebDAV polling.

### Error reporting

HERMINE extracts grouped diagnostics from failed preparation and execution attempts, including ordinary Python tracebacks from parallel workers, without importing application code or requiring a task library. Changed `errors.json` reports use the normal publication cycle, with no additional remote poll. Errors remain visible if a later retry succeeds.

Entries identify the submitted campaign filename, task ID, recognized exception type, optional static message template, repository-relative source file, function, line and occurrence count. Preparation failures have no campaign or task; missing or unrecognized fields are null. The original cause of a chained traceback is preferred to its wrapper. Counts describe recognized traceback events or preparation/launch failures, not distinct failed units.

Raw logs and dynamic exception messages never leave the machine. Only an explicit raise with a literal string or f-string in the pinned source at the innermost traceback frame can supply a message template; expressions are replaced by `<value>`. Suspicious literals, paths, credentials and nonprintable text are rejected. Source locations must be tracked regular Python files in the selected commit. Built-in and explicitly verified application exception types can be reported; other types may be null. Approved source code and public names must not contain confidential information, including static exception strings. This is diagnostic filtering, not general-purpose anonymization.

Extraction is best effort and bounded (at most the last 16 MiB per failed worker log, with limits on individual lines, source files and distinct groups). Very large, malformed or incomplete logs and lost wrappers may lead to omissions. Local logs remain the authoritative troubleshooting source. Reporting failure does not alter scientific execution or retry decisions.

### Server diagnostics

Server diagnostics are collected in an independent worker, without listing the WebDAV inbox. The first collection starts when the orchestrator starts; subsequent collections follow `--diagnostics-interval-s` (3600 seconds by default), skipping missed deadlines if a collection or publication runs long. Failed measurements and publications are retried only at the next scheduled cycle. Check the measurement timestamp for freshness.

Directory sizes are measured with `du -x` without crossing filesystem boundaries; nested model and artifact directories can overlap, so their sizes should not be added. The CPU sample and directory scans neither hold executor/queue locks nor run in the five-second safety loop. Disk protection and diagnostics share `statvfs` accounting.

For a fresh local measurement, run:

```bash
python -m hermine.diagnostics --directory Artifacts ~/hermine-work/artifacts \
    --directory Models ~/hermine-work/models
```

## Safety and lifecycle management

### Cancellation mechanism

Once a cancellation request is received, the controller persists `cancel_requested_at` and stops the job processes: SIGINT (up to ten seconds), then SIGTERM (up to ten seconds), then SIGKILL if needed. Successful units and other artifacts are retained. The next job waits until tagged processes and inherited attempt locks are no longer active.

Linux pidfds and a persistent random process token track scientific descendants, even in new sessions. Approved code must preserve the token environment and must not deliberately detach untracked processes. A live untagged attempt lock blocks cancellation completion: the controller does not guess which PID to signal.

### Disk protection

Before launching a job and during scientific execution, the controller checks the state filesystem and all commanded task output filesystems. Once a campaign plan is frozen, its effective output roots are added to the existing safety cycle, including roots on a different filesystem. Unchanged plans are not reloaded on each check. It uses `statvfs` (including the nearest existing ancestor of a future output directory), with at most five seconds between local checks under normal supervision. No directory scan or additional WebDAV request is made.

Use `--disk-max-used-percent` and `--disk-min-free-gib` to configure the block/inode usage and available-space limits locally. An unavailable monitored filesystem also triggers protection. A blocked job remains queued or preparing and is retried at the service retry interval without consuming scientific attempts. An automatic cancellation is terminal and uses the manual cancellation mechanism with two-second SIGINT and SIGTERM grace periods. The public status includes `disk_guard` (triggering capacity and limit, without local paths) and `cancel_reason: disk_pressure` when cancelled.

The checks do not protect arbitrary scratch directories or mounts below the monitored roots that are not themselves declared task roots. A newly frozen root is checked on the next local safety cycle, so computation can start before that check. Dependency provisioning is checked before and after installation, not continuously interrupted. Leave headroom for writes during detection and shutdown: a burst of writes or storage failure can still exhaust a filesystem.

### Removal safety

The [two-step removal protocol](../../../README.md#remove-a-job-and-its-artifacts) uses the ordinary inbox scan. The controller publishes a report when the request is new or changed, or the report is missing. Before deleting, it revalidates the report, ownership, file metadata and dependencies.

- Only terminal jobs and proven job-owned roots under the canonical `ARTIFACTS_DIR` can authorize removal. A frozen plan may select a canonical subdirectory of its command's `--output` boundary. The controller checks that effective root and deletes only it; the parent and sibling directories remain intact. Removal through a nested mount below `ARTIFACTS_DIR` is refused.
- Manually produced, shared or reused results, undeclared files, links, mounted subtrees and outputs without sufficient historical evidence are not removed.
- The artifact root itself, local repositories, runtime caches and all other absolute paths in the local environment configuration are protected from removal.
- Rejected or failed jobs with no scientific execution evidence are eligible for metadata-only removal; their commands cannot authorize deleting existing files or block another job's removal.

Incomplete or invalid inbox submissions defer removal. Removal waits until the executor is idle; a disk-blocked preparing job does not prevent it. The controller uses explicit path arguments, frozen plans and unit records; it cannot infer dependencies of unrelated applications or prove content identity from metadata-only fingerprints. Allocated size is an estimate, not guaranteed reclaimed space.

An interruption leaves a durable local deletion journal. Keep the original confirmation to allow continuation; an inconsistent transaction may require local administrator intervention. After completing removal the controller publishes final `status.json` and `remove-report.json`, then persists the acknowledgement. If publication fails, it retries during the ordinary inbox cycle without reading the submission or removal requests again. After acknowledgement, no further individual WebDAV requests are made for that job, even after restart.

## Configuration and deployment

### Installer options

The automatic installer (`hermine-configure` or `python -m hermine.configure`) configures user services using the installed package and current interpreter. Use the same [local configuration](../../../README.md#local-configuration) as for manual installation.

| Installer option | Purpose |
| --- | --- |
| `--start` | Start enabled units immediately; without this option they are enabled for future startup only. |
| `--with-models` | Also install and enable the independent model service and hourly timer (off by default). |
| `--no-linger` | Skip enabling lingering; leaves an existing lingering setting unchanged. |
| `--sudo` | Allow privileged fallback for user-manager access and lingering if necessary. |
| `--dry-run` | Preview generated units and commands without changing the machine. |
| `--replace` | Replace different existing unit files, only when affected units are inactive. |
| `--config`, `--environment`, `--repositories`, `--state-dir` | Override the local configuration files and persistent state directory. |
| `--poll-interval-s`, `--report-interval-s`, `--diagnostics-interval-s` | Set inbox, job report and independent diagnostics publication intervals (installer defaults: 3600, 900 and 3600 seconds). |
| `--model-interval-s` | Set model synchronization interval in whole seconds (default: 3600, hourly calendar timer; custom values wait this long after each synchronization finishes). |
| `--remote-model-root`, `--model-sync-state-dir` | Override the model folder on WebDAV and the separate synchronization state directory when `--with-models` is used. |

The installer tries direct access first and checks whether lingering is already enabled. If enabling lingering fails without authorization for elevated privileges, installation stops before writing units. `--no-linger` intentionally leaves lingering unchanged; without it enabled, user services may stop after logout or fail to start at boot.

The installer does not stop or restart running jobs. Omitting `--with-models` leaves an existing model timer untouched; disable it explicitly if it is no longer wanted. For the available options, run `hermine-configure --help`. The console commands `hermine-orchestrator`, `hermine-models` and `hermine-diagnostics` are equivalent to their respective `python -m hermine.<module>` commands.

### Command-line options

Run the installed controller with `python -m hermine.orchestrator`. The table lists the defaults of the module itself; the installer sets the reporting interval to 900 seconds instead of the module default of 60 seconds.

| Option | Default | Purpose |
| --- | --- | --- |
| `--config` | `~/.config/hermine/webdav.json` | Private WebDAV configuration. |
| `--environment` | None | Private JSON mapping of local application variables. |
| `--repositories` | None | Private approved repository registry. |
| `--state-dir` | `~/.local/state/hermine` | Persistent controller state, outside the installed package. |
| `--poll-interval-s` | 3600 | Inbox scan interval, including while idle. |
| `--report-interval-s` | 60 | Job progress snapshot and publication interval for changed status, progress, errors and results. |
| `--diagnostics-interval-s` | 3600 | Independent server diagnostics publication interval, including while idle. |
| `--check-interval-s` | 5 | Local executor supervision interval. |
| `--retry-interval-s` | 60 | Delay before retrying executor preparation or startup. |
| `--timeout-s` | 20 | WebDAV request timeout. |
| `--git-timeout-s` | 120 | Git operation timeout. |
| `--max-results-bytes` | 65536 | Maximum aggregate result JSON size (1–1048576 bytes). |
| `--disk-max-used-percent` | 90 | Maximum monitored block or inode usage percentage. |
| `--disk-min-free-gib` | 1 | Minimum space available to the service user, in GiB. |

All time intervals must be positive and finite. The disk usage limit must be strictly between 0 and 100 percent, and the minimum available space must be nonnegative and finite. For current options, run `python -m hermine.orchestrator --help`. Internal process entry points are not public commands.

The installer exposes the main configuration and communication intervals directly. Configure other orchestrator options in the installed unit's `ExecStart` (see [manual installation](#manual-installation)). Do not use very short network intervals without the server operator's approval. Manual cancellation is still limited to one check every 15 minutes for the running job; diagnostics use an independent hourly schedule by default.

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

### Manual installation

Use the [local configuration files](../../../README.md#local-configuration) and the desired controller environment. Run the following as the dedicated service user, using the installed package. Ensure no other orchestrator uses the same state directory.

#### Foreground operation

```bash
python -u -m hermine.orchestrator \
    --environment ~/.config/hermine/environment.json \
    --repositories ~/.config/hermine/repositories.json \
    --report-interval-s 900
```

Omit the optional configuration arguments if the corresponding files do not exist. The process runs in the foreground; stopping it may leave detached scientific workers running.

#### Systemd user service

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

#### Manage the service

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
