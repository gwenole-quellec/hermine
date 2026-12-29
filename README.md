# HERMINE

> HTTPS-Enabled Remote Management of Isolated, Non-interactive Experiments.

```text
      ___            _..-----.._
   _-' ()`-._____.-'            `-.
 <_ o                              `--..____###\   Run remotely.
   `-.___-.   ______.-------.   __..---.____###/   Stay in control.
          |  /               \  \
         (___/               (___/
```

HERMINE is a lightweight orchestrator for executing reproducible scientific and data-processing jobs on remote Linux machines. It retrieves job descriptions from a WebDAV server, runs approved Python applications at pinned Git revisions in isolated environments, and publishes progress, server diagnostics and explicitly selected aggregate results. Input data and intermediate artifacts stay on the processing machine.

## How it works

HERMINE separates remote experiment management from application-specific computation:

```text
WebDAV server                        Processing machine
--------------                       ------------------
job.json + campaigns  ------------>  Queue
                                       |
                                       v
                                     Pinned Git revision
                                     Managed Python environment
                                       |
                                       v
                                     Campaigns -> Tasks -> Units
                                       |
reports and results   <------------  Local state and supervision
```

- A **job** selects an approved Git repository and a tag or commit, and lists one or more campaigns.
- A **campaign** defines an ordered series of processing tasks and their retry policy.
- A **task** invokes a Python module that declares and processes work units, saves outputs and reports progress.
- A **unit** is an application-defined piece of work. Applications may process independent units in parallel and reuse previously validated outputs.

The orchestrator acquires immutable submissions, prepares the selected code and its dependencies, and runs jobs, campaigns and tasks sequentially. Persistent state allows execution to resume after a service restart without resetting retry budgets. Applications manage unit-level validation, reuse and parallelism; HERMINE manages scheduling, retries and supervision. Network communication runs independently of computation, so a temporary WebDAV outage need not interrupt local execution.

The same interface allows users to monitor progress, retrieve authorized results, cancel jobs and request removal of their artifacts remotely. Server diagnostics and optional model synchronization run independently of scientific jobs.

## Getting started

### Installation

Install Git and Python 3.11 or later on a Linux machine with systemd. As the dedicated service user, install HERMINE from PyPI in a virtual environment. The controller has no external Python dependencies.

```bash
python3 -m venv ~/.venvs/hermine
source ~/.venvs/hermine/bin/activate
pip install hermine
mkdir -p -m 700 ~/.config/hermine
mkdir -p ~/hermine-work/artifacts ~/hermine-work/models
```

### Local configuration

Create the WebDAV jobs folder (e.g. `jobs`) on your server and the local file `~/.config/hermine/webdav.json`:

```json
{
    "url": "https://webdav.example.org/files/ACCOUNT/",
    "login": "LOGIN",
    "password": "APP_PASSWORD",
    "report_root": "jobs"
}
```

Replace the endpoint and credentials with those of your deployment. Use a separate jobs folder and persistent state directory for each independent deployment to avoid duplicate execution.

Define local application variables in `~/.config/hermine/environment.json`:

```json
{
    "INPUT_DIR": "/absolute/path/to/inputs",
    "ARTIFACTS_DIR": "/home/USER/hermine-work/artifacts",
    "MODELS_DIR": "/home/USER/hermine-work/models"
}
```

All values must be strings. Adapt the absolute paths and add application-specific variables as needed. Keep persistent state, artifacts and models separate from the installed package and its virtual environment. Use separate model and artifact directories; `ARTIFACTS_DIR` is required for managed artifact removal and `MODELS_DIR` for optional model synchronization.

Approve applications in `~/.config/hermine/repositories.json`:

```json
{
    "example": {
        "github": "owner/example-project",
        "source_root": "src"
    }
}
```

Replace the alias, repository and source layout with those of your application. No manual clone is required. HERMINE fetches the approved repository and provisions dependencies from the selected revision's `pyproject.toml`. The machine needs approved HTTPS access to GitHub and PyPI, including package download endpoints. For private repositories, configure [persistent non-interactive Git authentication](src/hermine/orchestrator/README.md#private-repository-authentication) before submitting jobs.

Keep configuration files private and owned by the service user. The environment and repository registry files are optional when their features are not needed.

```bash
chmod 700 ~/.config/hermine
chmod 600 ~/.config/hermine/webdav.json
# If created:
chmod 600 ~/.config/hermine/environment.json ~/.config/hermine/repositories.json
```

### Install the services

With the desired HERMINE environment activated, preview and install the orchestrator:

```bash
hermine-configure --dry-run
hermine-configure --start
```

The installer enables the service and lingering by default, allowing it to run after logout and at boot. It uses the current Python interpreter, discovers optional configuration files when present and reuses identical unit files. The orchestrator creates its persistent state directory (`~/.local/state/hermine` by default).

To install model synchronization as well, use `hermine-configure --with-models --start` instead (see [Model synchronization](#model-synchronization)). If access to the user manager or enabling lingering fails, add `--sudo` only with administrator authorization. Services still run as the dedicated user.

The default inbox, publication and diagnostics intervals are 60, 15 and 60 minutes respectively. They can be adjusted with `--poll-interval-s`, `--report-interval-s` and `--diagnostics-interval-s` (seconds). See `hermine-configure --help` or the [deployment reference](src/hermine/orchestrator/README.md#installer-options) for all installer settings.

## Running experiments

### Submit a job

Create a new uniquely named directory inside the WebDAV jobs folder. Upload the campaign file(s) first, then `job.json` last to submit the job. A job ID must contain 1–64 ASCII letters, digits, underscores or hyphens, starting with an alphanumeric character. Never edit or reuse a submitted job ID.

For the approved alias `example`, a minimal submission consists of the following files. The module, tag and arguments are placeholders to replace with those of your application.

`campaign.json`:

```json
{
    "name": "Process dataset",
    "max_retries": 3,
    "tasks": [
        {
            "id": "process",
            "label": "Process dataset",
            "command": [
                "python", "-u", "-m", "example.process",
                "--input", "${INPUT_DIR}",
                "--output", "${ARTIFACTS_DIR}/${JOB_ID}/process"
            ]
        }
    ]
}
```

`job.json`:

```json
{
    "repository": "example",
    "git_ref": "v1.0.0",
    "campaigns": ["campaign.json"]
}
```

List campaigns and tasks in the desired execution order. Each job uses one approved repository and a tag or full commit SHA (not a branch). The controller resolves local variables and `${JOB_ID}`, prepares the corresponding code and runtime, plans the tasks and automatically adds `--reuse` to execution commands. Do not include `--plan` or `--overwrite` in a submission. Use distinct output directories per task and public names and labels that contain no confidential information. Including `${JOB_ID}` is a convenient way to separate experiments.

The `max_retries` setting counts additional attempts beyond the initial attempt. A task may override the campaign's setting. See the [submission and campaign reference](src/hermine/orchestrator/README.md#job-and-campaign-configuration) for all fields and validation rules.

### Monitor progress and retrieve results

Read the following files in the WebDAV job directory:

| File | Purpose |
| --- | --- |
| `receipt.json` | Acknowledgement of the submission and its file hashes. |
| `status.json` | Queue and execution status, repository and resolved Git commit. |
| `progress.md`, `progress.json` | Human- and machine-readable progress across campaigns. |
| `results.json` | Optional aggregate results, published after job success. |
| `errors.json` | Grouped diagnostics from failed preparation and execution attempts, without raw logs. |
| `remove-report.json` | Review and outcome of a removal request, when requested. |

The inbox is scanned hourly and changed reports are published every 15 minutes by default. Allow time for the next cycle, especially for jobs submitted or completed between scans. Failed publications are retried independently of calculations.

#### Retrieve scientific results

A task may write an aggregate JSON object to the job-level path provided in the `HERMINE_RESULTS_FILE` environment variable or as a substituted command argument (`${RESULTS_FILE}`). After successful execution of the entire job, HERMINE validates and freezes this file, then publishes it as `results.json`.

Export only explicitly authorized information. Input data and intermediate artifacts are not uploaded automatically. A missing or invalid export does not imply scientific failure. The default result size limit is 64 KiB; see the [result export reference](src/hermine/orchestrator/README.md#result-export-validation) for details.

#### Troubleshoot a job

When preparation or execution fails, HERMINE reports recognized exception types, source locations and other limited diagnostics in `errors.json` without changes to application code. The report can contain failures from earlier attempts even if a retry succeeds. Read the local logs for the complete error if needed. See [Error reporting](src/hermine/orchestrator/README.md#error-reporting) for what may be published.

Deleting a remote job folder suspends publication after the next successful listing; it does not cancel the job or erase history. Restoring the original submission resumes publication.

### Cancel a job

Upload `cancel.json` containing an empty JSON object (`{}`) to the WebDAV job directory. Cancellation is checked during the publication cycle, at most once every 15 minutes and only for the active job. A queued job with such a file can be cancelled once it starts.

Wait for `status.json` to report `cancelled`. Cancellation is terminal, but does not delete artifacts. To resume calculations using valid previous outputs, submit a new job ID with appropriate output paths and a compatible reuse plan. Do not edit the original submission.

### Remove a job and its artifacts

Removal is a separate, two-step operation for terminal jobs (`success`, `failed`, `rejected`, `interrupted` or `cancelled`). It is never automatic.

1. Keep the original job directory and upload `remove-request.json` containing `{}`.
2. Wait for `remove-report.json` during the ordinary inbox scan (hourly by default).
3. Review its status, listed artifact roots, estimated allocated size and confirmation ID. Only `status: "ready"` permits confirmation.
4. Upload `remove.json` containing the exact ID returned in the report:

   ```json
   {"confirmation_id": "COPY_THE_ID_FROM_REMOVE_REPORT"}
   ```

5. Wait for the next eligible inbox scan and verify the final status and report.

HERMINE removes only proven job-owned artifacts under `ARTIFACTS_DIR`. Shared, reused, unrelated or otherwise unproven outputs are not removed. Verify that no outside process uses the candidate directories. A change in the validated inventory requires a new confirmation. Removal waits until the executor is idle (a disk-blocked preparing job does not prevent it). See [Removal safety](src/hermine/orchestrator/README.md#removal-safety) for nested output roots, protected paths and recovery behavior.

After removal, a minimal local record prevents reuse of the job ID. The orchestrator stops accessing that individual remote job directory after acknowledging the final reports. You can then remove the remote folder yourself.

## Server management

### Diagnostics and disk protection

The WebDAV jobs folder contains `diagnostics.json`, with server uptime, CPU, RAM, swap, NVIDIA GPU and filesystem usage, plus allocated sizes of configured model and artifact directories. It is refreshed hourly by default, on its own schedule even when no job is active. No local paths, filenames or device names are published.

The orchestrator also checks disk space locally before and during jobs. By default, block or inode usage reaching 90%, free space below 1 GiB or an inaccessible monitored filesystem blocks startup or cancels an active job. No artifacts are deleted automatically. See [Disk protection](src/hermine/orchestrator/README.md#disk-protection) to tune thresholds and understand the limits.

### Model synchronization

An optional independent service downloads missing model files from WebDAV into `MODELS_DIR`, without overwriting existing files. Create the remote model folder (default: `models`) and populate it with the approved files before enabling synchronization:

```bash
hermine-configure --with-models --start
```

The systemd user timer runs hourly by default, including while no scientific job is active. Configure a different source folder or timer interval with `--remote-model-root` and `--model-interval-s`. Synchronization reports its outcome as `status.json` in the remote model folder. See the [model synchronization reference](src/hermine/models/README.md) for standalone use, status and manual installation.

### Service management

```bash
systemctl --user status hermine-orchestrator.service
journalctl --user -u hermine-orchestrator.service -f
```

Finish active jobs before stopping or upgrading the orchestrator. Preserve its state and configuration; stop the optional model timer and let synchronization finish before updating its service. After installing the new HERMINE version in the same service environment, run `hermine-configure --replace --start`, retaining the previous options (including `--with-models` if needed). The installer requires affected units to be inactive before replacement.

See [Manage the service](src/hermine/orchestrator/README.md#manage-the-service) and [Manage the timer](src/hermine/models/README.md#manage-the-timer) for service management, recovery and authorized systemd user-manager fallback.

## Integrating applications

Applications declare units, implement the computation, validate and reuse outputs, and maintain persistent unit state and progress. HERMINE validates their plans and supervises the command and reporting protocol without importing application code into the controller.

[MARMOTTA](https://github.com/gwenole-quellec/marmotta) is an optional task execution library implementing this protocol. It handles unit declarations, signatures, state, reuse, parallel execution and progress, allowing applications to focus on their processing logic. See the [application interface](src/hermine/orchestrator/README.md#application-interface) and [runtime requirements](src/hermine/orchestrator/README.md#python-runtime-and-reproducibility) to integrate an application with or without MARMOTTA.

## Development and tests

The Python package lives under `src/hermine/`. From the project directory, install it with pip and run the tests against the installed package:

```bash
python -m pip install .
python -m unittest discover -s tests -v
```

The tests use the standard library, synthetic data, temporary local Git repositories and mocked network/systemd operations. They do not require application packages, a WebDAV account or a running service. Some process-control tests require Linux pidfd support. The source distribution includes the tests; the installed package includes the service templates.

## Acknowledgments

HERMINE was developed as part of the TEDIA project, supported by the French National Research Agency (ANR) under grant [ANR-24-CE45-1133](https://doi.org/10.67599/ANR-24-CE45-1133).
