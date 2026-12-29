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

## Getting started

- [Configure and install](#1-configure-and-install)
- [Submit a job](#2-submit-a-job)
- [Monitor progress and retrieve results](#3-monitor-progress-and-retrieve-results)
- [Cancel a job](#4-cancel-a-job)
- [Remove a job and its artifacts](#5-remove-a-job-and-its-artifacts)
- [Monitor and maintain the server](#6-monitor-and-maintain-the-server)
- [Integrate applications](#7-integrate-applications)

## 1. Configure and install

### Local configuration

Install Git and Python 3.11 or later on a Linux machine with systemd. The controller itself has no external Python dependencies. Install HERMINE with pip in the service user's dedicated Python virtual environment. From the project directory:

```bash
python3 -m venv ~/.venvs/hermine
source ~/.venvs/hermine/bin/activate
pip install hermine
mkdir -p -m 700 ~/.config/hermine
mkdir -p ~/hermine-work/artifacts ~/hermine-work/models
```

The installed controller runs independently of the project directory.

Create the WebDAV jobs folder (e.g. `jobs`) on your server and create the local file `~/.config/hermine/webdav.json`:

```json
{
    "url": "https://webdav.example.org/files/ACCOUNT/",
    "login": "LOGIN",
    "password": "APP_PASSWORD",
    "report_root": "jobs"
}
```

Replace the endpoint and credentials with those of your deployment. Use a separate WebDAV jobs folder and local state directory for each independent deployment to prevent duplicate execution.

Create `~/.config/hermine/environment.json` with paths and variables appropriate for your applications:

```json
{
    "INPUT_DIR": "/absolute/path/to/inputs",
    "ARTIFACTS_DIR": "/home/USER/hermine-work/artifacts",
    "MODELS_DIR": "/home/USER/hermine-work/models",
    "WORKERS": "4"
}
```

All values must be strings. Keep artifacts, models and persistent state separate from the installed package and its virtual environment. `ARTIFACTS_DIR` is required for managed artifact removal and `MODELS_DIR` for optional model synchronization. Use separate directories to avoid counting the same files twice in diagnostics.

Approve external applications in `~/.config/hermine/repositories.json`:

```json
{
    "example": {
        "github": "owner/example-project",
        "source_root": "src"
    }
}
```

Replace the example alias, repository and source layout with those of your application. No manual clone is required: the controller fetches the approved repository and creates a detached worktree at the requested revision. Application dependencies are installed automatically from the pinned `pyproject.toml`. The machine must have approved HTTPS access to GitHub and PyPI, including package download endpoints. See the [repository and runtime reference](src/hermine/orchestrator/README.md#approved-repositories) for details.

For private GitHub repositories, configure persistent, non-interactive Git authentication as the service user before submitting jobs. See [private repository authentication](src/hermine/orchestrator/README.md#private-repository-authentication) for setup instructions and a connection test. Public repositories normally require no credentials.

Keep the configuration files private and owned by the service user. The environment and repository registry files are optional when their features are not needed.

```bash
chmod 700 ~/.config/hermine
chmod 600 ~/.config/hermine/webdav.json
# If created:
chmod 600 ~/.config/hermine/environment.json ~/.config/hermine/repositories.json
```

### Install the services

As the service user, with the installed package in the desired Python environment:

```bash
hermine-configure --dry-run
hermine-configure --start
```

By default only the orchestrator is installed and enabled. The installer enables lingering by default (if not already enabled), so user services can run at boot and after logout. To include hourly model synchronization, use the following command. Create the WebDAV model folder (default: `models`) and place the approved model files there before enabling synchronization. The model service runs once per timer activation and exits; it is not a second permanent daemon.

```bash
hermine-configure --with-models --start
```

On hosts where access to the systemd user manager or enabling lingering fails, add `--sudo` if administrator privileges have been authorized. The installer checks whether lingering is already enabled, attempts direct access first, and never runs the application services as root. If enabling lingering fails without authorization for elevated privileges, the installer stops before installing the units. Use `--no-linger` only if you intentionally want to leave lingering unchanged; without it enabled, user services may stop after logout or fail to start at boot.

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

The installer discovers the optional environment and registry files when present, uses the installed package and current interpreter, and reuses identical unit files. The orchestrator creates the default state directory `~/.local/state/hermine` automatically. It does not stop or restart running jobs. Omitting `--with-models` leaves an already installed model timer untouched; disable it explicitly if it is no longer wanted. See `hermine-configure --help` for the available options. The same installer is available as `python -m hermine.configure`. The console commands `hermine-orchestrator`, `hermine-models` and `hermine-diagnostics` are equivalent to their respective `python -m hermine.<module>` commands.

For advanced settings or manual installation, see the [orchestrator reference](src/hermine/orchestrator/README.md) and [model synchronization reference](src/hermine/models/README.md).

## 2. Submit a job

Create a unique subdirectory in the WebDAV jobs folder (1–64 ASCII letters, digits, underscores or hyphens, starting with an alphanumeric character). Upload the campaign file(s) first and `job.json` last. Never edit or reuse a submitted job ID.

For example, with the approved application alias `example`, use the following two files. Replace the tag, module and application-specific arguments with those of your application; these placeholders are not a runnable application.

`campaign.json`:

```json
{
    "name": "Process dataset",
    "check_interval_s": 60,
    "report_interval_s": 900,
    "retry_delay_s": 60,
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

- Set `repository` to an explicitly approved local alias, and `git_ref` to a tag or full commit SHA reachable from its approved origin, not a branch name or URL.
- List campaign files in execution order (up to 32 distinct files, 1 MiB per JSON file); all campaigns use the same pinned revision.
- Invoke tracked Python modules using `python` or `python3`, optionally `-u`, then `-m`. Keep task IDs and labels unique within each campaign, use distinct task output directories and supply application-specific input arguments. Campaign names and task labels may contain 1–128 printable Unicode characters on a single line; they must not be blank or contain confidential information.
- The supervisor adds `--reuse`. Do not include `--plan` or `--overwrite` in a submitted command. `max_retries` excludes the initial attempt and can be overridden per task.
- Command arguments support substitution of the local environment variables, plus `${JOB_ID}` and `${RESULTS_FILE}`, without shell evaluation. The resolved local variable mapping is frozen for each job and its retries.

The controller acknowledges immutable submissions and processes queued jobs sequentially. The installed controller is not modified by jobs. See the [application interface](src/hermine/orchestrator/README.md#application-interface) for task implementation requirements.

## 3. Monitor progress and retrieve results

Read the following files from the job's WebDAV directory:

| File | Purpose |
| --- | --- |
| `receipt.json` | Acknowledgement of the submitted job and file hashes. |
| `status.json` | Queued/running/terminal status, repository and resolved Git commit. |
| `progress.md`, `progress.json` | Human- and machine-readable progress across campaigns. |
| `results.json` | Optional aggregate results, published after job success. |
| `errors.json` | Grouped diagnostics from failed preparation and task attempts, without raw logs. |
| `remove-report.json` | Review and outcome of a removal request, if requested. |

The inbox is scanned hourly and changed job reports are published every 15 minutes by default when installed with `hermine-configure`. Failed publications are retried independently of calculations. A job that has not yet been acknowledged may simply be waiting for the next inbox scan. Error reports use the same publication cycle and require no changes to application code. See the [error-reporting reference](src/hermine/orchestrator/README.md#error-reporting) for the disclosure rules.

### Retrieve scientific results

The application may write an aggregate JSON object to the job-level `HERMINE_RESULTS_FILE` environment variable (also available in command arguments as `${RESULTS_FILE}`). For example, the final task can use this file to export summary statistics. Once the job succeeds, the controller validates and freezes that file, then publishes it as `results.json` in the same WebDAV job directory. Download it from there; it may appear during a later publication cycle.

Only data explicitly selected and authorized for export by the application should be included. Intermediate files and input data are not uploaded automatically. The default result size limit is 64 KiB; see the [orchestrator options](src/hermine/orchestrator/README.md#command-line-options) to change it (maximum 1 MiB). A missing or invalid result export does not imply scientific failure.

Deleting a remote job folder suspends publication after the next successful listing; it does not cancel the job or erase history. Restoring the original submission resumes publication.

## 4. Cancel a job

Upload a file named `cancel.json` containing an empty JSON object to the job's WebDAV directory:

```json
{}
```

The controller checks for cancellation only for the active job, at most once every 15 minutes, during its publication cycle. A queued job with a cancellation file present can be cancelled after it starts. Wait for `status.json` to report `cancelled`: the next job does not start until cancellation is complete and the previous job's processes and attempt locks are no longer active.

Cancellation is terminal but does not delete artifacts. To resume calculations using valid existing outputs, submit a new job ID with the appropriate reuse plan. Do not edit the old submission.

## 5. Remove a job and its artifacts

Removal is a separate, two-step operation for terminal jobs (`success`, `failed`, `rejected`, `interrupted` or `cancelled`). It is never automatic.

1. Keep the original job directory and upload `remove-request.json` containing `{}`.
2. Wait for `remove-report.json` during the ordinary inbox scan (hourly by default).
3. Review the report. Only `status: "ready"` permits confirmation; check the listed artifact roots relative to `ARTIFACTS_DIR`, estimated allocated size and confirmation ID.
4. Upload `remove.json` containing the exact ID returned in the report:

   ```json
   {"confirmation_id": "COPY_THE_ID_FROM_REMOVE_REPORT"}
   ```

5. Wait for the next eligible inbox scan and verify the final status and report.

Only proven job-owned artifact roots under the configured `ARTIFACTS_DIR` are eligible. Shared, reused, manually produced or otherwise unproven outputs, protected paths and mounted subtrees are not deleted. The report is revalidated before deletion; a changed inventory requires a new confirmation. Verify that no outside process uses the candidate directories: the controller cannot infer dependencies in unrelated applications. Removal waits until the executor is idle (a disk-blocked preparing job does not prevent it).

On completion, the detailed local job metadata and eligible artifacts are deleted. A permanent minimal `removed` record prevents resubmission of the job ID. After final report acknowledgement, the controller no longer accesses that individual WebDAV directory. The remote reports are retained; remove the WebDAV directory yourself after verifying the final report. See the [removal safety reference](src/hermine/orchestrator/README.md#removal-safety) for additional safeguards and recovery behavior.

## 6. Monitor and maintain the server

### Server diagnostics and disk protection

The WebDAV jobs folder itself contains `diagnostics.json`, with server uptime, CPU, RAM, swap, NVIDIA GPU and filesystem usage, plus allocated sizes of configured model and artifact directories. It is refreshed hourly by default, even while the executor is idle, on its own configurable schedule (`--diagnostics-interval-s`). No local paths, filenames or device names are published in this report.

For a fresh local measurement:

```bash
python -m hermine.diagnostics --directory Artifacts ~/hermine-work/artifacts \
    --directory Models ~/hermine-work/models
```

The controller also checks local storage before and during scientific jobs. By default, block or inode usage reaching 90%, free space below 1 GiB, or an inaccessible monitored filesystem blocks startup or cancels an active job. No artifacts are automatically deleted. See the [disk protection reference](src/hermine/orchestrator/README.md#disk-protection) to tune thresholds and understand the limits.

### Manage and upgrade the services

```bash
systemctl --user status hermine-orchestrator
journalctl --user -u hermine-orchestrator -f
```

Finish active jobs before stopping or upgrading the orchestrator. Preserve its state directory and local configuration. Stop the optional model timer and let any synchronization finish before updating its service. After installing the new package version in the same service environment, run `hermine-configure --replace --start`, retaining the previous options (including `--with-models` when needed). The installer requires affected units to be inactive before replacement.

The [orchestrator reference](src/hermine/orchestrator/README.md#manage-the-service) documents service management and recovery; the [model reference](src/hermine/models/README.md#manage-the-timer) documents synchronization status and timer management.

## 7. Integrate applications

Applications are responsible for declaring their processing units, validating and reusing outputs, and reporting progress. [MARMOTTA](https://github.com/gwenole-quellec/marmotta) is an optional task execution library implementing this interface; the controller does not depend on it. See the [application interface and runtime reference](src/hermine/orchestrator/README.md#application-interface) for the full protocol.

## Development and tests

The Python package lives under `src/hermine/`. From the project directory, install it with pip and run the tests against the installed package:

```bash
python -m pip install .
python -m unittest discover -s tests -v
```

The tests use the standard library, synthetic data, temporary local Git repositories and mocked network/systemd operations. They do not require application packages, a WebDAV account or a running service. Some process-control tests require Linux pidfd support. The source distribution includes the tests; the installed package includes the service templates.

## Acknowledgments

HERMINE was developed as part of the TEDIA project, supported by the French National Research Agency (ANR) under grant [ANR-24-CE45-1133](https://doi.org/10.67599/ANR-24-CE45-1133).
