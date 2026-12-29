# Model synchronization reference

HERMINE downloads missing model files from WebDAV independently of the orchestrator. The tool uses only the Python standard library. See the [main README](../../../README.md#model-synchronization) for installation.

## How synchronization works

The tool recursively scans the remote folder, checks free disk space, validates downloads against a strong remote ETag and expected size, and publishes files atomically without overwriting existing files.

A size mismatch on an existing file triggers a warning. Remote deletions do not delete local files. Equal sizes do not prove content identity: use distinct filenames for different model versions. Hidden and temporary files and the root status report are skipped.

## Run synchronization

### Local configuration

Use the [same private configuration files](../../../README.md#local-configuration) as the orchestrator. Set `MODELS_DIR` to a persistent absolute path outside the installed package; symbolic links in local paths are refused. Create the remote model folder (default: `models`).

### Manual synchronization

```bash
python -m hermine.models --dry-run
python -m hermine.models
```

A dry run lists planned downloads without modifying files or publishing a report.

## Monitoring

Each real synchronization attempts to publish `status.json` in the remote model folder, including timestamps, host name, local model filenames and sizes, downloads, counts, errors and warnings. Use it only in an authorized deployment. The local state records the last successful synchronization; `warning` and `error` statuses return a nonzero exit code.

## Configuration and deployment

### Automatic installation

To install and start model synchronization alongside the orchestrator:

```bash
hermine-configure --with-models --start
```

Synchronization is not installed by default. Its timer runs a oneshot service hourly. Set `--model-interval-s` in whole seconds to use a custom delay after each synchronization finishes, or `--remote-model-root` to change the source folder. See the [installer options](../orchestrator/README.md#installer-options).

### Command-line options

Run the installed tool with `python -m hermine.models` (or `hermine-models`).

| Option | Default | Purpose |
| --- | --- | --- |
| `--config` | `~/.config/hermine/webdav.json` | Private WebDAV configuration. |
| `--environment` | `~/.config/hermine/environment.json` | Local environment containing `MODELS_DIR`. |
| `--remote-root` | `models` | Relative WebDAV folder containing model files. |
| `--state-dir` | `~/.local/state/hermine-model-sync` | Separate persistent synchronization state. |
| `--dry-run` | Off | Preview downloads without modifying files or publishing a report. |

### Manual installation as a user service

Copy the provided [oneshot service](hermine-model-sync.service.example) and [timer](hermine-model-sync.timer.example), then adapt the installed service to your installed package, interpreter and configuration:

```bash
PACKAGE=$(python -c 'from pathlib import Path; import hermine; print(Path(hermine.__file__).parent)')
mkdir -p ~/.config/systemd/user
cp "$PACKAGE"/models/hermine-model-sync.service.example ~/.config/systemd/user/hermine-model-sync.service
cp "$PACKAGE"/models/hermine-model-sync.timer.example ~/.config/systemd/user/hermine-model-sync.timer
nano ~/.config/systemd/user/hermine-model-sync.service
```

For example, with a Python 3.11 installation in `~/.venvs/hermine`, use these settings in the existing `[Service]` section, retaining the other template directives:

```ini
WorkingDirectory=%h/.venvs/hermine/lib/python3.11/site-packages/hermine
ExecStart=%h/.venvs/hermine/bin/python -u -m hermine.models \
    --config %h/.config/hermine/webdav.json \
    --environment %h/.config/hermine/environment.json \
    --remote-root models \
    --state-dir %h/.local/state/hermine-model-sync
```

Set `WorkingDirectory` to the actual package directory printed above. The service runs one synchronization and exits. Adapt `OnCalendar` in the timer if needed; the default is hourly. `Persistent=true` permits a catch-up run after downtime. Enable the timer, not the oneshot service. Lingering is enabled by default by the automatic installer. For unattended operation at boot and after logout with manual installation, follow the [user-manager setup](../orchestrator/README.md#systemd-user-service). If the direct user-bus connection fails, use the authorized [alternative user-manager access](../orchestrator/README.md#manage-the-service) with the model unit names.

```bash
systemctl --user daemon-reload
systemctl --user enable --now hermine-model-sync.timer
```

## Manage the timer

```bash
systemctl --user list-timers hermine-model-sync.timer
systemctl --user status hermine-model-sync.service
journalctl --user -u hermine-model-sync.service
```

Start an immediate synchronization with `systemctl --user start hermine-model-sync.service`. Disable scheduled synchronization with `systemctl --user disable --now hermine-model-sync.timer`; this does not stop a synchronization that is already running.

Before upgrading the package or replacing its unit, stop the timer and let any active synchronization finish. The service and timer names and local synchronization state remain unchanged across upgrades.
