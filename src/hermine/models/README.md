# Model synchronization reference

The model synchronization tool downloads missing model files from a WebDAV folder into a local model directory, independently of the orchestrator. It requires only the Python standard library. The [main README](../../../README.md#install-the-services) describes the optional installation through `hermine-configure --with-models`; the model service and timer are not installed by default. The installer accepts `--model-interval-s` (whole seconds; default: 3600). The default calendar timer is hourly; custom intervals use a monotonic timer and wait the configured delay after each synchronization finishes.

## Command-line options

Run `python -m hermine.models` after installing the package. The tool uses the [same private WebDAV and environment configuration files](../../../README.md#local-configuration) as the orchestrator, with `MODELS_DIR` set to a persistent absolute directory outside the installed package.

| Option | Default | Purpose |
| --- | --- | --- |
| `--config` | `~/.config/hermine/webdav.json` | Private WebDAV configuration. |
| `--environment` | `~/.config/hermine/environment.json` | Local environment containing `MODELS_DIR`. |
| `--remote-root` | `models` | Relative WebDAV folder containing model files. |
| `--state-dir` | `~/.local/state/hermine-model-sync` | Separate persistent synchronization state. |
| `--dry-run` | Off | Preview downloads without modifying files or publishing a report. |

### Manual synchronization

```bash
python -m hermine.models --dry-run
python -m hermine.models
```

Only missing files are downloaded. Downloads use a strong remote ETag and validate the expected size before publishing the local file atomically without overwriting existing files. An existing file of a different size is reported as a warning, not replaced. A dry run lists planned downloads without modifying files or publishing a report.

A real synchronization publishes `status.json` in the remote model folder, including the host name, local model file names and sizes, synchronization counts, errors and warnings. Review this report to monitor synchronization. Use it only in an authorized deployment. The local state directory records the last successful synchronization.

## Manual installation as a user service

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

### Manage the timer

```bash
systemctl --user list-timers hermine-model-sync.timer
systemctl --user status hermine-model-sync.service
journalctl --user -u hermine-model-sync.service
```

Start an immediate synchronization with `systemctl --user start hermine-model-sync.service`. Disable scheduled synchronization with `systemctl --user disable --now hermine-model-sync.timer`; this does not stop a synchronization that is already running.

Before upgrading the package or replacing its unit, stop the timer and let any active synchronization finish. The service and timer names and local synchronization state remain unchanged across upgrades.
