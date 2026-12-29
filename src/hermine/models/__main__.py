"""Command-line entry point for model synchronization."""

import argparse
import os
from pathlib import Path

from hermine.common.configuration import load_environment, model_directory
from hermine.common.webdav import load_webdav_config

from .synchronize import ModelSync, synchronize_and_report


def main():

    parser = argparse.ArgumentParser(description="Synchronize missing model files from a WebDAV server to a local directory.")
    parser.add_argument(
        "--config", type=Path,
        default=Path.home() / ".config/hermine/webdav.json",
    )
    parser.add_argument(
        "--environment", type=Path,
        default=Path.home() / ".config/hermine/environment.json",
    )
    parser.add_argument("--remote-root", default="models")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--state-dir", type=Path,
        default=Path.home() / ".local/state/hermine-model-sync",
    )
    args = parser.parse_args()
    os.umask(0o077)

    try:
        config = load_webdav_config(args.config)
        environment = load_environment(args.environment)
        sync = ModelSync(
            config, args.remote_root, model_directory(environment),
            dry_run=args.dry_run,
        )
        if args.dry_run:
            return sync.run()
        return synchronize_and_report(
            sync, config, args.remote_root,
            args.state_dir.expanduser() / "state.json",
        )
    except Exception as error:
        print(f"Model synchronization failed ({type(error).__name__})")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
