"""Filesystem and directory usage diagnostics on Linux."""

import os
import subprocess
import time
from pathlib import Path

from hermine.common.filesystems import statvfs_usage


def percentage(used, total):
    return round(100 * used / total, 2) if total else None


def run_command(*args):
    return subprocess.run(
        args,
        check=True,
        capture_output=True,
        timeout=300,
        text=True,
        env={**os.environ, "LC_ALL": "C"},
    ).stdout


def disk_usage():
    """Report mounted filesystems without exposing device names."""
    # Let df select the mounted filesystems (including its usual duplicate
    # filtering), but use the same statvfs accounting as the disk guard.
    output = run_command(
        "df", "--output=target",
        "-x", "tmpfs",
        "-x", "devtmpfs",
        "-x", "squashfs",
        "-x", "efivarfs",
    )

    disks = []

    for line in output.splitlines()[1:]:
        path = line.lstrip()
        if not path.startswith("/"):
            continue
        try:
            disks.append(statvfs_usage(os.statvfs(path)))
        except OSError as exc:
            disks.append({"error": type(exc).__name__})

    return disks


def directory_usage(path, *, include_apparent=True):
    """Measure directory size without crossing filesystem boundaries."""
    start = time.monotonic()

    try:
        path = Path(path).resolve(strict=True)

        if not path.is_dir():
            raise NotADirectoryError

        allocated = int(run_command(
            "du", "-s", "-x", "-B1", "--", str(path)
        ).split(maxsplit=1)[0])

        volume = statvfs_usage(os.statvfs(path))

        result = {
            "allocated_bytes": allocated,
            "filesystem_total_bytes": volume["total_bytes"],
            "filesystem_available_bytes": volume["available_bytes"],
            "filesystem_share_percent": percentage(
                allocated, volume["total_bytes"]
            ),
        }
        if include_apparent:
            result["apparent_bytes"] = int(run_command(
                "du", "-s", "-x", "-B1", "--apparent-size",
                "--", str(path)
            ).split(maxsplit=1)[0])

    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        result = {"error": type(exc).__name__}

    result["duration_s"] = round(time.monotonic() - start, 3)

    return result


def collect_storage(directories=None, *, include_apparent=True):
    """Collect filesystem and optional directory statistics."""
    try:
        disks = disk_usage()
    except (OSError, subprocess.SubprocessError, ValueError) as exc:
        disks = {"error": type(exc).__name__}

    return {
        "filesystems": disks,
        "directories": {
            label: directory_usage(path, include_apparent=include_apparent)
            for label, path in (directories or {}).items()
        },
    }
