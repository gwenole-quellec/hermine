"""Local persistence and locking for HERMINE orchestration."""

import fcntl
import json
import os
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path


class StateError(RuntimeError):
    """An invalid, inconsistent or inaccessible task state."""


class TaskLockedError(StateError):
    """Another process holds the task lock."""


def utc_now():
    """Return a UTC timestamp suitable for JSON reports."""

    return datetime.now(timezone.utc).isoformat()


def read_json(path):
    """Read JSON, reporting corrupt files instead of treating them as absent."""

    path = Path(path)

    try:

        with path.open(encoding="utf-8") as stream:
            return json.load(stream)

    except (OSError, ValueError) as error:
        raise StateError(f"Cannot read JSON file {path}: {error}") from error


def sync_directory(path):
    """Persist changes to a directory's entries."""
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_text_atomic(path, text):
    """Write UTF-8 text through a temporary file in the same directory.

    Flush the file and directory on Linux before reporting success.
    Readers see either the previous record or the new complete record.
    """

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None

    try:

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=f".{path.name}.",
            suffix=".tmp",
            delete=False
        ) as stream:

            temporary = Path(stream.name)
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())

        os.replace(temporary, path)

        # Persist the rename as well as the contents of the file.
        sync_directory(path.parent)

    finally:

        if temporary is not None:
            temporary.unlink(missing_ok=True)


def write_json_atomic(path, value):
    """Serialize before replacing a file, rejecting invalid JSON values."""

    text = json.dumps(value, indent=4, ensure_ascii=True, allow_nan=False) + "\n"
    write_text_atomic(path, text)


@contextmanager
def task_lock(output_root):
    """Prevent concurrent writers to one task output root on Linux.

    Keep the lock file: removing it could allow two independent locks.
    The OS releases the lock when the owning file descriptor is closed.
    """

    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)
    path = root / ".task.lock"

    with path.open("a+b") as stream:

        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise TaskLockedError(f"Task already locked: {root}") from error

        try:
            yield stream.fileno()
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
