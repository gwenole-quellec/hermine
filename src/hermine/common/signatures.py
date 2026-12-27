"""Canonical JSON and independent code hashes for campaign supervision."""

import hashlib
import json
import stat
from pathlib import Path


CHUNK_SIZE = 1024 * 1024


def canonical_json(value):
    """Serialize JSON data deterministically, rejecting non-finite numbers.

    Configuration values must be JSON-compatible, with string dictionary
    keys. Convert paths and other application-specific types explicitly.
    """

    def check_keys(item):

        if isinstance(item, dict):

            for key, child in item.items():

                if not isinstance(key, str):
                    raise TypeError("Signature dictionary keys must be strings")

                check_keys(child)

        elif isinstance(item, (list, tuple)):

            for child in item:
                check_keys(child)

    check_keys(value)

    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False
    )


def _regular_file(path):
    """Resolve an existing regular file and obtain its metadata."""

    path = Path(path).expanduser().resolve(strict=True)
    metadata = path.stat()

    if not stat.S_ISREG(metadata.st_mode):
        raise ValueError(f"Expected a regular file: {path}")

    return path, metadata


def _stat_key(metadata):
    """Identify a file snapshot while reading its contents."""

    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns
    )


def _hash_file(path, metadata):
    """Hash a file in bounded memory and detect changes during reading."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:

        while True:

            chunk = stream.read(CHUNK_SIZE)

            if not chunk:
                break

            digest.update(chunk)

    if _stat_key(path.stat()) != _stat_key(metadata):
        raise RuntimeError(f"File changed while computing its hash: {path}")

    return digest.hexdigest()


def code_signature(paths):
    """Hash explicitly declared code dependencies, independent of order.

    Changes to timestamps alone do not invalidate code. Absolute paths
    distinguish files with identical basenames in different directories.
    """

    result = {}

    for path in paths:

        path, metadata = _regular_file(path)
        key = str(path)

        if key not in result:
            result[key] = _hash_file(path, metadata)

    return dict(sorted(result.items()))
