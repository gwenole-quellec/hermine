"""Read and validate bounded, private JSON configuration files."""

import json
import math
import os
import re
import stat
from pathlib import Path

from hermine.common.state import StateError


MAX_JSON_BYTES = 1024 * 1024


def read_private(path, limit, *, error=StateError):
    """Read an owned regular file, without following a symbolic link."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or info.st_mode & 0o077):
            raise error('Invalid private file')
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise error('Private file exceeds size limit')
    return data


def json_object(data, *, error=ValueError):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise error("Duplicate JSON key")
            result[key] = value
        return result

    def bad_constant(_):
        raise error("Non-finite JSON value")

    def finite_float(value):
        result = float(value)
        if not math.isfinite(result):
            raise error("Non-finite JSON value")
        return result

    try:
        value = json.loads(data.decode("utf-8-sig"), object_pairs_hook=unique,
                           parse_constant=bad_constant, parse_float=finite_float)
    except (ValueError, UnicodeError, RecursionError):
        raise error("Invalid JSON") from None
    if not isinstance(value, dict):
        raise error("Expected a JSON object")
    return value


NAME = re.compile(r'[A-Z_][A-Z0-9_]*')
RESERVED = {'JOB_ID', 'RESULTS_FILE'}


def validate_environment(values):
    if any(not NAME.fullmatch(k) or k in RESERVED or not isinstance(v, str)
           or '\0' in v for k, v in values.items()):
        raise ValueError('Invalid local environment variable')
    return values


def load_environment(path):
    return validate_environment(json_object(read_private(Path(path).expanduser(), MAX_JSON_BYTES))) if path else {}


def model_directory(environment):
    """Return the absolute model destination required by the installer and CLI."""
    value = environment.get('MODELS_DIR')
    if not value or not Path(value).is_absolute():
        raise ValueError('Model sync requires an absolute MODELS_DIR in environment.json')
    return Path(value)
