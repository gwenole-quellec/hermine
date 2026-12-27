"""Resolve machine-local variables in task arguments, without a shell."""

import re

from hermine.orchestrator.jobs.inbox import MAX_JSON_BYTES, json_object, private_directory
from hermine.orchestrator.jobs.queue import read_private
from hermine.common.state import write_json_atomic


NAME = re.compile(r'[A-Z_][A-Z0-9_]*')
VARIABLE = re.compile(r'\$\{([^{}]*)\}')
RESERVED = {'JOB_ID', 'RESULTS_FILE'}


def validate(values):
    if any(not NAME.fullmatch(k) or k in RESERVED or not isinstance(v, str)
           or '\0' in v for k, v in values.items()):
        raise ValueError('Invalid local environment variable')
    return values


def load_environment(path):
    return validate(json_object(read_private(path, MAX_JSON_BYTES))) if path else {}


def frozen_environment(root, values):
    """Keep the initial mapping for every retry."""
    private_directory(root)
    path = root / 'environment.json'
    if path.exists() or path.is_symlink():
        return load_environment(path)
    if (root / 'execution.json').exists():
        raise ValueError('Missing frozen environment for existing execution')
    write_json_atomic(path, values)
    return values


def expand_argument(value, variables):
    def replace(match):
        name = match[1]
        if name not in variables:
            raise ValueError('Undefined environment variable in task argument')
        return variables[name]
    result = VARIABLE.sub(replace, value)
    if '${' in result:
        raise ValueError('Malformed or nested environment variable')
    return result
