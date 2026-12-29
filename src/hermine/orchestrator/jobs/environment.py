"""Resolve machine-local variables in task arguments, without a shell."""

import re

from hermine.common.configuration import load_environment
from hermine.orchestrator.jobs.inbox import private_directory
from hermine.common.state import write_json_atomic


VARIABLE = re.compile(r'\$\{([^{}]*)\}')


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
