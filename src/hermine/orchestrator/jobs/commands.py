"""Normalize and resolve submitted Python module commands."""

import re

from hermine.common.state import StateError
from hermine.orchestrator.jobs.environment import expand_argument


class ExecutionError(StateError):
    """An invalid local execution state or campaign."""


def command_key(command):
    if (not isinstance(command, list) or not all(isinstance(x, str) and x and '\0' not in x for x in command)
            or not command or command[0] not in ('python', 'python3')):
        raise ExecutionError('Only Python module commands are supported')
    args = command[1:]
    if args[:1] == ['-u']:
        args = args[1:]
    if (len(args) < 2 or args[0] != '-m'
            or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*', args[1])):
        raise ExecutionError('Only Python module commands are supported')
    if any(x.split('=', 1)[0] in ('--plan', '--overwrite', '--') for x in args[2:]):
        raise ExecutionError('Unsafe task execution mode')
    return ('python', '-u', *[x for x in args if x != '--reuse'])


def resolve_command(command, variables):
    command = command_key(command)
    args = [expand_argument(value, variables) for value in command[4:]]
    return command_key([*command[:4], *args])
