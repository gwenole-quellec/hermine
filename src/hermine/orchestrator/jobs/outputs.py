"""Shared validation of commanded output boundaries and planned roots."""

from pathlib import Path


def canonical_output(value):
    path = Path(value)
    try:
        valid = path.is_absolute() and path == path.resolve() and path != Path('/')
    except (OSError, RuntimeError):
        valid = False
    if not valid:
        raise ValueError('Output must be an absolute canonical local path')
    return path


def output_directory(command):
    """Read the explicit --output of a normalized Python module command."""
    # The interpreter may be the frozen runtime's absolute executable.
    args = command[4:] if tuple(command[1:2]) == ('-u',) else command[3:]
    output = []
    for i, value in enumerate(args):
        if value == '--output' and i + 1 < len(args):
            output.append(args[i + 1])
        elif value.startswith('--output='):
            output.append(value.split('=', 1)[1])
    if len(output) != 1:
        raise ValueError('Expected exactly one explicit output directory')
    return canonical_output(output[0])


def planned_output(command, plan):
    """A plan may refine, but never expand, the commanded output boundary."""
    boundary = output_directory(command)
    root = canonical_output(plan['output_root'])
    if not root.is_relative_to(boundary):
        raise ValueError('Planned output is outside the commanded output directory')
    return root


def validate_unit_outputs(root, plan):
    """Every declared unit and output must remain within the planned tree."""
    for unit in plan['units']:
        directory = canonical_output(unit['output_dir'])
        if not directory.is_relative_to(root):
            raise ValueError('Planned unit is outside the task output directory')
        for name in unit['expected_outputs']:
            relative = Path(name)
            if relative.is_absolute() or '..' in relative.parts or relative == Path('.'):
                raise ValueError('Invalid planned output filename')
            path = directory / relative
            if path != path.resolve() or not path.is_relative_to(root):
                raise ValueError('Planned output is outside the task output directory')


def plan_outputs(commands, frozen):
    """Validate the frozen command/plan correspondence and extract roots.

    Only argv[0] may differ: the plan selects the approved scientific Python.
    """
    if (frozen['version'] != 1 or len(frozen['plans']) != len(commands)
            or len(frozen['configuration']['tasks']) != len(commands)):
        raise ValueError('Invalid campaign plan')
    roots = []
    for command, task, entry in zip(commands, frozen['configuration']['tasks'], frozen['plans']):
        if tuple(task['command'][1:]) != tuple(command[1:]):
            raise ValueError('Plan differs from normalized command')
        root = planned_output(command, entry['plan'])
        if any(root.is_relative_to(other) or other.is_relative_to(root) for other in roots):
            raise ValueError('Planned output directories overlap')
        roots.append(root)
    return tuple(roots)
