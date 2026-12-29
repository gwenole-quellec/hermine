"""Bounded, local extraction of public diagnostics from Python failures.

Logs are untrusted: never publish their messages, source snippets or paths.
Only an explicit raise in the pinned Git tree can supply a message template.
"""

import ast
import builtins
from collections import Counter
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import uuid

from hermine.common.state import StateError, write_json_atomic
from hermine.common.validation import valid_id
from hermine.orchestrator.jobs.inbox import FILENAME, MAX_JSON_BYTES, json_object
from hermine.orchestrator.jobs.queue import read_private


MAX_LOG_BYTES = 16 * 1024 * 1024
MAX_LINE_BYTES = 8192
MAX_SOURCE_BYTES = 512 * 1024
MAX_GROUPS = 256
MAX_SOURCE_FILES = 64
FIELDS = ('task', 'exception', 'message', 'file', 'function', 'line')
IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]{0,127}')
SOURCE_PATH = re.compile(r'(?:[A-Za-z0-9_][A-Za-z0-9_.-]*/)*[A-Za-z0-9_][A-Za-z0-9_.-]*\.py')
FRAME = re.compile(r'^\s*File "([^"\r\n]+)", line ([0-9]{1,8})(?:, in ([A-Za-z_][A-Za-z0-9_]*|<module>))?\s*$')
EXCEPTION = re.compile(r'^([A-Za-z_][A-Za-z0-9_.]{0,127})(?::.*)?$')
BUILTIN_EXCEPTIONS = frozenset(
    name for name, value in vars(builtins).items()
    if isinstance(value, type) and issubclass(value, BaseException)
)
MODULE_ERROR = re.compile(
    r'^.*?: Error while finding module specification for .*? \(ModuleNotFoundError: .*\)$')
CHAIN = ('During handling of the above exception, another exception occurred:',
         'The above exception was the direct cause of the following exception:')


def error_entry(exception=None, *, task=None, message=None, file=None,
                function=None, line=None):
    return dict(task=task, exception=exception, message=message, file=file,
                function=function, line=line, occurrences=1)


def exception_entry(error, task=None):
    """Controller exception: report its type, never str(error)."""
    # Controller wrappers often use explicit causes; preserve the real type
    # without reading or serializing the exception message.
    original = error.__cause__ or error
    return error_entry(type(original).__name__, task=task)


def safe_template(node):
    """Extract literals without evaluating expressions or including their values."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        value = node.value
    elif isinstance(node, ast.JoinedStr):
        value = ''.join(v.value if isinstance(v, ast.Constant) else '<value>'
                        for v in node.values)
    else:
        return None
    # Deliberately conservative; even static code can contain confidential
    # literals. Do not export path/URL/email-like strings, control characters,
    # credential-like text, identifiers containing digits or long tokens.
    if (not 1 <= len(value) <= 240 or not value.isprintable()
            or any(c in value for c in '/\\@{}')
            or re.search(r'\b(?:password|passwd|secret|token|credential|authorization|api[_ -]?key)\b',
                         value, re.I)
            or re.search(r'\b\w*\d\w*\d\w*\b|[A-Za-z0-9_-]{32,}', value)):
        return None
    return value


class PinnedSource:
    """Parse only tracked regular Python blobs from the selected commit."""

    def __init__(self, checkout):
        self.checkout = Path(checkout)
        self.commit = self.checkout.name
        self.cache = {}

    def git(self, *args):
        env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}
        env.update(GIT_TERMINAL_PROMPT='0', GIT_NO_REPLACE_OBJECTS='1')
        return subprocess.run(['git', '--literal-pathspecs', *args], cwd=self.checkout,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, timeout=5, check=True, env=env).stdout

    def tree(self, relative):
        if relative not in self.cache:
            if len(self.cache) >= MAX_SOURCE_FILES:
                return None
            self.cache[relative] = None
            try:
                entry = self.git('ls-tree', self.commit, '--', relative).decode('ascii').rstrip('\n')
                match = re.fullmatch(r'100(?:644|755) blob ([0-9a-f]{40})\t' + re.escape(relative), entry)
                if match is None:
                    return None
                blob = match[1]
                if int(self.git('cat-file', '-s', blob)) > MAX_SOURCE_BYTES:
                    return None
                self.cache[relative] = ast.parse(self.git('cat-file', 'blob', blob))
            except (OSError, UnicodeError, ValueError, SyntaxError, RecursionError, subprocess.SubprocessError):
                pass
        return self.cache[relative]

    def locate(self, frames, exception):
        if not re.fullmatch(r'[0-9a-f]{40}', self.commit):
            return None
        for filename, line, function in reversed(frames):
            path = Path(filename)
            if not path.is_absolute() or not path.is_relative_to(self.checkout):
                continue
            relative = path.relative_to(self.checkout).as_posix()
            if not SOURCE_PATH.fullmatch(relative) or len(relative) > 256:
                continue
            tree = self.tree(relative)
            if tree is None:
                continue
            # Verify the line/function against the actual pinned Python source.
            nodes = [n for n in ast.walk(tree) if getattr(n, 'lineno', 0) <= line
                     <= getattr(n, 'end_lineno', 0)]
            if not nodes:
                continue
            scopes = [n for n in nodes if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]
            expected = max(scopes, key=lambda n: n.lineno).name if scopes else '<module>'
            if function != expected or (expected != '<module>' and not IDENTIFIER.fullmatch(expected)):
                continue
            # An outer application frame is useful, but a message template is
            # attributable only to the actual innermost traceback frame.
            template, verified = None, False
            if (filename, line, function) == frames[-1]:
                for node in nodes:
                    if not isinstance(node, ast.Raise) or not isinstance(node.exc, ast.Call):
                        continue
                    target = node.exc.func
                    name = target.id if isinstance(target, ast.Name) else (
                        target.attr if isinstance(target, ast.Attribute) else None)
                    if name == exception:
                        verified = True
                        if node.exc.args:
                            template = safe_template(node.exc.args[0])
                        break
            return relative, expected, line, template, verified
        return None


def group(entries):
    counts = Counter()
    for entry in entries:
        key = tuple(entry[field] for field in FIELDS)
        if key in counts or len(counts) < MAX_GROUPS:
            counts[key] += entry['occurrences']
    return [dict(zip(FIELDS, key), occurrences=count)
            for key, count in sorted(counts.items(), key=lambda item: repr(item[0]))]


def extract_errors(lines, checkout, task=None):
    """Recognize ordinary Python tracebacks, including printed worker traces.

    Chained tracebacks describe one occurrence; prefer the original error.
    Text outside tracebacks (including per-unit summaries) is ignored.
    """
    source = PinnedSource(checkout)
    frames = None
    pending = None
    chained = False
    entries = []
    locations = {}
    for line in lines:
        if len(line) > MAX_LINE_BYTES:
            frames = None
            continue
        line = line.rstrip('\r\n')
        if line.strip() in CHAIN and pending is not None:
            chained = True
            continue
        if 'Traceback (most recent call last):' in line:
            if pending is not None and not chained:
                entries.append(pending)
                pending = None
            frames = []
            continue
        if frames is None:
            # CPython's -m launcher sometimes reports import failure without
            # a traceback. Match the fixed launcher wording, not its values.
            if MODULE_ERROR.fullmatch(line):
                if pending is not None:
                    entries.append(pending)
                pending = error_entry('ModuleNotFoundError', task=task)
            continue
        match = FRAME.fullmatch(line)
        if match:
            frames.append((match[1], int(match[2]), match[3] or '<module>'))
            if len(frames) > 128:
                del frames[0]
            continue
        match = EXCEPTION.fullmatch(line)
        if not match or not frames:
            continue
        name = match[1].rsplit('.', 1)[-1]
        key = (tuple(frames), name)
        if key in locations:
            location = locations[key]
        else:
            location = source.locate(frames, name)
            if len(locations) < 512:
                locations[key] = location
        file, function, number, message, verified = location or (None, None, None, None, False)
        entry = error_entry(name if name in BUILTIN_EXCEPTIONS or verified else None,
                            task=task, message=message, file=file, function=function, line=number)
        if pending is None or (pending['exception'] is None and entry['exception'] is not None):
            pending = entry
        frames = None
        chained = False
        # Bound both memory and the work of processing high-volume failures.
        if len(entries) >= 10000:
            break
    if pending is not None:
        entries.append(pending)
    return group(entries)


def log_lines(path):
    """Read a bounded tail of an owned, private regular file, without symlinks."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            return
        start = max(0, info.st_size - MAX_LOG_BYTES)
        stream.seek(start)
        if start:
            stream.readline(MAX_LINE_BYTES)
        remaining = MAX_LOG_BYTES
        while remaining:
            line = stream.readline(min(MAX_LINE_BYTES + 1, remaining))
            if not line:
                break
            remaining -= len(line)
            if len(line) > MAX_LINE_BYTES:
                while remaining and not line.endswith(b'\n'):
                    line = stream.readline(min(MAX_LINE_BYTES, remaining))
                    remaining -= len(line)
                yield ' ' * (MAX_LINE_BYTES + 1)
            else:
                yield line.decode('utf-8', errors='replace')


def log_errors(path, checkout, task=None):
    try:
        return extract_errors(log_lines(path), checkout, task) or [error_entry(task=task)]
    except Exception:
        return [error_entry(task=task)]


def record(path, entries):
    """Best-effort atomic record; reporting must never affect task execution."""
    try:
        write_json_atomic(path, group(entries))
    except Exception:
        print('Local error report unavailable', flush=True)


def record_event(directory, entries):
    record(directory / (uuid.uuid4().hex + '.json'), entries)


def valid_entry(entry):
    """Validate the restricted local diagnostic schema before publication."""
    if not isinstance(entry, dict) or set(entry) != {*FIELDS, 'occurrences'}:
        return False
    task, exception, message, file, function, line = (entry[key] for key in FIELDS)
    return (
        (task is None or valid_id(task))
        and (exception is None or isinstance(exception, str) and IDENTIFIER.fullmatch(exception))
        and (message is None or isinstance(message, str) and safe_template(ast.Constant(message)) == message)
        and (file is None or isinstance(file, str) and len(file) <= 256 and SOURCE_PATH.fullmatch(file))
        and (function is None or isinstance(function, str) and (function == '<module>' or IDENTIFIER.fullmatch(function)))
        and (line is None or type(line) is int and 1 <= line <= 99999999)
        and type(entry['occurrences']) is int and 0 < entry['occurrences'] <= 10001
    )


def read_entries(path):
    try:
        entries = json.loads(read_private(path, MAX_JSON_BYTES))
        if not isinstance(entries, list) or len(entries) > MAX_GROUPS:
            return []
        return [entry for entry in entries if valid_entry(entry)]
    except (StateError, OSError, ValueError, TypeError):
        return []


def record_preparation(root, error):
    """Persist the few job-level preparation failures under the executor lock."""
    path = root / 'preparation-errors.json'
    record(path, [*read_entries(path), exception_entry(error)])


def job_errors(root, row):
    """Merge durable records, using submitted campaign filenames, not log text."""
    entries = []
    entries.extend(dict(entry, campaign=None)
                   for entry in read_entries(root / 'preparation-errors.json')
                   if entry['task'] is None)
    if (root / 'execution.json').is_file():
        state = json_object(read_private(root / 'execution.json', MAX_JSON_BYTES))
        if any(state.get(key) != row.get(key) for key in ('job_id', 'repository', 'git_commit')):
            raise ValueError('Error report does not match job')
        for i, campaign in enumerate(state['campaigns'], 1):
            name = campaign['name']
            if not isinstance(name, str) or not FILENAME.fullmatch(name):
                raise ValueError('Invalid error report campaign')
            directory = root / f'campaign-{i:03d}'
            config = json_object(read_private(directory / 'campaign.json', MAX_JSON_BYTES))
            tasks = {task['id'] for task in config['tasks'] if valid_id(task.get('id'))}
            paths = [*sorted((directory / 'run/errors').glob('*.json')),
                     *sorted((directory / 'attempts').glob('*/errors.json')),
                     *sorted((directory / 'run/attempts').glob('*/*/errors.json'))]
            for path in paths:
                for entry in read_entries(path):
                    if entry['task'] is None or entry['task'] in tasks:
                        entries.append(dict(entry, campaign=name))
    counts = Counter()
    for entry in entries:
        key = (entry['campaign'], *(entry[field] for field in FIELDS))
        if key in counts or len(counts) < MAX_GROUPS:
            counts[key] += entry['occurrences']
    if not counts:
        return None
    return dict(version=1, job_id=row['job_id'], repository=row['repository'],
                git_commit=row.get('git_commit'),
                errors=[dict(zip(('campaign', *FIELDS), key), occurrences=count)
                        for key, count in sorted(counts.items(), key=lambda item: repr(item[0]))])
