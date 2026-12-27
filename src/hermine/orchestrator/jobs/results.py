"""Publish the optional scientific results.json, without aggregating artifacts."""

import errno
import hashlib
import os
import stat

from hermine.orchestrator.jobs.inbox import InvalidJob, json_object, private_directory
from hermine.common.validation import valid_id
from hermine.orchestrator.jobs.queue import read_private
from hermine.common.state import StateError, utc_now, write_json_atomic, write_text_atomic
from hermine.common.webdav import WebDAVError, publish_files


DEFAULT_MAX_RESULTS_BYTES = 64 * 1024
HARD_MAX_RESULTS_BYTES = 1024 * 1024


class ResultsError(ValueError):
    """An invalid scientific export (never include its content in errors)."""


def valid_limit(limit):
    return type(limit) is int and 0 < limit <= HARD_MAX_RESULTS_BYTES


def read_result(path, limit):
    """Bound the read, reject links/special files and validate JSON, not its science."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ResultsError('Expected a regular results file')
        if info.st_uid != os.getuid():
            raise ResultsError('Results file must be owned by the service user')
        if info.st_mode & stat.S_IWOTH:
            raise ResultsError('Results file is writable by other users')
        if info.st_size > limit:
            raise ResultsError('Results exceed size limit')
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ResultsError('Results exceed size limit')
    json_object(data)
    return data


def publish_result(root, job, config, limit=DEFAULT_MAX_RESULTS_BYTES, timeout=20., *, republish=False):
    """Called only for successful jobs under the runs lock.

    Freeze the exact bytes before any network request; keep a local receipt
    after successful publication. An absent file is normal. No scientific
    code, CSV readers, or other artifact exporters are involved.
    """
    if not valid_id(job) or not valid_limit(limit):
        raise ResultsError('Invalid job ID or results size limit')
    private_directory(root)
    source = root / 'results.json'
    frozen = root / 'results.export.json'
    receipt = root / 'results_publication.json'
    try:
        data = read_result(frozen, limit)
    except FileNotFoundError:
        if receipt.exists() or receipt.is_symlink():
            raise ResultsError('Missing frozen results')
        try:
            data = read_result(source, limit)
        except FileNotFoundError:
            return 'absent'
        # UTF-8 was validated above; decoding without stripping BOM and using
        # newline='' in write_text_atomic preserves all original bytes.
        write_text_atomic(frozen, data.decode('utf-8'))
    digest = hashlib.sha256(data).hexdigest()
    if receipt.exists() or receipt.is_symlink():
        saved = json_object(read_private(receipt, 4096))
        if saved.get('sha256') != digest or saved.get('job_id') != job:
            raise ResultsError('Results publication receipt mismatch')
        if not republish or config is None:
            return 'published'
    if config is None:
        return 'ready'
    target = dict(config, report_root=config['report_root'] + '/' + job)
    publish_files([('results.json', data, 'application/json')], **target, timeout_s=timeout)
    write_json_atomic(receipt, dict(version=1, job_id=job, sha256=digest, published_at=utc_now()))
    return 'published'


def report_result(root, job, config, limit, timeout, *, republish=False):
    """A result error must never retry, fail or alter scientific execution."""
    try:
        status = publish_result(root, job, config, limit, timeout, republish=republish)
        print(f'{job}: results {status}', flush=True)
        return status
    except WebDAVError as error:
        print(f'{job}: results publication unavailable ({error}); local copy retained', flush=True)
        return 'pending'
    except ResultsError as error:
        # ResultsError messages above are fixed strings, never file contents.
        reason = str(error)
    except InvalidJob:
        reason = 'invalid UTF-8 JSON object or publication receipt'
    except StateError:
        reason = 'invalid or inaccessible local publication state'
    except OSError as error:
        reason = {
            errno.ELOOP: 'symbolic link refused',
            errno.EACCES: 'permission denied',
            errno.EPERM: 'operation not permitted',
            errno.ENOENT: 'local file or directory missing',
            errno.ENOSPC: 'local disk full',
            errno.EROFS: 'local filesystem is read-only',
        }.get(error.errno, 'local filesystem error')
    except ValueError:
        reason = 'invalid local directory or publication configuration'
    print(f'{job}: results invalid or inaccessible ({reason}); not published', flush=True)
    return 'invalid'
