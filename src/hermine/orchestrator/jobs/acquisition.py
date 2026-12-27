"""Reconcile immutable local submissions with one steady-state listing per job.

The cache is an optimization, not authority to execute or delete artifacts.
Local receipts and input hashes are verified before using cached ETags.
"""

import re

from hermine.common.state import StateError, sync_directory, task_lock, write_json_atomic
from hermine.common.validation import valid_id
from hermine.common.webdav import WebDAVError
from hermine.orchestrator.jobs.inbox import (
    MAX_JSON_BYTES, InvalidJob, json_object, private_directory, snapshot,
)
from hermine.orchestrator.jobs.queue import read_private, read_snapshot


CACHE = '.webdav-acquisition.json'
STRONG_ETAG = re.compile(r'"[\x21\x23-\x7e\x80-\xff]*"')


def strong_etag(tag):
    return isinstance(tag, str) and len(tag) <= 1024 and STRONG_ETAG.fullmatch(tag) is not None


def input_etags(files, names):
    tags = {name: files.get(name) for name in names}
    if all(strong_etag(tag) for tag in tags.values()):
        return tags
    return None


def load_cache(path, submission):
    try:
        cache = json_object(read_private(path, MAX_JSON_BYTES))
    except (OSError, ValueError, StateError):
        return {}
    if (cache.get('version') != 1 or cache.get('files_sha256') != submission['files_sha256']
            or type(cache.get('receipt_published')) is not bool):
        return {}
    return cache


def acquire(inbox, spool, job, row):
    """Return the acquisition state and verified remote file listing."""
    dest = spool / job
    local = None
    cache = {}
    if dest.exists() or dest.is_symlink() or row is not None:
        local = read_snapshot(dest)
        if row is not None and any(row[key] != value for key, value in local.items()):
            raise InvalidJob('Admitted submission changed')
        cache = load_cache(dest / CACHE, local)

    listing = inbox.list_files(job)
    if 'job.json' not in listing:
        return 'incomplete', None
    tags = input_etags(listing, local['files_sha256']) if local else None
    if local is not None and tags is not None and cache.get('etags') == tags:
        # Only the immutable submission files matter. The controller's own
        # status/progress/receipt updates do not invalidate this cache.
        receipt = dict(local, version=1, status='received')
        new = False
    else:
        files = inbox.download(job, etags={name: tag for name, tag in listing.items()
                                           if strong_etag(tag)})
        if files is None:
            return 'incomplete', None
        before = input_etags(listing, files)
        # Associate cached strong ETags with the double-read acquisition only
        # when the listing is still consistent after both reads.
        if before is not None:
            listing = inbox.list_files(job)
            if input_etags(listing, files) != before:
                return 'incomplete', None
        receipt, new = snapshot(spool, job, files)
        tags = before

    record = dict(version=1, files_sha256=receipt['files_sha256'], etags=tags,
                  receipt_published=cache.get('receipt_published', False))
    if record != cache:
        write_json_atomic(dest / CACHE, record)

    if not record['receipt_published'] or 'receipt.json' not in listing:
        inbox.publish_receipt(job, receipt)
        if not record['receipt_published']:
            record['receipt_published'] = True
            write_json_atomic(dest / CACHE, record)

    return ('received' if new else 'unchanged'), listing


def scan(inbox, spool, *, job_ids, rows, listings):
    """Acquire new/changed submissions; expose only positively verified listings."""
    private_directory(spool)
    counts = dict(received=0, unchanged=0, incomplete=0, rejected=0, errors=0)
    visible = set(job_ids)
    with task_lock(spool):
        # A folder observed absent must be revalidated if later restored.
        for path in spool.iterdir():
            if (valid_id(path.name) and path.name not in visible
                    and rows.get(path.name, {}).get('status') != 'removed'):
                try:
                    private_directory(path)
                    try:
                        (path / CACHE).unlink()
                    except FileNotFoundError:
                        pass
                    else:
                        sync_directory(path)
                except (OSError, ValueError):
                    counts['errors'] += 1
        for job in sorted(visible):
            if rows.get(job, {}).get('status') == 'removed':
                continue
            try:
                status, listing = acquire(inbox, spool, job, rows.get(job))
                counts[status] += 1
                if listing is not None:
                    listings[job] = listing
                print(f'{job}: {status}', flush=True)
            except InvalidJob:
                counts['rejected'] += 1
                print(f'{job}: rejected (invalid or changed submission)', flush=True)
            except WebDAVError as error:
                counts['errors'] += 1
                print(f'{job}: WebDAV error ({error})', flush=True)
            except (OSError, ValueError, StateError):
                counts['errors'] += 1
                print(f'{job}: read or storage error', flush=True)
    return counts
