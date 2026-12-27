"""Conservative local filesystem limits for scientific jobs."""

import math
import os
from pathlib import Path

from hermine.common.filesystems import statvfs_usage


DISK_CHECK_INTERVAL_S = 5.
DEFAULT_DISK_MAX_USED_PERCENT = 90.
DEFAULT_DISK_MIN_FREE_GIB = 1.
GIB = 1024 ** 3


def valid_disk_limits(max_used_percent, min_free_gib):
    return (math.isfinite(max_used_percent) and 0 < max_used_percent < 100
            and math.isfinite(min_free_gib * GIB) and min_free_gib >= 0)


def filesystem_usage(path):
    """Use the nearest existing ancestor, including for a new output root."""
    path = Path(path)
    while True:
        try:
            stats = os.statvfs(path)
            break
        except FileNotFoundError:
            if path == path.parent:
                raise
            path = path.parent
    usage = statvfs_usage(stats)
    return dict(capacity_bytes=usage['total_bytes'],
                available_bytes=usage['available_bytes'],
                used_percent=usage['used_percent'],
                inode_used_percent=usage['inodes_used_percent'])


def disk_violation(state, outputs, max_used_percent, min_free_gib):
    """Return the first unsafe filesystem, without disclosing local paths.

    No directory traversal, network request, or estimate from apparent file
    sizes is involved. Both anticipated and existing output roots are checked.
    """
    if not valid_disk_limits(max_used_percent, min_free_gib):
        raise ValueError('Invalid disk protection limits')
    min_free_bytes = math.ceil(min_free_gib * GIB)
    limits = dict(max_used_percent=max_used_percent, min_free_bytes=min_free_bytes)
    paths = [('state', state), *(('output', path) for path in (outputs or ()))]
    for scope, path in paths:
        try:
            usage = filesystem_usage(path)
        except OSError:
            return dict(scope=scope, condition='unavailable', **limits)
        if usage['used_percent'] >= max_used_percent:
            condition = 'used_percent'
        elif usage['available_bytes'] < min_free_bytes:
            condition = 'available_bytes'
        elif (usage['inode_used_percent'] is not None
              and usage['inode_used_percent'] >= max_used_percent):
            condition = 'inode_used_percent'
        else:
            continue
        return dict(scope=scope, condition=condition, **usage, **limits)
    if outputs is None:
        return dict(scope='output', condition='unavailable', **limits)
    return None


def valid_disk_observation(value):
    """Validate the bounded path-free fields persisted in the job queue."""
    if not isinstance(value, dict) or value.get('scope') not in ('state', 'output'):
        return False
    condition = value.get('condition')
    limits = {'scope', 'condition', 'max_used_percent', 'min_free_bytes'}
    usage = {'capacity_bytes', 'available_bytes', 'used_percent', 'inode_used_percent'}
    if condition == 'unavailable':
        if set(value) != limits:
            return False
    elif condition in ('used_percent', 'available_bytes', 'inode_used_percent'):
        if set(value) != limits | usage:
            return False
        for key in ('capacity_bytes', 'available_bytes'):
            if type(value[key]) is not int or value[key] < 0:
                return False
        for key in ('used_percent', 'inode_used_percent'):
            number = value[key]
            if key == 'inode_used_percent' and number is None:
                continue
            if type(number) not in (int, float) or not 0 <= number <= 100:
                return False
    else:
        return False
    percent = value.get('max_used_percent')
    free = value.get('min_free_bytes')
    return (type(percent) in (int, float) and 0 < percent < 100
            and type(free) is int and free >= 0)
