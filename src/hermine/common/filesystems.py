"""Shared filesystem capacity measurements from POSIX statvfs."""


def statvfs_usage(stats):
    """Report space available to the service user, not reserved blocks."""
    block_size = stats.f_frsize or stats.f_bsize
    used = max(0, stats.f_blocks - stats.f_bfree)
    available = max(0, stats.f_bavail)
    if block_size <= 0 or used + available <= 0:
        raise OSError("Filesystem capacity unavailable")

    # Like df, the usage ratio excludes reserved free blocks. Use unrounded
    # values so the diagnostic and the safety threshold use the same measure.
    total_inodes = max(0, stats.f_files)
    used_inodes = max(0, total_inodes - max(0, stats.f_favail))
    return {
        "total_bytes": stats.f_blocks * block_size,
        "used_bytes": used * block_size,
        "available_bytes": available * block_size,
        "used_percent": 100. * used / (used + available),
        "inodes_total": total_inodes,
        "inodes_used": used_inodes,
        "inodes_used_percent": (
            100. * used_inodes / total_inodes if total_inodes else None
        ),
    }
