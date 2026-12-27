"""Collect one human-readable server snapshot, without managing a job."""

from hermine.common.state import utc_now

from .report import format_report
from .resources import collect_resources
from .storage import collect_storage


def collect_snapshot(directories=None, sample_seconds=5):
    """Return fresh aggregate measurements without reading or writing job state."""
    started = utc_now()
    resources = collect_resources(sample_seconds)
    # The formatted report only shows allocated size. Do not traverse
    # large artifact trees twice just to compute an unused apparent size.
    storage = collect_storage(directories, include_apparent=False)
    return {
        "Measured at (UTC)": started,
        **format_report(resources, storage),
    }
