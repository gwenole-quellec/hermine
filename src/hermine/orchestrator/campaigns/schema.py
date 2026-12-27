"""Versioned progress protocol consumed by HERMINE reporting.

Keep this allowlist independent of the scientific producer and its Python
environment.
"""

PROGRESS_VERSION = 1
PROGRESS_COUNTS = (
    "total_units", "successful_units", "computed_units", "reused_units",
    "failed_units", "interrupted_units", "running_units", "pending_units"
)
PROGRESS_TIMESTAMPS = (
    "started_at", "finished_at", "last_heartbeat_at", "last_progress_at"
)
PROGRESS_STATES = frozenset({"pending", "running", "success", "failed", "interrupted"})
