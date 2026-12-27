"""Generate local aggregate operational reports.

Only explicitly supplied public task labels and allowlisted progress fields
are included. This module never changes scientific task states.
"""

import csv
import io
import math
import string
from datetime import datetime, timezone
from pathlib import Path

from .schema import (
    PROGRESS_VERSION, PROGRESS_COUNTS as COUNTS,
    PROGRESS_TIMESTAMPS as TIMESTAMPS, PROGRESS_STATES as STATES
)
from hermine.common.state import StateError, read_json, write_json_atomic, write_text_atomic
from hermine.common.validation import valid_public_label


REPORT_VERSION = 1
REPORT_FILES = ("history.csv", "progress.md", "progress.json")
HISTORY_FIELDS = (
    "generated_at", "label", "status", *COUNTS, "progress_fraction",
    "elapsed_s", "estimated_remaining_s", "last_heartbeat_at", "last_progress_at"
)


class ReportingError(RuntimeError):
    """A report could not be generated."""


def _timestamp(value):
    """Normalize timestamps; never copy arbitrary source strings."""

    if value is None:
        return None

    if not isinstance(value, str):
        raise ValueError("Invalid timestamp")

    date = datetime.fromisoformat(value)

    if date.tzinfo is None:
        raise ValueError("Timestamp has no timezone")

    return date.astimezone(timezone.utc).isoformat()


def _number(value):

    if value is None:
        return None

    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError("Invalid numeric value")

    return float(value)


def _label(value):
    """Labels are explicitly chosen for publication, not derived from paths."""

    if not valid_public_label(value):
        raise ValueError("Use a nonblank public task label of 1–128 printable characters")

    return value


def _empty(label, status):

    return {
        "label": label,
        "status": status,
        **dict.fromkeys(COUNTS),
        **dict.fromkeys(TIMESTAMPS),
        "progress_fraction": None,
        "elapsed_s": None,
        "estimated_remaining_s": None,
        "heartbeat_age_s": None,
        "progress_age_s": None
    }


def _sanitize(raw, label, now, stale_after_s):
    """Build a new record from a strict allowlist (never copy raw metadata)."""

    if not isinstance(raw, dict) or raw.get("version") != PROGRESS_VERSION:
        raise ValueError("Unsupported progress schema")

    status = raw["status"]

    if not isinstance(status, str) or status not in STATES:
        raise ValueError("Invalid status")

    row = _empty(label, status)

    for field in COUNTS:

        value = raw[field]

        if type(value) is not int or value < 0:
            raise ValueError("Invalid count")

        row[field] = value

    total = row["total_units"]
    successful = row["successful_units"]

    if successful != row["computed_units"] + row["reused_units"]:
        raise ValueError("Inconsistent success counts")

    if total != sum(row[k] for k in (
        "successful_units", "failed_units", "interrupted_units", "running_units", "pending_units"
    )):
        raise ValueError("Inconsistent total count")

    if status == "success" and successful != total:
        raise ValueError("Inconsistent success status")

    for field in TIMESTAMPS:
        row[field] = _timestamp(raw[field])

    for field in ("elapsed_s", "estimated_remaining_s"):
        row[field] = _number(raw[field])

    row["progress_fraction"] = successful / total if total else 1.0

    for field, age in (("last_heartbeat_at", "heartbeat_age_s"), ("last_progress_at", "progress_age_s")):

        if row[field] is not None:
            delta = (now - datetime.fromisoformat(row[field])).total_seconds()
            row[age] = round(max(0.0, delta), 1)

    if status == "running":

        if row["heartbeat_age_s"] is None or row["heartbeat_age_s"] > stale_after_s:
            row["status"] = "stale"
            row["estimated_remaining_s"] = None

    return row


def collect_progress(tasks, *, stale_after_s=120.0, now=None):
    """Read task roots mapped to public labels; return a sanitized snapshot.

    A stale heartbeat is a warning, not proof that the process has exited.
    Missing or unreadable snapshots are represented explicitly with no counts.
    """

    if not math.isfinite(stale_after_s) or stale_after_s <= 0:
        raise ValueError("Stale threshold must be positive and finite")

    if not tasks:
        raise ValueError("Declare at least one task")

    now = datetime.now(timezone.utc) if now is None else now

    if now.tzinfo is None:
        raise ValueError("Report time must have a timezone")

    now = now.astimezone(timezone.utc)
    rows = []
    roots = set()

    for label, root in tasks.items():

        label = _label(label)
        root = Path(root).resolve()

        if root in roots:
            raise ValueError("Duplicate task output root")

        roots.add(root)
        path = root / "progress.json"

        try:

            if not path.exists():
                rows.append(_empty(label, "no_snapshot"))
                continue

            rows.append(_sanitize(read_json(path), label, now, stale_after_s))

        except (StateError, ValueError, TypeError, KeyError, OSError, OverflowError):
            # Do not publish exception messages, which may contain local paths.
            rows.append(_empty(label, "unavailable"))

    known = [row for row in rows if row["total_units"] is not None]
    total = sum(row["total_units"] for row in known)
    successful = sum(row["successful_units"] for row in known)

    summary = {
        "total_tasks": len(rows),
        "tasks_with_snapshot": len(known),
        "successful_tasks": sum(row["status"] == "success" for row in rows),
        "stale_tasks": sum(row["status"] == "stale" for row in rows),
        "known_total_units": total,
        "known_successful_units": successful,
        "known_failed_units": sum(row["failed_units"] for row in known),
        "known_progress_fraction": successful / total if total else None
    }

    return {
        "version": REPORT_VERSION,
        "generated_at": now.isoformat(),
        "stale_after_s": stale_after_s,
        "summary": summary,
        "tasks": rows
    }


def _duration(seconds):

    if seconds is None:
        return "—"

    seconds = int(seconds)
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)

    return f"{days}d {hours:02d}h {minutes:02d}m {seconds:02d}s"


def _percent(value):

    return "—" if value is None else f"{100 * value:.1f}%"


def _display(value):

    return "—" if value is None else str(value)


_MARKDOWN_ESCAPES = str.maketrans({c: "\\" + c for c in string.punctuation})


def markdown_text(value):
    """Render a single-line public label as literal Markdown text."""
    return value.translate(_MARKDOWN_ESCAPES)


def render_markdown(report):
    """Render the sanitized report for human readers."""

    summary = report["summary"]
    lines = [
        "# HERMINE — Processing progress", "",
        f"Updated (UTC): {report['generated_at']}", "",
        f"Successful tasks: {summary['successful_tasks']} / {summary['total_tasks']}",
        f"Tasks with a readable snapshot: {summary['tasks_with_snapshot']} / {summary['total_tasks']}",
        f"Successful known units: {summary['known_successful_units']} / {summary['known_total_units']} "
        f"({_percent(summary['known_progress_fraction'])})",
        f"Failed known units: {summary['known_failed_units']}", "",
        "| Task | Status | Success / total | Progress | Reused | Failed | Elapsed | ETA |",
        "| --- | --- | ---: | ---: | ---: | ---: | --- | --- |"
    ]

    for row in report["tasks"]:

        counts = f"{_display(row['successful_units'])} / {_display(row['total_units'])}"

        lines.append(
            f"| {markdown_text(row['label'])} | {row['status']} | {counts} | {_percent(row['progress_fraction'])} | "
            f"{_display(row['reused_units'])} | {_display(row['failed_units'])} | "
            f"{_duration(row['elapsed_s'])} | {_duration(row['estimated_remaining_s'])} |"
        )

    lines.extend([
        "", "## Heartbeat and actual progress", "",
        "| Task | Last heartbeat (UTC) | Last progress (UTC) | Heartbeat age |",
        "| --- | --- | --- | --- |"
    ])

    for row in report["tasks"]:

        lines.append(
            f"| {markdown_text(row['label'])} | {_display(row['last_heartbeat_at'])} | "
            f"{_display(row['last_progress_at'])} | {_duration(row['heartbeat_age_s'])} |"
        )

    lines.extend([
        "", "Counts and elapsed times describe the latest attempt of each task.",
        "The global fraction counts known work units, not estimated processing time.",
        "Tasks without readable snapshots are excluded from that denominator.",
        "A stale heartbeat does not establish that a process has exited.",
        "ETAs exclude failed units and may be unreliable for heterogeneous work units.", ""
    ])

    return "\n".join(lines)


def _csv_label(label):
    """Keep local CSV labels inert when opened in spreadsheet software."""
    # Also escape a literal leading apostrophe to avoid collisions between
    # a protected formula-like label and an already apostrophe-prefixed label.
    if label.startswith("'") or label.lstrip().startswith(("=", "+", "-", "@", "＝", "＋", "－", "＠")):
        return "'" + label
    return label


def _history(path, report):
    """Extend the local history, avoiding duplicate timestamp/label rows."""

    rows = []

    if path.exists():

        with path.open(encoding="utf-8", newline="") as stream:

            reader = csv.DictReader(stream)

            if tuple(reader.fieldnames or ()) != HISTORY_FIELDS:
                raise ReportingError("Incompatible report history schema")

            rows = list(reader)

    seen = {(row["generated_at"], row["label"]) for row in rows}

    for task in report["tasks"]:

        label = _csv_label(task["label"])
        key = (report["generated_at"], label)

        if key not in seen:
            rows.append({**task, "generated_at": report["generated_at"], "label": label})
            seen.add(key)

    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=HISTORY_FIELDS, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)

    return stream.getvalue()


def generate_report(report, output_root):
    """Write sanitized Markdown, JSON and history. Use a dedicated root.

    Call under a reporting lock if multiple publishers may share this root.
    ``report`` must come from collect_progress(). History is local trusted state.
    """

    root = Path(output_root)
    history = _history(root / "history.csv", report)
    write_text_atomic(root / "history.csv", history)
    write_text_atomic(root / "progress.md", render_markdown(report))
    write_json_atomic(root / "progress.json", report)

    return [root / name for name in REPORT_FILES]
