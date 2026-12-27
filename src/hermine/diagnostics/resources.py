"""CPU, memory and GPU diagnostics on Linux."""

import os
import subprocess
import time
from pathlib import Path

from .storage import percentage, run_command


def cpu_times():
    """Read aggregate CPU counters, excluding duplicate guest counters."""
    fields = Path("/proc/stat").read_text().splitlines()[0].split()
    values = list(map(int, fields[1:9]))

    total = sum(values)
    idle = values[3] + values[4]

    return total, idle


def cpu_usage(sample_seconds=5):
    """Measure CPU utilization over a sampling interval."""
    total_before, idle_before = cpu_times()

    time.sleep(sample_seconds)

    total_after, idle_after = cpu_times()

    total = total_after - total_before
    idle = idle_after - idle_before

    load = os.getloadavg()

    return {
        "logical_cores": os.cpu_count(),
        "available_cores": len(os.sched_getaffinity(0)),
        "used_percent": percentage(total - idle, total),
        "sample_seconds": sample_seconds,
        "load_average_1m": load[0],
        "load_average_5m": load[1],
        "load_average_15m": load[2],
    }


def memory_usage():
    """Report physical memory and swap usage."""
    values = {}

    for line in Path("/proc/meminfo").read_text().splitlines():
        key, value = line.split(":", 1)
        fields = value.split()

        if len(fields) == 2 and fields[1] == "kB":
            values[key] = int(fields[0]) * 1024

    total = values["MemTotal"]
    available = values["MemAvailable"]
    used = total - available

    swap_total = values["SwapTotal"]
    swap_free = values["SwapFree"]
    swap_used = swap_total - swap_free

    return {
        "ram": {
            "total_bytes": total,
            "available_bytes": available,
            "used_bytes": used,
            "used_percent": percentage(used, total),
        },
        "swap": {
            "total_bytes": swap_total,
            "available_bytes": swap_free,
            "used_bytes": swap_used,
            "used_percent": percentage(swap_used, swap_total),
        },
    }


def gpu_usage():
    """Report NVIDIA GPU statistics when available."""
    fields = (
        "index",
        "name",
        "utilization.gpu",
        "utilization.memory",
        "memory.total",
        "memory.used",
        "temperature.gpu",
    )

    try:
        output = run_command(
            "nvidia-smi",
            "--query-gpu=" + ",".join(fields),
            "--format=csv,noheader,nounits",
        )
    except FileNotFoundError:
        return {"available": False, "reason": "nvidia-smi not found"}
    except (OSError, subprocess.SubprocessError) as exc:
        return {"available": False, "error": type(exc).__name__}

    def number(value):
        try:
            return float(value)
        except ValueError:
            return None

    def memory_bytes(value):
        value = number(value)
        return int(value * 1024**2) if value is not None else None

    devices = []

    for line in output.splitlines():
        values = [value.strip() for value in line.split(",")]

        if len(values) != len(fields):
            continue

        index, name, gpu, mem, total, used, temp = values

        total = memory_bytes(total)
        used = memory_bytes(used)

        devices.append({
            "index": int(index),
            "name": name,
            "gpu_used_percent": number(gpu),
            "memory_activity_percent": number(mem),
            "vram_total_bytes": total,
            "vram_used_bytes": used,
            "vram_used_percent": (
                percentage(used, total)
                if used is not None and total is not None
                else None
            ),
            "temperature_c": number(temp),
        })

    return {
        "available": bool(devices),
        "devices": devices,
    }


def uptime():
    """Return system uptime in seconds."""
    return float(Path("/proc/uptime").read_text().split()[0])


def collect_resources(sample_seconds=5):
    """Collect system-wide resource statistics."""
    return {
        "cpu": cpu_usage(sample_seconds),
        "memory": memory_usage(),
        "gpu": gpu_usage(),
        "uptime_seconds": uptime(),
    }
