"""Human-readable formatting of server diagnostics."""

def format_bytes(value):
    if value is None:
        return "N/A"

    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if abs(value) < 1024 or unit == "PiB":
            return f"{value:.2f} {unit}"
        value /= 1024


def format_percent(value):
    return "N/A" if value is None else f"{value:.1f}%"


def format_usage(used, total, percent):
    return (
        f"{format_bytes(used)} / {format_bytes(total)}"
        f" ({format_percent(percent)})"
    )


def format_duration(seconds):
    minutes = int(seconds) // 60
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)

    return f"{days}d {hours}h {minutes}m"


def format_memory(memory):
    return format_usage(
        memory["used_bytes"],
        memory["total_bytes"],
        memory["used_percent"],
    )


def format_cpu(cpu):
    return {
        "Utilization": format_percent(cpu["used_percent"]),
        "Cores": (
            f'{cpu["available_cores"]} available / '
            f'{cpu["logical_cores"]} logical'
        ),
        "Load average (1/5/15 min)": " / ".join(
            f'{cpu[f"load_average_{period}m"]:.2f}'
            for period in (1, 5, 15)
        ),
    }


def format_gpu(gpu):
    if not gpu["available"]:
        return gpu.get("reason", gpu.get("error", "Unavailable"))

    return {
        f'GPU {device["index"]}': {
            "Model": device["name"],
            "Utilization": format_percent(
                device["gpu_used_percent"]
            ),
            "VRAM": format_usage(
                device["vram_used_bytes"],
                device["vram_total_bytes"],
                device["vram_used_percent"],
            ),
            "Temperature": (
                f'{device["temperature_c"]:.0f}°C'
                if device["temperature_c"] is not None
                else "N/A"
            ),
        }
        for device in gpu["devices"]
    }


def format_filesystems(filesystems):
    if isinstance(filesystems, dict):
        return filesystems

    result = {}

    for index, volume in enumerate(filesystems, start=1):
        if "error" in volume:
            result[f"Volume {index}"] = f'Error: {volume["error"]}'
            continue
        entry = {
            "Usage": format_usage(
                volume["used_bytes"],
                volume["total_bytes"],
                volume["used_percent"],
            ),
            "Available": format_bytes(
                volume["available_bytes"]
            ),
        }

        if volume["inodes_used_percent"] is not None:
            entry["Inodes used"] = format_percent(
                volume["inodes_used_percent"]
            )

        result[f"Volume {index}"] = entry

    return result


def format_directories(directories):
    result = {}

    for label, directory in directories.items():
        if "error" in directory:
            result[label] = f'Error: {directory["error"]}'
        else:
            result[label] = {
                "Size": format_bytes(
                    directory["allocated_bytes"]
                ),
                "Filesystem capacity": format_bytes(
                    directory["filesystem_total_bytes"]
                ),
                "Filesystem available": format_bytes(
                    directory["filesystem_available_bytes"]
                ),
                "Filesystem share": format_percent(
                    directory["filesystem_share_percent"]
                ),
            }

    return result


def format_report(resources, storage):
    """Build a compact, human-readable JSON-compatible report."""
    return {
        "Uptime": format_duration(
            resources["uptime_seconds"]
        ),
        "CPU": format_cpu(resources["cpu"]),
        "RAM": format_memory(
            resources["memory"]["ram"]
        ),
        "Swap": format_memory(
            resources["memory"]["swap"]
        ),
        "GPU": format_gpu(resources["gpu"]),
        "Filesystems": format_filesystems(
            storage["filesystems"]
        ),
        "Directories": format_directories(
            storage["directories"]
        ),
    }
