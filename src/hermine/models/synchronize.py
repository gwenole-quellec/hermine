"""Synchronize missing model files from a WebDAV server to a local directory."""

import base64
import json
import os
import shutil
import socket
import tempfile
import xml.etree.ElementTree as ET

from pathlib import Path
from urllib.parse import quote, unquote, urlsplit
from urllib.request import Request, build_opener

from hermine.common.state import utc_now, write_text_atomic
from hermine.common.webdav import (
    publish_files,
    _remote_folder,
    _NoRedirect,
)


DAV = "{DAV:}"
CHUNK_SIZE = 8 * 1024 * 1024
REPORT_NAME = "status.json"


class ModelSync:

    def __init__(self, config, remote_root, destination, dry_run=False):

        self.base = _remote_folder(config["url"], remote_root)
        self.destination = Path(destination).expanduser().absolute()
        self.dry_run = dry_run
        self.opener = build_opener(_NoRedirect())

        token = base64.b64encode(
            f'{config["username"]}:{config["password"]}'.encode()
        ).decode("ascii")

        self.headers = {"Authorization": f"Basic {token}"}
        self.counts = {
            "downloaded": 0,
            "existing": 0,
            "planned": 0,
            "errors": 0,
        }
        self.downloaded_files = []
        self.errors = []
        self.warnings = []

    def request(self, method, url, headers=None, data=None):

        request = Request(
            url,
            method=method,
            headers={**self.headers, **(headers or {})},
            data=data,
        )

        return self.opener.open(request, timeout=120)

    def list_directory(self, url):

        body = b"""<?xml version="1.0"?>
<d:propfind xmlns:d="DAV:">
    <d:prop>
        <d:resourcetype/>
        <d:getcontentlength/>
        <d:getetag/>
    </d:prop>
</d:propfind>"""

        with self.request(
            "PROPFIND",
            url,
            headers={"Depth": "1", "Content-Type": "application/xml"},
            data=body,
        ) as response:
            root = ET.fromstring(response.read())

        parent = unquote(urlsplit(url).path).rstrip("/")
        origin = urlsplit(url)

        for item in root.findall(f"{DAV}response"):

            href = item.findtext(f"{DAV}href")
            if not href:
                continue

            parts = urlsplit(href)
            if parts.netloc and (
                parts.netloc != origin.netloc or parts.scheme != origin.scheme
            ):
                raise ValueError("Unexpected WebDAV origin")

            path = unquote(parts.path).rstrip("/")
            if path == parent:
                continue
            if not path.startswith(parent + "/"):
                raise ValueError("Unexpected WebDAV path")

            name = path[len(parent) + 1:]
            if (
                not name or name in {".", ".."} or "/" in name or "\\" in name
                or any(ord(c) < 32 or ord(c) == 127 for c in name)
            ):
                raise ValueError("Invalid remote filename")

            properties = {}
            for propstat in item.findall(f"{DAV}propstat"):
                status = propstat.findtext(f"{DAV}status", "")
                if status.split()[1:2] != ["200"]:
                    continue
                prop = propstat.find(f"{DAV}prop")
                if prop is not None:
                    properties.update({p.tag: p for p in prop})

            resource = properties.get(f"{DAV}resourcetype")
            if resource is None:
                raise ValueError("Missing WebDAV resource type")

            is_directory = resource.find(f"{DAV}collection") is not None
            size = properties.get(f"{DAV}getcontentlength")
            etag = properties.get(f"{DAV}getetag")

            yield (
                name,
                is_directory,
                int(size.text) if size is not None else None,
                etag.text if etag is not None else None,
            )

    def check_local_path(self, path):

        for component in (path, *path.parents):
            if component.is_symlink():
                raise ValueError("Symbolic link in local path")

    def record_existing(self, target, size):

        self.check_local_path(target)
        if not target.is_file():
            raise ValueError("Destination is not a regular file")

        local_size = target.stat().st_size
        if size is not None and local_size != size:
            self.warnings.append({
                "path": target.relative_to(self.destination).as_posix(),
                "reason": "size_mismatch",
                "local_size_bytes": local_size,
                "remote_size_bytes": size,
            })
            print(f"WARNING: existing file has different size: {target.name}")

        self.counts["existing"] += 1

    def download(self, url, target, size, etag):

        self.check_local_path(target)
        if target.exists():
            self.record_existing(target, size)
            return

        if size is None or size < 0:
            raise ValueError("Missing remote file size")
        if not etag or etag.startswith("W/"):
            raise ValueError("Missing strong remote ETag")

        if self.dry_run:
            print(f"Would download: {target} ({size} bytes)")
            self.counts["planned"] += 1
            return

        target.parent.mkdir(parents=True, exist_ok=True)
        self.check_local_path(target)
        if shutil.disk_usage(target.parent).free < size:
            raise OSError("Insufficient disk space")

        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=".hermine-download-",
                suffix=".tmp",
                delete=False,
            ) as output:
                temporary = Path(output.name)
                received = 0

                with self.request(
                    "GET", url,
                    headers={"If-Match": etag, "Accept-Encoding": "identity"},
                ) as response:
                    if response.status != 200:
                        raise ValueError("Unexpected download status")
                    if response.headers.get("ETag") != etag:
                        raise ValueError("Remote ETag changed or missing")
                    while chunk := response.read(CHUNK_SIZE):
                        received += len(chunk)
                        if received > size:
                            raise ValueError("Unexpected download size")
                        output.write(chunk)

                if received != size:
                    raise ValueError("Incomplete download")
                output.flush()
                os.fsync(output.fileno())

            # Atomic publication without replacing an existing file.
            try:
                os.link(temporary, target)
            except FileExistsError:
                self.record_existing(target, size)
                return

            self.counts["downloaded"] += 1
            self.downloaded_files.append(
                target.relative_to(self.destination).as_posix()
            )
            print(f"Downloaded: {target} ({size} bytes)")

        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def scan(self, url, directory):

        self.check_local_path(directory)
        for name, is_directory, size, etag in self.list_directory(url):

            if directory == self.destination and name == REPORT_NAME:
                continue
            if name.startswith(".") or name.endswith((".tmp", ".part")):
                continue

            remote = url + quote(name, safe="")
            local = directory / name

            try:
                if is_directory:
                    self.scan(remote + "/", local)
                else:
                    self.download(remote, local, size, etag)
            except Exception as error:
                self.counts["errors"] += 1
                self.errors.append({
                    "path": local.relative_to(self.destination).as_posix(),
                    "reason": type(error).__name__,
                })
                print(f"Synchronization failed: {name} ({type(error).__name__})")

    def inventory(self):
        """List locally available regular files."""

        self.check_local_path(self.destination)
        files = []

        def raise_walk_error(error):
            raise error

        if not self.destination.exists():
            return files

        for root, directories, filenames in os.walk(
            self.destination, followlinks=False, onerror=raise_walk_error,
        ):
            root = Path(root)
            directories[:] = sorted(
                name for name in directories
                if not name.startswith(".") and not (root / name).is_symlink()
            )
            for name in sorted(filenames):
                if name.startswith(".") or name.endswith((".tmp", ".part")):
                    continue
                path = root / name
                if path.is_symlink() or not path.is_file():
                    continue
                relative = path.relative_to(self.destination).as_posix()
                if relative == REPORT_NAME:
                    continue
                files.append({"path": relative, "size_bytes": path.stat().st_size})

        return sorted(files, key=lambda item: item["path"])

    def run(self):

        self.scan(self.base, self.destination)
        print(json.dumps(self.counts, sort_keys=True))
        return int(self.counts["errors"] > 0)


def load_sync_state(path):

    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def save_sync_state(path, state):

    write_text_atomic(path, json.dumps(state, indent=2) + "\n")


def publish_status(config, remote_root, report):

    content = (json.dumps(report, indent=2, ensure_ascii=False, sort_keys=True)
               + "\n").encode("utf-8")
    publish_files(
        [(REPORT_NAME, content, "application/json")],
        url=config["url"],
        username=config["username"],
        password=config["password"],
        report_root=remote_root,
    )


def synchronize_and_report(sync, config, remote_root, state_path):

    started_at = utc_now()
    try:
        sync.run()
    except Exception as error:
        sync.counts["errors"] += 1
        sync.errors.append({"path": ".", "reason": type(error).__name__})

    try:
        available_files = sync.inventory()
    except Exception as error:
        available_files = None
        sync.counts["errors"] += 1
        sync.errors.append({"path": ".", "reason": "inventory_" + type(error).__name__})

    finished_at = utc_now()
    try:
        state = load_sync_state(state_path)
        if not isinstance(state, dict):
            raise ValueError("Invalid synchronization state")
    except Exception as error:
        state = {}
        sync.counts["errors"] += 1
        sync.errors.append({"path": ".", "reason": "state_read_" + type(error).__name__})

    if not sync.counts["errors"] and not sync.warnings:
        state["last_successful_sync"] = finished_at

    try:
        save_sync_state(state_path, state)
    except Exception as error:
        sync.counts["errors"] += 1
        sync.errors.append({"path": ".", "reason": "state_write_" + type(error).__name__})

    status = "error" if sync.counts["errors"] else "warning" if sync.warnings else "success"
    report = {
        "schema_version": 1,
        "host": socket.gethostname(),
        "status": status,
        "started_at": started_at,
        "finished_at": finished_at,
        "last_successful_sync": state.get("last_successful_sync"),
        "summary": dict(sync.counts),
        "available_files": available_files,
        "downloaded_files": sync.downloaded_files,
        "errors": sync.errors,
        "warnings": sync.warnings,
    }

    publish_status(config, remote_root, report)
    print(f"Synchronization report published: {status}")
    return int(status != "success")
