"""Discover and snapshot submitted experiment plans. No job execution."""

import hashlib
from http.client import HTTPException
import json
import os
import re
import shutil
import stat
import tempfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote

from hermine.common.configuration import MAX_JSON_BYTES, json_object as parse_json_object
from hermine.common.state import sync_directory, utc_now, write_json_atomic
from hermine.common.validation import valid_git_ref, valid_id
from hermine.common.webdav import (MAX_LIST_BYTES, WebDAVClient, WebDAVError, parse_listing,
                                   propfind_body, publish_files, read_bounded)


MAX_CAMPAIGNS = 32
FILENAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\.json")
RESERVED = {"job.json", "status.json", "progress.json", "results.json", "errors.json", "receipt.json", "cancel.json",
            "remove-request.json", "remove-report.json", "remove.json"}


class InvalidJob(ValueError):
    """An invalid or changed remote submission."""


def json_object(data):
    return parse_json_object(data, error=InvalidJob)


def manifest(data):
    job = json_object(data)
    if set(job) != {"repository", "git_ref", "campaigns"}:
        raise InvalidJob("Expected repository, git_ref and campaigns")
    repository = job["repository"]
    if not valid_id(repository):
        raise InvalidJob("Invalid repository identifier")
    ref = job["git_ref"]
    if not valid_git_ref(ref):
        raise InvalidJob("Invalid Git reference")
    names = job["campaigns"]
    if (not isinstance(names, list) or not 1 <= len(names) <= MAX_CAMPAIGNS
            or any(not isinstance(n, str) or not FILENAME.fullmatch(n)
                   or n.lower() in RESERVED for n in names)
            or len({n.lower() for n in names}) != len(names)):
        raise InvalidJob("Invalid campaign filenames")
    return job


class JobInbox(WebDAVClient):
    """Read direct job collections from an existing private WebDAV folder."""

    def __init__(self, config, timeout_s=20.):
        super().__init__(config, config["report_root"], timeout_s)
        self.config = dict(config)

    def _request(self, method, address, *, data=None, headers=None,
                 expected=200, limit=MAX_JSON_BYTES, missing=False):
        try:
            with self.request(method, address, data=data, headers=headers) as response:
                if response.status != expected:
                    raise WebDAVError(f"WebDAV {method}: unexpected HTTP status")
                if method == "GET":
                    return read_bounded(response, limit, error=InvalidJob, message="JSON exceeds size limit")
                return read_bounded(response, limit)
        except HTTPError as error:
            code = error.code
            error.close()
            if missing and (code == 404 or (code == 412 and headers and "If-Match" in headers)):
                return None
            raise WebDAVError(f"WebDAV {method}: HTTP {code}") from None
        except (URLError, OSError, HTTPException):
            raise WebDAVError(f"WebDAV {method}: connection or TLS failure") from None

    def _members(self, folder, *, etags=False):
        raw = self._request("PROPFIND", folder, data=propfind_body(etags=etags),
                            headers={"Depth": "1", "Content-Type": "application/xml"},
                            expected=207, limit=MAX_LIST_BYTES)
        return parse_listing(raw, folder, require_type=etags)

    def list_jobs(self):
        return sorted(name for name, (collection, _, _) in self._members(self.base).items()
                      if collection and valid_id(name))

    def list_files(self, job_id):
        """One direct listing, with per-file ETags where the server supplies them."""
        if not valid_id(job_id):
            raise ValueError("Invalid job ID")
        folder = self.base + quote(job_id, safe="") + "/"
        return {name: tag for name, (collection, tag, _) in self._members(folder, etags=True).items()
                if not collection}

    def read_json(self, job_id, name, *, etag=None):
        if not valid_id(job_id) or not FILENAME.fullmatch(name):
            raise ValueError("Invalid job path")
        return self._request("GET", self.base + quote(job_id, safe="") + "/"
                             + quote(name, safe=""), missing=True,
                             headers={"If-Match": etag} if etag is not None else None)

    def download(self, job_id, *, etags=None):
        def read(name):
            tag = (etags or {}).get(name)
            return self.read_json(job_id, name, etag=tag) if tag else self.read_json(job_id, name)

        data = read("job.json")
        if data is None:
            return None
        spec = manifest(data)
        files = {"job.json": data}
        for name in spec["campaigns"]:
            content = read(name)
            if content is None:
                return None
            campaign = json_object(content)
            if (not isinstance(campaign.get("name"), str)
                    or not isinstance(campaign.get("tasks"), list)
                    or not campaign["tasks"]):
                raise InvalidJob("Expected a campaign with name and tasks")
            files[name] = content
        # Publication protocol: job.json is deposited last and never edited.
        # Re-read all files to detect changes during acquisition.
        for name, content in files.items():
            if read(name) != content:
                return None
        return files

    def publish_receipt(self, job_id, receipt):
        if not valid_id(job_id):
            raise ValueError("Invalid job ID")
        # Separate from future status.json: cannot overwrite running/terminal status.
        config = dict(self.config, report_root=self.config["report_root"] + "/" + job_id)
        data = (json.dumps(receipt, indent=2, allow_nan=False) + "\n").encode("utf-8")
        publish_files([("receipt.json", data, "application/json")],
                      **config, timeout_s=self.timeout_s)


def file_hashes(files):
    return {name: hashlib.sha256(data).hexdigest() for name, data in sorted(files.items())}


def private_directory(path):
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
            or info.st_mode & 0o077):
        raise ValueError("Spool must be an owned private directory (chmod 700)")


def snapshot(spool, job_id, files):
    """Commit one immutable local submission; called under the spool lock."""
    if not valid_id(job_id):
        raise InvalidJob("Invalid job ID")
    spec = manifest(files["job.json"])
    if set(files) != {"job.json", *spec["campaigns"]}:
        raise InvalidJob("Incomplete snapshot")
    dest = spool / job_id
    hashes = file_hashes(files)
    if dest.exists() or dest.is_symlink():
        private_directory(dest)
        if (dest / "receipt.json").is_symlink():
            raise InvalidJob("Invalid local receipt")
        receipt = json_object((dest / "receipt.json").read_bytes())
        if (receipt.get("job_id") != job_id or receipt.get("files_sha256") != hashes
                or receipt.get("repository") != spec["repository"]
                or receipt.get("git_ref") != spec["git_ref"]
                or any((dest / n).is_symlink() or (dest / n).read_bytes() != data
                       for n, data in files.items())):
            raise InvalidJob("Job ID already exists with different content; use a new ID")
        return dict(receipt, repository=spec["repository"]), False
    receipt = {"version": 1, "job_id": job_id, "status": "received",
               "received_at": utc_now(), "repository": spec["repository"], "git_ref": spec["git_ref"],
               "files_sha256": hashes}
    staging = Path(tempfile.mkdtemp(prefix=".incoming-", dir=spool))
    try:
        for name, data in files.items():
            with (staging / name).open("xb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
        write_json_atomic(staging / "receipt.json", receipt)
        sync_directory(staging)
        staging.rename(dest)
        sync_directory(spool)
    finally:
        if staging.exists():
            shutil.rmtree(staging)
    return receipt, True
