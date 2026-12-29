"""Discover and snapshot submitted experiment plans. No job execution."""

import base64
import hashlib
from http.client import HTTPException
import json
import math
import os
import re
import shutil
import stat
import tempfile
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urljoin, urlsplit
from urllib.request import Request, build_opener
from xml.etree import ElementTree as ET

from hermine.common.state import sync_directory, utc_now, write_json_atomic
from hermine.common.validation import valid_git_ref, valid_id
from hermine.common.webdav import WebDAVError, _NoRedirect, _remote_folder, publish_files


MAX_JSON_BYTES = 1024 * 1024
MAX_LIST_BYTES = 8 * 1024 * 1024
MAX_CAMPAIGNS = 32
FILENAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\.json")
RESERVED = {"job.json", "status.json", "progress.json", "results.json", "errors.json", "receipt.json", "cancel.json",
            "remove-request.json", "remove-report.json", "remove.json"}
DAV = "{DAV:}"


class InvalidJob(ValueError):
    """An invalid or changed remote submission."""


def json_object(data):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise InvalidJob("Duplicate JSON key")
            result[key] = value
        return result

    def bad_constant(_):
        raise InvalidJob("Non-finite JSON value")

    def finite_float(value):
        result = float(value)
        if not math.isfinite(result):
            raise InvalidJob("Non-finite JSON value")
        return result

    try:
        value = json.loads(data.decode("utf-8-sig"), object_pairs_hook=unique,
                           parse_constant=bad_constant, parse_float=finite_float)
    except (ValueError, UnicodeError, RecursionError):
        raise InvalidJob("Invalid JSON") from None
    if not isinstance(value, dict):
        raise InvalidJob("Expected a JSON object")
    return value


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


class JobInbox:
    """Read direct job collections from an existing private WebDAV folder."""

    def __init__(self, config, timeout_s=20.):
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("Invalid network timeout")
        self.config = dict(config)
        self.base = _remote_folder(config["url"], config["report_root"])
        self.timeout_s = timeout_s
        token = base64.b64encode(
            f'{config["username"]}:{config["password"]}'.encode("utf-8")
        ).decode("ascii")
        self.auth = "Basic " + token
        self.opener = build_opener(_NoRedirect())

    def _request(self, method, address, *, data=None, headers=None,
                 expected=200, limit=MAX_JSON_BYTES, missing=False):
        req = Request(address, data=data, method=method,
                      headers={"Authorization": self.auth, **(headers or {})})
        try:
            with self.opener.open(req, timeout=self.timeout_s) as response:
                if response.status != expected:
                    raise WebDAVError(f"WebDAV {method}: unexpected HTTP status")
                content = response.read(limit + 1)
                if len(content) > limit:
                    if method == "GET":
                        raise InvalidJob("JSON exceeds size limit")
                    raise WebDAVError("WebDAV listing exceeds size limit")
                return content
        except HTTPError as error:
            code = error.code
            error.close()
            if missing and (code == 404 or (code == 412 and headers and "If-Match" in headers)):
                return None
            raise WebDAVError(f"WebDAV {method}: HTTP {code}") from None
        except (URLError, OSError, HTTPException):
            raise WebDAVError(f"WebDAV {method}: connection or TLS failure") from None

    @staticmethod
    def _segments(path):
        parts = path.strip("/").split("/") if path.strip("/") else []
        result = [unquote(p, errors="strict") for p in parts]
        if any(not p or p in {".", ".."} or "/" in p or "\\" in p
               or any(ord(c) < 32 or ord(c) == 127 for c in p) for p in result):
            raise ValueError("Invalid DAV path")
        return result

    def _members(self, folder, *, etags=False):
        properties = '<d:resourcetype/>' + ('<d:getetag/>' if etags else '')
        body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:"><d:prop>'
                + properties + '</d:prop></d:propfind>').encode()
        raw = self._request("PROPFIND", folder, data=body,
                            headers={"Depth": "1", "Content-Type": "application/xml"},
                            expected=207, limit=MAX_LIST_BYTES)
        # Reject DTD/entity declarations before parsing, including UTF-16.
        try:
            xml = raw.decode("utf-8-sig")
            if "\x00" in xml or re.search(r"<!\s*(DOCTYPE|ENTITY)\b", xml, re.I):
                raise ValueError("Unsafe XML")
            root = ET.fromstring(xml)
            if root.tag != DAV + "multistatus":
                raise ValueError("Invalid multistatus")
        except (ET.ParseError, UnicodeError, ValueError):
            raise WebDAVError("Invalid WebDAV listing") from None
        base = urlsplit(folder)
        base_parts = self._segments(base.path)
        members = {}
        for row in root.findall(DAV + "response"):
            href = row.findtext(DAV + "href")
            if not href:
                continue
            try:
                # Never follow an href; use it only to identify a direct child.
                self._segments(urlsplit(href).path)
                address = urlsplit(urljoin(folder, href))
                if ((address.scheme, address.netloc) != (base.scheme, base.netloc)
                        or address.query or address.fragment):
                    continue
                parts = self._segments(address.path)
            except (ValueError, UnicodeError):
                continue
            if len(parts) != len(base_parts) + 1 or parts[:-1] != base_parts:
                continue
            props = [p.find(DAV + "prop") for p in row.findall(DAV + "propstat")
                     if re.search(r"\s200(?:\s|$)", p.findtext(DAV + "status", ""))]
            types = [p.find(DAV + "resourcetype") for p in props if p is not None
                     and p.find(DAV + "resourcetype") is not None]
            if not types:
                if etags:
                    raise WebDAVError("Incomplete WebDAV job listing")
                continue
            collection = any(t.find(DAV + "collection") is not None for t in types)
            tags = {p.findtext(DAV + "getetag") for p in props if p is not None
                    and p.find(DAV + "getetag") is not None}
            tag = next(iter(tags)) if len(tags) == 1 else None
            name = parts[-1]
            record = (collection, tag)
            if name in members and members[name] != record:
                raise WebDAVError("Ambiguous WebDAV listing")
            members[name] = record
        return members

    def list_jobs(self):
        return sorted(name for name, (collection, _) in self._members(self.base).items()
                      if collection and valid_id(name))

    def list_files(self, job_id):
        """One direct listing, with per-file ETags where the server supplies them."""
        if not valid_id(job_id):
            raise ValueError("Invalid job ID")
        folder = self.base + quote(job_id, safe="") + "/"
        return {name: tag for name, (collection, tag) in self._members(folder, etags=True).items()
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
