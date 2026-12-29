"""Shared HTTPS WebDAV transport, listings and atomic report publication."""

import base64
import math
import re
import uuid
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener
from xml.etree import ElementTree as ET

from hermine.common.configuration import MAX_JSON_BYTES, json_object, read_private


class WebDAVError(RuntimeError):
    """A WebDAV request failed without exposing credentials."""


class _NoRedirect(HTTPRedirectHandler):
    """Do not forward credentials to a redirect target."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _webdav_base(url):

    parts = urlsplit(url)

    if (parts.scheme != "https" or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment):
        raise ValueError("Use an HTTPS WebDAV folder URL without embedded credentials, query or fragment")

    return urlunsplit((parts.scheme, parts.netloc, parts.path.rstrip("/") + "/", "", ""))


def _remote_folder(url, report_root=None):
    """Append a relative, unescaped WebDAV folder path to the base URL."""

    base = _webdav_base(url)

    if report_root is None:
        return base

    if not isinstance(report_root, str) or not report_root:
        raise ValueError("report_root must be a non-empty relative folder path")

    parts = report_root.split("/")

    if any(
        not part or part in (".", "..") or "\\" in part
        or any(ord(char) < 32 or ord(char) == 127 for char in part)
        for part in parts
    ):
        raise ValueError("report_root must contain valid relative folder names")

    return base + "/".join(quote(part, safe="") for part in parts) + "/"


DAV = "{DAV:}"
MAX_LIST_BYTES = 8 * 1024 * 1024
STRONG_ETAG = re.compile(r'"[\x21\x23-\x7e\x80-\xff]*"')


def strong_etag(tag):
    return isinstance(tag, str) and len(tag) <= 1024 and STRONG_ETAG.fullmatch(tag) is not None


class WebDAVClient:
    """Shared authenticated transport. Responses remain streaming."""

    def __init__(self, config, remote_root, timeout_s):
        self.base = _remote_folder(config["url"], remote_root)
        username, password = config["username"], config["password"]
        if not username or not password or ":" in username:
            raise ValueError("Valid WebDAV credentials are required")
        if not math.isfinite(timeout_s) or timeout_s <= 0:
            raise ValueError("Network timeout must be positive and finite")
        self.timeout_s = timeout_s
        token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
        self.auth = "Basic " + token
        self.opener = build_opener(_NoRedirect())

    def request(self, method, address, *, headers=None, data=None):
        req = Request(address, data=data, method=method,
                      headers={"Authorization": self.auth, **(headers or {})})
        return self.opener.open(req, timeout=self.timeout_s)


def read_bounded(response, limit, *, error=WebDAVError, message="WebDAV listing exceeds size limit"):
    data = response.read(limit + 1)
    if len(data) > limit:
        raise error(message)
    return data


def propfind_body(*, etags=False, sizes=False):
    properties = '<d:resourcetype/>'
    if etags:
        properties += '<d:getetag/>'
    if sizes:
        properties += '<d:getcontentlength/>'
    return ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:"><d:prop>'
            + properties + '</d:prop></d:propfind>').encode()


def _segments(path):
    parts = path.strip("/").split("/") if path.strip("/") else []
    result = [unquote(p, errors="strict") for p in parts]
    if any(not p or p in {".", ".."} or "/" in p or "\\" in p
           or any(ord(c) < 32 or ord(c) == 127 for c in p) for p in result):
        raise ValueError("Invalid DAV path")
    return result


def parse_listing(raw, folder, *, require_type=True, sizes=False, strict_paths=False):
    """Return direct members as (is_collection, ETag, size) records.

    Job discovery may ignore unrelated hrefs or missing types. Model inventory
    rejects unrelated hrefs rather than silently reporting an incomplete tree.
    """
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
    base_parts = _segments(base.path)
    members = {}
    for row in root.findall(DAV + "response"):
        href = row.findtext(DAV + "href")
        if not href:
            continue
        try:
            # Never follow an href; use it only to identify a direct child.
            _segments(urlsplit(href).path)
            address = urlsplit(urljoin(folder, href))
            if ((address.scheme, address.netloc) != (base.scheme, base.netloc)
                    or address.query or address.fragment):
                raise ValueError("Unexpected WebDAV origin or URL")
            parts = _segments(address.path)
            if parts == base_parts:
                continue
            if len(parts) != len(base_parts) + 1 or parts[:-1] != base_parts:
                raise ValueError("Unexpected WebDAV path")
        except (ValueError, UnicodeError):
            if strict_paths:
                raise WebDAVError("Invalid WebDAV member path") from None
            continue
        props = [p.find(DAV + "prop") for p in row.findall(DAV + "propstat")
                 if re.search(r"\s200(?:\s|$)", p.findtext(DAV + "status", ""))]
        props = [p for p in props if p is not None]
        types = {p.find(DAV + "resourcetype").find(DAV + "collection") is not None
                 for p in props if p.find(DAV + "resourcetype") is not None}
        if not types:
            if require_type:
                raise WebDAVError("Incomplete WebDAV listing")
            continue
        if strict_paths and len(types) != 1:
            raise WebDAVError("Ambiguous WebDAV resource type")
        collection = True in types
        tags = {p.findtext(DAV + "getetag") for p in props
                if p.find(DAV + "getetag") is not None}
        tag = next(iter(tags)) if len(tags) == 1 else None
        size = None
        if sizes:
            lengths = {p.findtext(DAV + "getcontentlength") for p in props
                       if p.find(DAV + "getcontentlength") is not None}
            if lengths:
                try:
                    if len(lengths) != 1:
                        raise ValueError
                    size = int(next(iter(lengths)))
                    if size < 0:
                        raise ValueError
                except (TypeError, ValueError):
                    raise WebDAVError("Invalid WebDAV content length") from None
        name = parts[-1]
        record = (collection, tag, size)
        if name in members and members[name] != record:
            raise WebDAVError("Ambiguous WebDAV listing")
        members[name] = record
    return members


def load_webdav_config(path):
    """Read private JSON credentials and return publish_files keyword arguments.

    The file must be owned by the current user, regular, and inaccessible to
    group/other users. Never include the contents in errors or reports.
    """

    try:
        config = json_object(read_private(Path(path).expanduser(), MAX_JSON_BYTES, error=ValueError))
    except OSError:
        raise ValueError("Cannot open private WebDAV configuration file") from None
    except ValueError:
        raise ValueError("Invalid private WebDAV configuration (check JSON and chmod 600)") from None

    fields = {"url", "login", "password", "report_root"}

    if not isinstance(config, dict) or set(config) != fields:
        raise ValueError("WebDAV configuration requires url, login, password and report_root")

    if any(not isinstance(config[key], str) or not config[key] for key in fields):
        raise ValueError("WebDAV configuration fields must be non-empty strings")

    if ":" in config["login"]:
        raise ValueError("WebDAV login must not contain a colon")

    try:
        _remote_folder(config["url"], config["report_root"])
    except ValueError:
        raise ValueError("Invalid WebDAV URL or relative report_root") from None

    return {
        "url": config["url"],
        "username": config["login"],
        "password": config["password"],
        "report_root": config["report_root"]
    }


def publish_files(files, url, username, password, *, report_root=None, timeout_s=20.0):
    """Publish (filename, bytes, media type) triples with PUT and MOVE.

    The destination folder must already exist. If report_root is supplied,
    it is appended to the WebDAV base URL. TLS verification stays enabled.
    Each remote file is replaced separately; there is no multi-file transaction.
    No request errors include credentials, URL or response bodies.
    """

    client = WebDAVClient(dict(url=url, username=username, password=password), report_root, timeout_s)
    base = client.base
    files = list(files)

    if any(not isinstance(name, str) or not name or name in {".", ".."}
           or "/" in name or "\\" in name or any(ord(c) < 32 for c in name)
           for name, _, _ in files):
        raise ValueError("WebDAV filenames must be simple basenames")

    def request(method, address, *, data=None, headers=None):

        try:

            with client.request(method, address, data=data, headers=headers) as response:

                if response.status not in (200, 201, 204):
                    raise WebDAVError(f"WebDAV {method}: unexpected HTTP status {response.status}")

        except HTTPError as error:
            error.close()
            raise WebDAVError(f"WebDAV {method}: HTTP {error.code}") from None
        except (URLError, OSError, HTTPException) as error:
            raise WebDAVError(f"WebDAV {method}: connection or TLS failure ({type(error).__name__})") from None

    for name, data, media_type in files:

        destination = base + quote(name, safe="")
        temporary = base + f".hermine-report-{uuid.uuid4().hex}.tmp"

        try:

            request("PUT", temporary, data=data, headers={"Content-Type": media_type})
            request("MOVE", temporary, headers={"Destination": destination, "Overwrite": "T"})

        except WebDAVError:

            try:
                request("DELETE", temporary)
            except WebDAVError:
                pass

            raise
