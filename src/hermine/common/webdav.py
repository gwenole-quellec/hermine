"""Private WebDAV configuration and HTTPS atomic file replacement."""

import base64
import json
import math
import os
import stat
import uuid
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener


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


def load_webdav_config(path):
    """Read private JSON credentials and return publish_files keyword arguments.

    The file must be owned by the current user, regular, and inaccessible to
    group/other users. Never include the contents in errors or reports.
    """

    try:

        fd = os.open(Path(path).expanduser(), os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)

        with os.fdopen(fd, encoding="utf-8") as stream:

            info = os.fstat(stream.fileno())

            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
                raise ValueError("WebDAV configuration must be a regular file owned by the current user")

            if info.st_mode & 0o077:
                raise ValueError("WebDAV configuration must be private (chmod 600)")

            try:
                config = json.load(stream)
            except (ValueError, UnicodeError):
                raise ValueError("Invalid WebDAV configuration JSON") from None

    except OSError:
        raise ValueError("Cannot open private WebDAV configuration file") from None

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

    base = _remote_folder(url, report_root)

    if not username or not password or ":" in username:
        raise ValueError("Valid WebDAV credentials are required")

    if not math.isfinite(timeout_s) or timeout_s <= 0:
        raise ValueError("Network timeout must be positive and finite")

    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    opener = build_opener(_NoRedirect())
    files = list(files)

    if any(not isinstance(name, str) or not name or name in {".", ".."}
           or "/" in name or "\\" in name or any(ord(c) < 32 for c in name)
           for name, _, _ in files):
        raise ValueError("WebDAV filenames must be simple basenames")

    def request(method, address, *, data=None, headers=None):

        request_headers = {"Authorization": f"Basic {token}"}
        request_headers.update(headers or {})
        req = Request(address, data=data, headers=request_headers, method=method)

        try:

            with opener.open(req, timeout=timeout_s) as response:

                if response.status not in (200, 201, 204):
                    raise WebDAVError(f"WebDAV {method}: unexpected HTTP status {response.status}")

        except HTTPError as error:
            error.close()
            raise WebDAVError(f"WebDAV {method}: HTTP {error.code}") from None
        except (URLError, OSError) as error:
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
