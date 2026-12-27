"""Shared validation of public identifiers, labels and Git reference syntax."""

import re


_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_LABEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}")
_REF = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]{0,127}")


def valid_id(value):
    return isinstance(value, str) and _ID.fullmatch(value) is not None


def valid_public_label(value):
    return isinstance(value, str) and _LABEL.fullmatch(value) is not None


def valid_git_ref(value):
    """Check reference syntax; repository policy separately limits allowed refs."""
    return (isinstance(value, str) and _REF.fullmatch(value) is not None
            and not value.startswith("refs/") and ".." not in value and all(p and not p.startswith(".")
            and not p.endswith((".", ".lock")) for p in value.split("/")))
