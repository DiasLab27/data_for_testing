"""Redact secrets from persisted and displayed landing-zone data.

Runtime credentials used to authenticate a request are left untouched. Call this
on logs, reports, manifests, resume metadata, and exception text.
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

_SENSITIVE_KEY = re.compile(
    r"(password|secret|token|authorization|credential|account[_-]?key|"
    r"client[_-]?secret|connection[_-]?string|sig|signature|api[_-]?key|sas)",
    re.IGNORECASE,
)
_SENSITIVE_QUERY = {
    "sig",
    "signature",
    "token",
    "password",
    "secret",
    "access_token",
    "client_secret",
    "api_key",
    "code",
    "se",
    "sp",
    "sv",
    "skoid",
    "sktid",
}
_BEARER = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/-]+=*")
_URL = re.compile(r"https?://[^\s'\"<>]+")
_CONNECTION = re.compile(r"(?i)(AccountKey|SharedAccessSignature|Password)\s*=\s*[^;,\s]+")


def sanitize_sensitive_data(value: Any) -> Any:
    """Return a copy of ``value`` with secrets removed."""

    if isinstance(value, dict):
        redacted: dict[Any, Any] = {}
        for key, item in value.items():
            if isinstance(key, str) and _SENSITIVE_KEY.search(key):
                redacted[key] = "[redacted]"
            else:
                redacted[key] = sanitize_sensitive_data(item)
        return redacted
    if isinstance(value, list):
        return [sanitize_sensitive_data(item) for item in value]
    if isinstance(value, tuple):
        return tuple(sanitize_sensitive_data(item) for item in value)
    if isinstance(value, str):
        return _sanitize_text(value)
    return value


def _sanitize_text(value: str) -> str:
    cleaned = _BEARER.sub("Bearer [redacted]", value)
    cleaned = _CONNECTION.sub(lambda match: f"{match.group(1)}=[redacted]", cleaned)
    return _URL.sub(lambda match: _sanitize_url(match.group(0)), cleaned)


def _sanitize_url(url: str) -> str:
    parts = urlsplit(url)
    if not parts.query:
        return url
    pairs = []
    changed = False
    for key, item in parse_qsl(parts.query, keep_blank_values=True):
        if key.lower() in _SENSITIVE_QUERY or _SENSITIVE_KEY.search(key):
            pairs.append((key, "[redacted]"))
            changed = True
        else:
            pairs.append((key, item))
    if not changed:
        return url
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(pairs), ""))
