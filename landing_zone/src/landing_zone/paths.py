"""Path parsing and security guardrails for local, Volume, and ADLS locations.

Empty allowlists are not implicit denials. ``allowed_prefixes`` is filled from the
configured landing roots when omitted. An empty ``allowed_local_roots`` or
``allowed_source_roots`` list means traversal is still rejected, but paths are not
confined to a root. An empty ``allowed_source_urls`` list means remote URLs are not
yet confined; once any URL rule is configured, every request and redirect must match
it. A configured rule is never skipped.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import unquote, urlparse

from landing_zone.errors import PathValidationError

_ABFSS = re.compile(
    r"^abfss://(?P<filesystem>[a-z0-9](?:[a-z0-9-]{1,61}[a-z0-9])?)"
    r"@(?P<account>[a-z0-9]{3,24})\.dfs\.core\.windows\.net(?:/(?P<path>.*))?$"
)
_VOLUME = re.compile(
    r"^/Volumes/(?P<catalog>[a-z_][a-z0-9_]{0,254})/"
    r"(?P<schema>[a-z_][a-z0-9_]{0,254})/"
    r"(?P<volume>[a-z_][a-z0-9_]{0,254})"
    r"(?:/(?P<path>.*))?$"
)
_DFS_HOST = re.compile(r"^(?P<account>[a-z0-9]{3,24})\.dfs\.core\.windows\.net$")
_UNSAFE_SEGMENT = re.compile(r"[\x00-\x1f\\]|^\s|\s$")
_ENCODED_DOTDOT = re.compile(r"%2e%2e", re.IGNORECASE)
_IDENTIFIER = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


@dataclass(frozen=True)
class AbfssLocation:
    """Parsed ``abfss://`` location."""

    filesystem: str
    account: str
    path: str

    @property
    def account_url(self) -> str:
        return f"https://{self.account}.dfs.core.windows.net"

    @property
    def uri(self) -> str:
        suffix = f"/{self.path}" if self.path else ""
        return f"abfss://{self.filesystem}@{self.account}.dfs.core.windows.net{suffix}"


@dataclass(frozen=True)
class VolumeLocation:
    """Parsed Unity Catalog Volume location."""

    catalog: str
    schema: str
    volume: str
    path: str

    @property
    def root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    @property
    def uri(self) -> str:
        suffix = f"/{self.path}" if self.path else ""
        return f"{self.root}{suffix}"


def _reject(message: str) -> None:
    raise PathValidationError(message)


def normalize_remote_path(path: str) -> str:
    """Normalize an ADLS or Volume relative path and reject traversal."""

    if path is None:
        _reject("path is required")
    raw = str(path).strip()
    if not raw or raw in {".", "/"}:
        return ""
    if "\x00" in raw or "\\" in raw:
        _reject("path contains invalid characters")
    if _ENCODED_DOTDOT.search(raw):
        _reject("path contains encoded traversal")
    decoded = unquote(raw)
    if decoded != raw and (".." in decoded or "\\" in decoded):
        _reject("path contains encoded traversal")
    cleaned = decoded.lstrip("/")
    parts: list[str] = []
    for segment in PurePosixPath(cleaned).parts:
        if segment in {"", "."}:
            continue
        if segment == "..":
            _reject("path traversal is not allowed")
        if _UNSAFE_SEGMENT.search(segment):
            _reject("path contains an invalid segment")
        parts.append(segment)
    return "/".join(parts)


def parse_abfss(uri: str) -> AbfssLocation:
    """Parse and validate an ``abfss://`` URI."""

    match = _ABFSS.fullmatch(uri.strip())
    if match is None:
        _reject("expected abfss://<container>@<account>.dfs.core.windows.net/<path>")
    path = normalize_remote_path(match.group("path") or "")
    return AbfssLocation(filesystem=match.group("filesystem"), account=match.group("account"), path=path)


def parse_volume(path: str) -> VolumeLocation:
    """Parse and validate a ``/Volumes/<catalog>/<schema>/<volume>/...`` path."""

    match = _VOLUME.fullmatch(path.strip().rstrip("/"))
    if match is None:
        _reject("expected /Volumes/<catalog>/<schema>/<volume>/...")
    inner = normalize_remote_path(match.group("path") or "")
    return VolumeLocation(
        catalog=match.group("catalog"),
        schema=match.group("schema"),
        volume=match.group("volume"),
        path=inner,
    )


def validate_identifier(value: str, *, label: str = "identifier") -> str:
    """Reject path separators, traversal, and unsafe source or dataset names."""

    if not isinstance(value, str) or not _IDENTIFIER.fullmatch(value) or ".." in value:
        _reject(f"{label} must be a relative identifier without path separators")
    return value


def _origin(parsed: Any) -> tuple[str, str, int]:
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "https":
        port = parsed.port or 443
    elif parsed.scheme == "http":
        port = parsed.port or 80
    else:
        port = parsed.port or 0
    return parsed.scheme, host, port


def _url_allowed(url: str, allowed: list[str]) -> bool:
    candidate = urlparse(url)
    cand_origin = _origin(candidate)
    cand_path = candidate.path or "/"
    for rule in allowed:
        rule_parsed = urlparse(rule if "://" in rule else f"https://{rule}")
        if _origin(rule_parsed) != cand_origin:
            continue
        rule_path = rule_parsed.path or "/"
        if rule_path in {"", "/"}:
            return True
        if cand_path == rule_path or cand_path.startswith(rule_path.rstrip("/") + "/"):
            return True
    return False


def validate_source_url(url: str, allowed_prefixes: list[str] | None = None) -> str:
    """Validate an HTTP(S) URL against scheme, host, port, and the configured allowlist.

    Matching uses the parsed origin and path. A string prefix such as
    ``https://www.data.gouv.fr/`` authorizes that host on HTTPS port 443, not an
    unrelated host that happens to share a textual prefix.
    """

    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()
    local_http = parsed.scheme == "http" and host in {"127.0.0.1", "localhost"}
    if parsed.scheme != "https" and not local_http:
        _reject("source URL must use https, except localhost test URLs")
    if parsed.username or parsed.password:
        _reject("source URL must not contain credentials")
    if not host or parsed.hostname is None:
        _reject("source URL host is required")
    if allowed_prefixes and not _url_allowed(url.strip(), allowed_prefixes):
        _reject("source URL is outside the authorized prefixes")
    return url.strip()


def parse_account_url(url: str) -> str:
    """Validate a DFS account URL and return it without a trailing slash."""

    parsed = urlparse(url.strip())
    if parsed.scheme != "https" or parsed.username or parsed.password or parsed.query or parsed.fragment:
        _reject("account URL must be https://<account>.dfs.core.windows.net")
    host = parsed.hostname or ""
    if _DFS_HOST.fullmatch(host) is None:
        _reject("account URL host must be <account>.dfs.core.windows.net")
    if parsed.path not in {"", "/"}:
        _reject("account URL must not include a path")
    return f"https://{host}"


def is_under_prefix(path: str, prefix: str) -> bool:
    """Return True when ``path`` is exactly ``prefix`` or a child of it."""

    normalized_path = normalize_remote_path(path)
    normalized_prefix = normalize_remote_path(prefix)
    if not normalized_prefix:
        return True
    return normalized_path == normalized_prefix or normalized_path.startswith(normalized_prefix + "/")


def authorize_remote_path(path: str, allowed_prefixes: list[str]) -> str:
    """Normalize ``path`` and require it to sit under an authorized prefix."""

    normalized = normalize_remote_path(path)
    if not allowed_prefixes:
        return normalized
    if any(is_under_prefix(normalized, prefix) for prefix in allowed_prefixes):
        return normalized
    _reject("path is outside the authorized prefixes")
    raise AssertionError("unreachable")


def validate_local_path(path: str | Path, *, allowed_roots: list[Path] | None = None) -> Path:
    """Resolve a local path, reject traversal, and optionally confine it to roots.

    Symbolic links are resolved before the root check. A link that leaves an
    authorized root is rejected. An empty ``allowed_roots`` list does not confine
    the path; callers that configure roots always enforce them.
    """

    raw = Path(path)
    if ".." in raw.parts:
        _reject("path traversal is not allowed")
    if raw.is_symlink() and allowed_roots:
        target = raw.resolve()
        allowed = [root.expanduser().resolve() for root in allowed_roots]
        if not any(_is_relative_to(target, root) for root in allowed):
            _reject("symbolic link resolves outside the authorized roots")
    resolved = raw.expanduser().resolve()
    if allowed_roots:
        allowed = [root.expanduser().resolve() for root in allowed_roots]
        if not any(_is_relative_to(resolved, root) for root in allowed):
            if raw.is_symlink():
                _reject("symbolic link resolves outside the authorized roots")
            _reject("local path is outside the authorized roots")
    return resolved


def _is_relative_to(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def is_temp_object(name: str) -> bool:
    """Return True for atomic-upload temporary names that Auto Loader must ignore."""

    base = PurePosixPath(name).name
    return base.startswith("._tmp_") or base.startswith(".tmp_")


def temp_object_name(final_name: str) -> str:
    """Return the hidden temporary prefix used for atomic uploads."""

    base = PurePosixPath(final_name).name
    if not base or base in {".", ".."}:
        _reject("invalid file name")
    return f"._tmp_{base}"


def unique_temp_name(final_name: str, token: str | None = None) -> str:
    """Return a temporary name unique to one run or attempt."""

    base = PurePosixPath(final_name).name
    if not base or base in {".", ".."}:
        _reject("invalid file name")
    ident = re.sub(r"[^A-Za-z0-9]", "", token or uuid.uuid4().hex)[:32] or uuid.uuid4().hex[:32]
    return f"._tmp_{ident}_{base}"


def join_remote(*parts: str) -> str:
    """Join remote path segments after validating each one."""

    tokens: list[str] = []
    for part in parts:
        if not part:
            continue
        tokens.append(normalize_remote_path(part))
    return "/".join(token for token in tokens if token)


def volumes_available() -> bool:
    """Return True when Unity Catalog Volume FUSE mounts are present."""

    return Path("/Volumes").is_dir()


def safe_relative_to(path: Path, root: Path) -> str:
    """Return a POSIX relative path, rejecting escapes from ``root``."""

    resolved = path.resolve()
    root_resolved = root.resolve()
    try:
        relative = resolved.relative_to(root_resolved)
    except ValueError as exc:
        raise PathValidationError("path escapes the source directory") from exc
    return relative.as_posix()


