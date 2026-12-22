"""Streaming, resumable HTTP downloads with redirect and content checks.

Partial files live under the persistent resume directory, outside landing and
Auto Loader paths. Resume metadata stores resource identity, byte count, size,
and validators. It does not store bearer tokens, SAS signatures, or headers.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import shutil
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from email.message import Message
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

from landing_zone.config import ApiSourceConfig, LandingConfig
from landing_zone.errors import AuthorizationError, IntegrityError, NetworkError, TransferError
from landing_zone.integrity import (
    StreamingHasher,
    file_checksum,
    looks_like_html,
    validate_zip_file,
)
from landing_zone.paths import unique_temp_name, validate_source_url
from landing_zone.sanitizer import sanitize_sensitive_data

_REDIRECTS = {301, 302, 303, 307, 308}
_RETRY_STATUSES = {429, 500, 502, 503, 504}
Opener = Callable[..., Any]


class _NoRedirect(HTTPRedirectHandler):
    """Stop urllib from following redirects before they are authorized."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass(frozen=True)
class DownloadOutcome:
    """Verified bytes written to ``path``."""

    path: Path
    size_bytes: int
    sha256: str
    status: str
    resumed: bool = False


class HttpFetcher:
    """Download one configured API resource to a file."""

    def __init__(
        self,
        config: LandingConfig,
        *,
        opener: Opener | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config
        self.opener = opener or _open
        self.sleep = sleep

    def download(
        self,
        source: ApiSourceConfig,
        destination: Path,
        *,
        resume_dir: Path,
        dry_run: bool,
        run_id: str,
    ) -> DownloadOutcome:
        url = validate_source_url(source.url, self.config.allowed_source_urls or None)
        resource_dir = resume_dir / source.name / resource_id(url)
        if dry_run:
            info = self._probe(url, source, _base_headers(source))
            return DownloadOutcome(destination, int((info or {}).get("length") or 0), "", "dry_run")
        resource_dir.mkdir(parents=True, exist_ok=True)
        with _Lock(resource_dir / "state.lock"):
            return self._download_locked(source, destination, resource_dir, url, dry_run, run_id)

    def _download_locked(
        self,
        source: ApiSourceConfig,
        destination: Path,
        resource_dir: Path,
        url: str,
        dry_run: bool,
        run_id: str,
    ) -> DownloadOutcome:
        part = resource_dir / "body.part"
        state_path = resource_dir / "state.json"
        state = _load_state(state_path)
        headers = _base_headers(source)
        info = self._probe(url, source, headers)
        if info and state.get("etag") and info.get("etag") and state["etag"] != info["etag"]:
            _reset(part, state_path)
            state = {}
        if info and info.get("length") and int(info["length"]) > self.config.transfer.max_download_bytes:
            raise IntegrityError("download exceeds the configured maximum size")
        if dry_run:
            return DownloadOutcome(destination, int((info or {}).get("length") or 0), "", "dry_run")
        offset = part.stat().st_size if part.is_file() else 0
        validator = state.get("etag") or state.get("last_modified")
        if offset and (not validator or (info and not info.get("accept_ranges"))):
            _reset(part, state_path)
            offset = 0
            state = {}
        _write_state(
            state_path,
            {
                "resource_id": resource_id(url),
                "downloaded_bytes": offset,
                "expected_size": (info or {}).get("length") or state.get("expected_size"),
                "etag": (info or {}).get("etag") or state.get("etag"),
                "last_modified": (info or {}).get("last_modified") or state.get("last_modified"),
            },
        )
        request_headers = dict(headers)
        if offset:
            request_headers["Range"] = f"bytes={offset}-"
            validator = (info or {}).get("etag") or state.get("etag")
            if validator:
                request_headers["If-Range"] = str(validator)
        opened = self._open_following(url, source, request_headers, method="GET")
        try:
            status = int(opened["status"])
            if status == 200 and offset:
                _reset(part, state_path)
                offset = 0
            added = 0
            if status == 206:
                added = _validate_content_range(
                    opened["headers"].get("Content-Range", ""),
                    offset,
                    (info or {}).get("length") or state.get("expected_size"),
                )
            elif status != 200:
                raise NetworkError(f"API request failed with HTTP {status}")
            digest = self._write_body(opened["response"], part, append=offset > 0 and status == 206)
        finally:
            opened["response"].close()
        final_size = part.stat().st_size
        expected = (info or {}).get("length")
        if status == 206 and final_size != offset + added:
            raise IntegrityError("resumed download size does not match Content-Range")
        if status == 200 and expected is not None and final_size != int(expected):
            raise IntegrityError("downloaded size does not match Content-Length")
        if final_size > self.config.transfer.max_download_bytes:
            raise IntegrityError("download exceeds the configured maximum size")
        self._validate_content(source, part, opened["headers"], digest)
        destination.parent.mkdir(parents=True, exist_ok=True)
        staged = destination.with_name(unique_temp_name(destination.name, run_id))
        shutil.copyfile(part, staged)
        os.replace(staged, destination)
        part.unlink(missing_ok=True)
        state_path.unlink(missing_ok=True)
        return DownloadOutcome(destination, final_size, digest, "processed", resumed=offset > 0)

    def _probe(self, url: str, source: ApiSourceConfig, headers: dict[str, str]) -> dict[str, Any] | None:
        try:
            opened = self._open_following(url, source, headers, method="HEAD")
        except (NetworkError, TransferError):
            return None
        try:
            return {
                "length": _content_length(opened["headers"]),
                "etag": opened["headers"].get("ETag"),
                "last_modified": opened["headers"].get("Last-Modified"),
                "accept_ranges": "bytes" in (opened["headers"].get("Accept-Ranges") or "").lower(),
            }
        finally:
            opened["response"].close()

    def _write_body(self, response: Any, part: Path, *, append: bool) -> str:
        limit = self.config.transfer.max_download_bytes
        hasher = StreamingHasher()
        written = 0
        if append and part.exists():
            with part.open("rb") as existing:
                while True:
                    chunk = existing.read(self.config.transfer.chunk_size_bytes)
                    if not chunk:
                        break
                    hasher.update(chunk)
                    written += len(chunk)
        with part.open("ab" if append else "wb") as handle:
            while True:
                chunk = response.read(self.config.transfer.chunk_size_bytes)
                if not chunk:
                    break
                written += len(chunk)
                if written > limit:
                    raise IntegrityError("download exceeds the configured maximum size")
                hasher.update(chunk)
                handle.write(chunk)
        return hasher.hexdigest

    def _validate_content(self, source: ApiSourceConfig, path: Path, headers: Message, digest: str) -> None:
        content_type = headers.get("Content-Type", "")
        with path.open("rb") as handle:
            prefix = handle.read(64)
        expected = (source.expected_format or Path(source.output_name).suffix.lstrip(".")).lower()
        if expected == "zip" or path.suffix.lower() == ".zip":
            if "html" in content_type.lower() or looks_like_html(prefix):
                raise IntegrityError("HTML content was presented as a ZIP archive")
            validate_zip_file(
                path,
                max_entries=self.config.transfer.max_archive_entries,
                max_uncompressed_bytes=self.config.transfer.max_uncompressed_bytes,
                max_compression_ratio=self.config.transfer.max_compression_ratio,
                max_archive_bytes=self.config.transfer.max_archive_bytes,
            )
        elif looks_like_html(prefix) and expected in {"json", "csv", "xml"}:
            raise IntegrityError("HTML content was presented as structured data")
        if source.checksum and source.checksum_algorithm:
            actual = digest if source.checksum_algorithm == "sha256" else file_checksum(
                path,
                source.checksum_algorithm,
                chunk_size=self.config.transfer.chunk_size_bytes,
            )
            if actual.lower() != source.checksum.lower():
                raise IntegrityError("downloaded checksum does not match the configured checksum")

    def _open_following(
        self,
        url: str,
        source: ApiSourceConfig,
        headers: dict[str, str],
        *,
        method: str,
    ) -> dict[str, Any]:
        current = url
        current_headers = dict(headers)
        origin = _request_origin(url)
        attempts = max(self.config.retry.total, 0) + 1
        last_error: Exception | None = None
        for attempt in range(attempts):
            redirects = 0
            retrying = False
            try:
                while redirects <= 5:
                    request = Request(current, headers=current_headers, method=method)  # noqa: S310
                    try:
                        response = self.opener(request, timeout=source.timeout_seconds)
                    except TimeoutError as exc:
                        raise NetworkError("API request timed out") from exc
                    except HTTPError as exc:
                        if exc.code in _REDIRECTS:
                            current, current_headers, origin = _next_url(
                                current, current_headers, exc.headers, origin, self.config
                            )
                            redirects += 1
                            continue
                        if exc.code in _RETRY_STATUSES and attempt < attempts - 1:
                            self.sleep(_retry_delay(exc.headers, self.config.retry.backoff_factor, attempt))
                            last_error = exc
                            retrying = True
                            break
                        raise NetworkError(f"API request failed with HTTP {exc.code}") from exc
                    status = int(getattr(response, "status", None) or response.getcode())
                    if status in _REDIRECTS:
                        current, current_headers, origin = _next_url(
                            current, current_headers, response.headers, origin, self.config
                        )
                        response.close()
                        redirects += 1
                        continue
                    return {"status": status, "headers": response.headers, "response": response}
                if retrying:
                    continue
                raise AuthorizationError("redirect limit exceeded")
            except (URLError, TimeoutError, OSError) as exc:
                last_error = exc
                if attempt == attempts - 1:
                    raise NetworkError("API request failed") from exc
                self.sleep(min(self.config.retry.backoff_factor * (2**attempt), 30))
        raise NetworkError(f"API request failed: {sanitize_sensitive_data(str(last_error))}")


def _open(request: Request, timeout: int = 30):
    return build_opener(_NoRedirect).open(request, timeout=timeout)


def _base_headers(source: ApiSourceConfig) -> dict[str, str]:
    headers = {"User-Agent": "landing-zone/1.0", "Accept": "*/*"}
    if source.auth_env:
        token = os.environ.get(source.auth_env)
        if not token:
            raise TransferError(f"environment variable {source.auth_env} is not set")
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _next_url(
    current: str,
    headers: dict[str, str],
    response_headers: Message,
    origin: tuple[str, str, int] | None,
    config: LandingConfig,
) -> tuple[str, dict[str, str], tuple[str, str, int] | None]:
    location = response_headers.get("Location")
    if not location:
        raise NetworkError("redirect did not include a Location")
    target = urljoin(current, location)
    try:
        authorized = validate_source_url(target, config.allowed_source_urls or None)
    except Exception as exc:
        raise AuthorizationError("redirect target is not authorized") from exc
    target_origin = _request_origin(authorized)
    forwarded = dict(headers)
    if target_origin != origin:
        forwarded.pop("Authorization", None)
    return authorized, forwarded, target_origin


def _request_origin(url: str) -> tuple[str, str, int]:
    parsed = urlparse(url)
    host = (parsed.hostname or "").lower()
    if parsed.scheme == "https":
        port = parsed.port or 443
    elif parsed.scheme == "http":
        port = parsed.port or 80
    else:
        port = parsed.port or 0
    return parsed.scheme, host, port


def _content_length(headers: Message) -> int | None:
    raw = headers.get("Content-Length")
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _validate_content_range(header: str, offset: int, expected_total: Any) -> int:
    if not header.startswith("bytes ") or "-" not in header or "/" not in header:
        raise IntegrityError("HTTP 206 response did not include a valid Content-Range")
    span, _, total = header[len("bytes ") :].partition("/")
    start_text, _, end_text = span.partition("-")
    try:
        start = int(start_text)
        end = int(end_text)
    except ValueError as exc:
        raise IntegrityError("HTTP 206 Content-Range is invalid") from exc
    if start != offset or end < start:
        raise IntegrityError("HTTP 206 Content-Range does not continue the partial download")
    if total != "*" and expected_total is not None and int(total) != int(expected_total):
        raise IntegrityError("HTTP 206 Content-Range total does not match the expected size")
    return end - start + 1


def resource_id(url: str) -> str:
    """Return a stable, credential-free identity for one downloadable resource."""

    return _resource_id(url)


def _resource_id(url: str) -> str:
    parsed = urlparse(url)
    canonical = parsed._replace(query="", fragment="").geturl()
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _load_state(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _write_state(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(sanitize_sensitive_data(payload), sort_keys=True), encoding="utf-8")


def _reset(part: Path, state_path: Path) -> None:
    part.unlink(missing_ok=True)
    state_path.unlink(missing_ok=True)


def _retry_delay(headers: Message | None, factor: float, attempt: int) -> float:
    retry_after = 0.0
    if headers is not None and headers.get("Retry-After"):
        try:
            retry_after = float(headers.get("Retry-After") or 0)
        except ValueError:
            retry_after = 0.0
    return min(max(retry_after, factor * (2**attempt)), 30)


class _Lock:
    """Exclusive lock so two runs cannot append to the same partial file."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._handle: Any = None

    def __enter__(self) -> _Lock:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = self.path.open("a+")
        fcntl.flock(self._handle.fileno(), fcntl.LOCK_EX)
        return self

    def __exit__(self, *exc: object) -> None:
        if self._handle is not None:
            fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
            self._handle.close()


def iter_response(response: Any, chunk_size: int) -> Iterator[bytes]:
    """Yield response chunks. Exposed for tests that simulate a stream."""

    while True:
        chunk = response.read(chunk_size)
        if not chunk:
            break
        yield chunk
