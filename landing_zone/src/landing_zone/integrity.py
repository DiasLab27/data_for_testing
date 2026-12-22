"""Streaming size, checksum, and archive checks. Files are never loaded fully into memory."""

from __future__ import annotations

import hashlib
import stat
import zipfile
from pathlib import Path, PurePosixPath

from landing_zone.errors import IntegrityError

DEFAULT_CHUNK_SIZE = 4 * 1024 * 1024
_HTML_PREFIXES = (b"<!doctype html", b"<html", b"<head", b"<body")


def sha256_file(path: Path, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Return the hex SHA-256 digest of a local file, reading it in chunks."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    """Return the hex SHA-256 digest of an in-memory buffer."""

    return hashlib.sha256(data).hexdigest()


def file_size(path: Path) -> int:
    """Return the size of a local file in bytes."""

    return path.stat().st_size


class StreamingHasher:
    """Incremental SHA-256 over bounded chunks."""

    def __init__(self) -> None:
        self._digest = hashlib.sha256()
        self.size = 0

    def update(self, chunk: bytes) -> None:
        self._digest.update(chunk)
        self.size += len(chunk)

    @property
    def hexdigest(self) -> str:
        return self._digest.hexdigest()


def hash_algorithm(name: str):
    """Return a hashlib constructor for a caller-supplied checksum algorithm."""

    normalized = name.lower()
    if normalized == "sha256":
        return hashlib.sha256
    if normalized == "sha1":
        return lambda: hashlib.sha1(usedforsecurity=False)
    raise IntegrityError(f"unsupported checksum algorithm: {name}")


def file_checksum(path: Path, algorithm: str, *, chunk_size: int = DEFAULT_CHUNK_SIZE) -> str:
    """Stream a checksum for ``algorithm`` without loading the file."""

    digest = hash_algorithm(algorithm)()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def looks_like_html(prefix: bytes) -> bool:
    """Return True when the leading bytes look like an HTML document."""

    stripped = prefix.lstrip().lower()
    return stripped.startswith(_HTML_PREFIXES)


def validate_zip_file(
    path: Path,
    *,
    max_entries: int,
    max_uncompressed_bytes: int,
    max_compression_ratio: float,
    max_archive_bytes: int | None = None,
) -> None:
    """Validate a ZIP archive without extracting it.

    Limits are applied from the central directory before CRC checks. Unsafe
    members are rejected. A valid archive is not quarantined merely for being a ZIP.
    """

    with path.open("rb") as handle:
        prefix = handle.read(16)
    if looks_like_html(prefix):
        raise IntegrityError("HTML content was presented as a ZIP archive")
    if not prefix.startswith((b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")):
        raise IntegrityError("ZIP signature is missing or the archive is truncated")
    if max_archive_bytes is not None and path.stat().st_size > max_archive_bytes:
        raise IntegrityError("ZIP archive size exceeds the configured limit")
    try:
        archive = zipfile.ZipFile(path)
    except zipfile.BadZipFile as exc:
        raise IntegrityError("ZIP archive is truncated or malformed") from exc
    with archive:
        infos = archive.infolist()
        if len(infos) > max_entries:
            raise IntegrityError("ZIP entry count exceeds the configured limit")
        uncompressed = 0
        for info in infos:
            _reject_zip_member(info.filename)
            mode = info.external_attr >> 16
            if stat.S_ISLNK(mode):
                raise IntegrityError(f"ZIP member is an unsafe symbolic link: {info.filename}")
            if info.file_size < 0 or info.file_size > max_uncompressed_bytes:
                raise IntegrityError("ZIP member exceeds the configured uncompressed size")
            uncompressed += info.file_size
            if uncompressed > max_uncompressed_bytes:
                raise IntegrityError("ZIP uncompressed size exceeds the configured limit")
        compressed = max(path.stat().st_size, 1)
        if uncompressed / compressed > max_compression_ratio:
            raise IntegrityError("ZIP compression ratio exceeds the configured limit")
        bad = archive.testzip()
        if bad:
            raise IntegrityError(f"ZIP member failed CRC validation: {bad}")


def _reject_zip_member(name: str) -> None:
    if not name or name.startswith(("/", "\\")) or "\\" in name:
        raise IntegrityError(f"ZIP member path is unsafe: {name}")
    pure = PurePosixPath(name)
    if pure.is_absolute() or ".." in pure.parts:
        raise IntegrityError(f"ZIP member path is unsafe: {name}")

