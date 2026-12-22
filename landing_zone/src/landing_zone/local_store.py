"""Local and Unity Catalog Volume store with the same transfer semantics as ADLS.

Publication writes a unique temporary file on the destination filesystem and then
replaces the final name. ``os.replace`` is atomic on one filesystem. A cross-device
``EXDEV`` is handled by staging on the destination filesystem first; that copy is
not itself an atomic cross-device operation. The previous destination is left in
place until the replacement succeeds.

``stat`` and ``list_files`` do not hash file contents. A checksum is read from the
sidecar written at publication time, or computed later by ``content_sha256`` when a
decision actually needs it.
"""

from __future__ import annotations

import errno
import json
import os
import shutil
from collections.abc import Iterator
from pathlib import Path

from landing_zone.errors import TransferError
from landing_zone.integrity import sha256_file
from landing_zone.models import ObjectStat
from landing_zone.paths import is_temp_object, unique_temp_name, validate_local_path


class LocalStore:
    """POSIX-backed store used for ``/Volumes/...`` mounts and local tests."""

    def __init__(self, root: Path, *, chunk_size: int = 4 * 1024 * 1024) -> None:
        self.root = validate_local_path(root)
        self.chunk_size = chunk_size

    def _resolve(self, relative: str) -> Path:
        candidate = (self.root / relative).resolve()
        try:
            candidate.relative_to(self.root)
        except ValueError as exc:
            raise TransferError("resolved path escapes the store root") from exc
        return candidate

    def _meta_path(self, relative: str) -> Path:
        return self.root / "._meta" / f"{relative}.json"

    def exists(self, path: str) -> bool:
        return self._resolve(path).is_file()

    def stat(self, path: str) -> ObjectStat | None:
        target = self._resolve(path)
        if not target.is_file():
            return None
        return ObjectStat(path=path, size_bytes=target.stat().st_size, sha256=self._read_hash(path))

    def content_sha256(self, path: str) -> str | None:
        """Hash one object when a decision needs a checksum, then cache it."""

        target = self._resolve(path)
        if not target.is_file():
            return None
        cached = self._read_hash(path)
        if cached:
            return cached
        digest = sha256_file(target, chunk_size=self.chunk_size)
        self._write_hash(path, digest, target.stat().st_size)
        return digest

    def list_files(self, prefix: str = "", *, recursive: bool = True) -> Iterator[ObjectStat]:
        base = self._resolve(prefix) if prefix else self.root
        if base.is_file():
            stat = self.stat(prefix)
            if stat is not None:
                yield stat
            return
        if not base.exists():
            return
        iterator = base.rglob("*") if recursive else base.glob("*")
        for item in iterator:
            if not item.is_file() or is_temp_object(item.name) or self._is_meta(item):
                continue
            relative = item.relative_to(self.root).as_posix()
            yield ObjectStat(
                path=relative,
                size_bytes=item.stat().st_size,
                sha256=self._read_hash(relative),
            )

    def upload_file(
        self,
        local_path: Path,
        remote_path: str,
        *,
        sha256: str,
        overwrite: bool,
        atomic: bool,
    ) -> None:
        destination = self._resolve(remote_path)
        if destination.exists() and not overwrite:
            raise TransferError("destination exists and overwrite is disabled")
        destination.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = destination.with_name(unique_temp_name(destination.name))
        try:
            shutil.copyfile(local_path, tmp_path)
            if tmp_path.stat().st_size != local_path.stat().st_size:
                raise TransferError("staged upload size does not match the source")
            self._publish(tmp_path, destination, overwrite=overwrite)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise
        self._write_hash(remote_path, sha256, destination.stat().st_size)
        del atomic

    def download_file(self, remote_path: str, local_path: Path) -> None:
        source = self._resolve(remote_path)
        if not source.is_file():
            raise TransferError("remote file does not exist")
        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.with_name(unique_temp_name(local_path.name))
        try:
            shutil.copyfile(source, tmp_path)
            self._publish(tmp_path, local_path, overwrite=True)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

    def delete(self, path: str) -> None:
        target = self._resolve(path)
        if target.is_file():
            target.unlink()
        meta = self._meta_path(path)
        if meta.is_file():
            meta.unlink()

    def _publish(self, tmp_path: Path, destination: Path, *, overwrite: bool) -> None:
        try:
            if not overwrite:
                try:
                    os.link(tmp_path, destination)
                    tmp_path.unlink()
                    return
                except OSError as exc:
                    retryable = {
                        errno.EEXIST,
                        errno.EXDEV,
                        errno.EPERM,
                        errno.EOPNOTSUPP,
                        errno.ENOTSUP,
                    }
                    if exc.errno not in retryable:
                        raise
                    if exc.errno == errno.EEXIST or destination.exists():
                        raise TransferError("destination exists and overwrite is disabled") from exc
            os.replace(tmp_path, destination)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise TransferError(f"failed to publish file: {exc}") from exc
            staged = destination.with_name(unique_temp_name(destination.name))
            shutil.copyfile(tmp_path, staged)
            os.replace(staged, destination)
            tmp_path.unlink()

    def _read_hash(self, relative: str) -> str | None:
        meta = self._meta_path(relative)
        if not meta.is_file():
            return None
        try:
            payload = json.loads(meta.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return None
        value = payload.get("sha256")
        stored_size = payload.get("size_bytes")
        target = self._resolve(relative)
        if stored_size != target.stat().st_size:
            return None
        return value if isinstance(value, str) and value else None

    def _write_hash(self, relative: str, digest: str, size: int) -> None:
        meta = self._meta_path(relative)
        meta.parent.mkdir(parents=True, exist_ok=True)
        meta.write_text(json.dumps({"sha256": digest, "size_bytes": size}), encoding="utf-8")

    def _is_meta(self, path: Path) -> bool:
        try:
            path.relative_to(self.root / "._meta")
            return True
        except ValueError:
            return False
