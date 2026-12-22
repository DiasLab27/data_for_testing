"""Shared ADLS Gen2 client with DefaultAzureCredential, retries, and streaming IO."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Protocol

from landing_zone.config import LandingConfig, RetryConfig
from landing_zone.errors import TransferError
from landing_zone.integrity import DEFAULT_CHUNK_SIZE, sha256_file
from landing_zone.logging_setup import log_event
from landing_zone.models import ObjectStat
from landing_zone.paths import is_temp_object, join_remote, normalize_remote_path, unique_temp_name

LOGGER = logging.getLogger("landing_zone")


class TokenCredential(Protocol):
    """Minimal credential protocol so tests can inject a fake."""

    def get_token(self, *scopes: str, **kwargs: Any) -> Any: ...


def build_credential() -> Any:
    """Return DefaultAzureCredential covering Managed Identity, SP, and Azure CLI."""

    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential(exclude_interactive_browser_credential=True)


class AdlsClient:
    """Thin wrapper around DataLakeServiceClient for landing-zone transfers."""

    def __init__(
        self,
        config: LandingConfig,
        *,
        credential: Any | None = None,
        service_client: Any | None = None,
    ) -> None:
        self.config = config
        self.filesystem = config.storage.filesystem
        self.chunk_size = config.transfer.chunk_size_bytes
        if service_client is not None:
            self._service = service_client
        else:
            self._service = self._build_service(config, credential or build_credential())
        self._fs = self._service.get_file_system_client(self.filesystem)

    @staticmethod
    def _build_service(config: LandingConfig, credential: Any) -> Any:
        from azure.storage.filedatalake import DataLakeServiceClient

        retry: RetryConfig = config.retry
        return DataLakeServiceClient(
            account_url=config.storage.account_url,
            credential=credential,
            retry_total=retry.total,
            retry_connect=retry.total,
            retry_read=retry.total,
            retry_status=retry.total,
            retry_backoff_factor=retry.backoff_factor,
            retry_mode=retry.retry_mode,
        )

    def _file(self, path: str) -> Any:
        return self._fs.get_file_client(normalize_remote_path(path))

    def exists(self, path: str) -> bool:
        """Return True when a file exists at ``path``."""

        client = self._file(path)
        try:
            return bool(client.exists())
        except Exception as exc:
            raise TransferError(f"failed to stat remote path: {exc}") from exc

    def stat(self, path: str) -> ObjectStat | None:
        """Return size, ETag, and stored SHA-256 metadata when the file exists.

        One properties call is used. A missing SHA-256 is not treated as a checksum,
        and the ETag is only a version validator.
        """

        client = self._file(path)
        try:
            props = client.get_file_properties()
        except Exception as exc:
            if _is_not_found(exc):
                return None
            raise TransferError(f"failed to read remote properties: {exc}") from exc
        metadata = {str(key).lower(): str(value) for key, value in (props.metadata or {}).items()}
        size = int(getattr(props, "size", 0) or 0)
        etag = str(getattr(props, "etag", "") or "") or None
        return ObjectStat(
            path=normalize_remote_path(path),
            size_bytes=size,
            sha256=metadata.get("sha256"),
            etag=etag,
        )

    def list_files(self, prefix: str = "", *, recursive: bool = True) -> Iterator[ObjectStat]:
        """Yield files under ``prefix``. Directory markers and temp objects are skipped."""

        normalized = normalize_remote_path(prefix)
        try:
            paths = self._fs.get_paths(path=normalized or None, recursive=recursive)
            for item in paths:
                name = str(item.name)
                if getattr(item, "is_directory", False):
                    continue
                if is_temp_object(name):
                    continue
                size = int(getattr(item, "content_length", 0) or 0)
                etag = str(getattr(item, "etag", "") or "") or None
                yield ObjectStat(path=name, size_bytes=size, sha256=None, etag=etag)
        except Exception as exc:
            raise TransferError(f"failed to list remote prefix: {exc}") from exc

    def ensure_directory(self, path: str) -> None:
        """Create a directory path if it does not already exist."""

        normalized = normalize_remote_path(path)
        if not normalized:
            return
        directory = self._fs.get_directory_client(normalized)
        try:
            if not directory.exists():
                directory.create_directory()
        except Exception as exc:
            raise TransferError(f"failed to create remote directory: {exc}") from exc

    def upload_file(
        self,
        local_path: Path,
        remote_path: str,
        *,
        sha256: str,
        overwrite: bool,
        atomic: bool,
    ) -> None:
        """Stream a local file to ADLS, optionally via a temporary name and rename."""

        destination = normalize_remote_path(remote_path)
        parent = str(Path(destination).parent).replace("\\", "/")
        if parent not in {".", ""}:
            self.ensure_directory(parent)
        target = destination
        if atomic:
            target = join_remote(parent if parent not in {".", ""} else "", unique_temp_name(destination))
        client = self._file(target)
        metadata = {"sha256": sha256}
        try:
            with local_path.open("rb") as handle:
                client.upload_data(
                    handle,
                    overwrite=True if atomic else overwrite,
                    length=local_path.stat().st_size,
                    metadata=metadata,
                    max_concurrency=1,
                    chunk_size=self.chunk_size or DEFAULT_CHUNK_SIZE,
                )
            if atomic:
                self._rename(target, destination, overwrite=overwrite)
        except Exception as exc:
            if atomic:
                self._delete_quietly(target)
            raise TransferError(f"upload failed: {exc}") from exc

    def download_file(self, remote_path: str, local_path: Path) -> None:
        """Stream a remote file to a local temporary path, then replace the destination."""

        local_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = local_path.with_name(unique_temp_name(local_path.name))
        client = self._file(remote_path)
        try:
            downloader = client.download_file(max_concurrency=1)
            with tmp_path.open("wb") as handle:
                downloader.readinto(handle)
            tmp_path.replace(local_path)
        except Exception as exc:
            if tmp_path.exists():
                tmp_path.unlink()
            raise TransferError(f"download failed: {exc}") from exc

    def delete(self, path: str) -> None:
        """Delete a remote file if it exists."""

        client = self._file(path)
        try:
            if client.exists():
                client.delete_file()
        except Exception as exc:
            raise TransferError(f"delete failed: {exc}") from exc

    def _rename(self, source: str, destination: str, *, overwrite: bool) -> None:
        """Move a verified temporary object onto ``destination``.

        ADLS Gen2 rename does not replace an existing file. The previous destination
        is not deleted first. When overwrite is requested, the current file is renamed
        aside only after the replacement has been staged. If the final rename fails,
        the previous file is renamed back and remains the valid destination.
        """

        source_client = self._file(source)
        dest_client = self._file(destination)
        destination_exists = _exists(dest_client)
        new_name = f"{self.filesystem}/{normalize_remote_path(destination)}"
        if not destination_exists:
            try:
                source_client.rename_file(new_name)
            except Exception as exc:
                self._delete_quietly(source)
                raise TransferError(
                    f"rename failed and the previous destination was preserved: {exc}"
                ) from exc
            return
        if not overwrite:
            self._delete_quietly(source)
            raise TransferError("destination exists and overwrite is disabled")
        backup = f"{destination}.__backup__"
        backup_name = f"{self.filesystem}/{normalize_remote_path(backup)}"
        try:
            dest_client.rename_file(backup_name)
        except Exception as exc:
            self._delete_quietly(source)
            raise TransferError(
                f"could not stage replacement; existing destination preserved: {exc}"
            ) from exc
        try:
            source_client.rename_file(new_name)
        except Exception as exc:
            try:
                self._file(backup).rename_file(new_name)
            except Exception as restore_exc:
                raise TransferError(
                    f"replacement failed and restoring the previous destination failed: {restore_exc}"
                ) from exc
            self._delete_quietly(source)
            raise TransferError(f"replacement failed; previous destination restored: {exc}") from exc
        self._delete_quietly(backup)

    def _delete_quietly(self, path: str) -> None:
        try:
            self.delete(path)
        except TransferError:
            log_event(LOGGER, logging.WARNING, "temp_cleanup_failed", destination=path, status="failed")

    def local_matches(self, local_path: Path, remote: ObjectStat, *, compare_hash: bool) -> bool:
        """Return True when a local file is identical to the remote object."""

        if not local_path.is_file():
            return False
        if local_path.stat().st_size != remote.size_bytes:
            return False
        if not compare_hash:
            return True
        local_hash = sha256_file(local_path, chunk_size=self.chunk_size)
        if remote.sha256:
            return local_hash == remote.sha256
        return False


def _exists(client: Any) -> bool:
    try:
        return bool(client.exists())
    except Exception as exc:
        if _is_not_found(exc):
            return False
        raise TransferError(f"failed to stat remote path: {exc}") from exc


def _is_not_found(exc: Exception) -> bool:
    status = getattr(exc, "status_code", None)
    if status == 404:
        return True
    name = exc.__class__.__name__
    return "NotFound" in name or "ResourceNotFound" in name
