"""Resolve a destination URI to an ADLS client or a local/Volume store."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Protocol

from landing_zone.adls_client import AdlsClient
from landing_zone.config import LandingConfig
from landing_zone.errors import ConfigValidationError
from landing_zone.local_store import LocalStore
from landing_zone.models import ObjectStat
from landing_zone.paths import parse_abfss, parse_volume, volumes_available


class ObjectStore(Protocol):
    """Minimal store interface shared by ADLS and local Volume backends."""

    def exists(self, path: str) -> bool: ...

    def stat(self, path: str) -> ObjectStat | None: ...

    def list_files(self, prefix: str = "", *, recursive: bool = True) -> Any: ...

    def upload_file(
        self,
        local_path: Path,
        remote_path: str,
        *,
        sha256: str,
        overwrite: bool,
        atomic: bool,
    ) -> None: ...

    def download_file(self, remote_path: str, local_path: Path) -> None: ...

    def delete(self, path: str) -> None: ...


def resolve_store(
    config: LandingConfig,
    destination: str | None = None,
    *,
    client: AdlsClient | None = None,
) -> tuple[ObjectStore, str]:
    """Return a store and the path prefix inside that store.

    ``destination`` may be an ``abfss://`` URI, a ``/Volumes/...`` path, or omitted
    to use the configured landing prefix on ADLS.
    """

    if destination and destination.startswith("/Volumes/"):
        volume = parse_volume(destination)
        if volumes_available():
            return LocalStore(Path(volume.root), chunk_size=config.transfer.chunk_size_bytes), volume.path
        mapped = _map_volume_to_abfss(config, volume.uri)
        location = parse_abfss(mapped)
        store = client or AdlsClient(config)
        prefix = location.path
        return store, prefix

    if destination and destination.startswith("abfss://"):
        location = parse_abfss(destination)
        _require_storage_identity(config, location.filesystem, location.account_url)
        store = client or AdlsClient(config)
        return store, location.path

    if destination and destination.startswith("https://"):
        raise ConfigValidationError("pass ADLS destinations as abfss:// URIs")

    prefix = destination or config.paths.landing_prefix
    store = client or AdlsClient(config)
    return store, prefix.lstrip("/")


def _require_storage_identity(config: LandingConfig, filesystem: str, account_url: str) -> None:
    """Reject a destination whose container or account disagrees with storage settings."""

    if filesystem != config.storage.filesystem:
        raise ConfigValidationError("destination filesystem does not match the configured filesystem")
    if account_url != config.storage.account_url:
        raise ConfigValidationError("destination account does not match the configured storage account")


def _map_volume_to_abfss(config: LandingConfig, volume_uri: str) -> str:
    volume_root = config.unity_catalog.volume_root
    abfss_root = config.unity_catalog.abfss_root
    if not volume_root or not abfss_root:
        raise ConfigValidationError(
            "Volume path used off-cluster requires unity_catalog.volume_root and unity_catalog.abfss_root"
        )
    if volume_uri != volume_root and not volume_uri.startswith(volume_root.rstrip("/") + "/"):
        raise ConfigValidationError("Volume path is outside the configured volume_root")
    suffix = volume_uri[len(volume_root) :].lstrip("/")
    mapped = f"{abfss_root.rstrip('/')}/{suffix}" if suffix else abfss_root
    location = parse_abfss(mapped)
    _require_storage_identity(config, location.filesystem, location.account_url)
    return mapped
