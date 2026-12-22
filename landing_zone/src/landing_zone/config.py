"""Strict YAML configuration for the landing-zone utilities."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from landing_zone.errors import ConfigValidationError, PathValidationError
from landing_zone.models import ConflictPolicy
from landing_zone.paths import (
    parse_abfss,
    parse_account_url,
    parse_volume,
    validate_identifier,
    validate_source_url,
)

CONFIG_VERSION = "1.0.0"
MAX_CONFIG_BYTES = 1_048_576


class StrictModel(BaseModel):
    """Pydantic base that rejects unknown fields and implicit coercion."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class StorageConfig(StrictModel):
    """ADLS Gen2 account and filesystem settings. No secrets belong here."""

    account_url: str
    filesystem: str
    base_prefix: str = ""

    @field_validator("account_url")
    @classmethod
    def _account_url(cls, value: str) -> str:
        return parse_account_url(value)

    @field_validator("filesystem")
    @classmethod
    def _filesystem(cls, value: str) -> str:
        if not value or not value.replace("-", "").isalnum() or value != value.lower():
            raise ValueError("filesystem must be a lowercase container name")
        return value


class UnityCatalogConfig(StrictModel):
    """Optional mapping between a UC Volume path and its ADLS location."""

    volume_root: str | None = None
    abfss_root: str | None = None

    @field_validator("volume_root")
    @classmethod
    def _volume_root(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return parse_volume(value).uri

    @field_validator("abfss_root")
    @classmethod
    def _abfss_root(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return parse_abfss(value).uri


class TransferConfig(StrictModel):
    """Concurrency, integrity, and write-safety settings."""

    max_workers: int = Field(default=8, ge=1, le=32)
    chunk_size_bytes: int = Field(default=4 * 1024 * 1024, ge=64 * 1024, le=64 * 1024 * 1024)
    atomic_upload: bool = True
    on_conflict: ConflictPolicy = "skip"
    recursive: bool = True
    preserve_structure: bool = True
    compare_hash: bool = True
    max_download_bytes: int = Field(default=2_147_483_648, ge=1)
    max_archive_entries: int = Field(default=100_000, ge=1)
    max_uncompressed_bytes: int = Field(default=8_589_934_592, ge=1)
    max_compression_ratio: float = Field(default=200.0, gt=1.0)
    max_archive_bytes: int = Field(default=2_147_483_648, ge=1)


class RetryConfig(StrictModel):
    """Azure SDK exponential backoff settings for transient HTTP errors."""

    total: int = Field(default=5, ge=0, le=10)
    backoff_factor: float = Field(default=0.8, ge=0.0, le=10.0)
    retry_mode: Literal["exponential", "fixed"] = "exponential"


class PathsConfig(StrictModel):
    """Local staging directories and landing roots."""

    local_staging: str = "staging"
    local_organized: str = "organized"
    domain: str = "default"
    landing_prefix: str = "landing/input"
    quarantine_prefix: str = "landing/quarantine"
    local_resume: str = ""
    local_quarantine: str = ""

    @field_validator("domain")
    @classmethod
    def _domain(cls, value: str) -> str:
        parts = value.split("/")
        valid = all(part.replace("_", "").replace("-", "").isalnum() for part in parts)
        if not value or not valid:
            raise ValueError("domain must be a simple path of letters, digits, '_' or '-'")
        if ".." in value or value.startswith("/"):
            raise ValueError("domain must be a relative name")
        return value.strip("/")


def _identifier(value: str, label: str) -> str:
    try:
        return validate_identifier(value, label=label)
    except PathValidationError as exc:
        raise ValueError(str(exc)) from None


class FilesystemSourceConfig(StrictModel):
    """Copy files from a local directory, mounted share, or UC Volume."""

    name: str
    kind: Literal["filesystem"]
    path: str
    recursive: bool = True
    dataset: str | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _identifier(value, "source name")

    @field_validator("dataset")
    @classmethod
    def _dataset(cls, value: str | None) -> str | None:
        return None if value is None else _identifier(value, "dataset")


class AdlsSourceConfig(StrictModel):
    """Download files from ADLS Gen2 or a mapped landing Volume prefix."""

    name: str
    kind: Literal["adls"]
    prefix: str
    recursive: bool = True
    dataset: str | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _identifier(value, "source name")

    @field_validator("dataset")
    @classmethod
    def _dataset(cls, value: str | None) -> str | None:
        return None if value is None else _identifier(value, "dataset")


class ApiSourceConfig(StrictModel):
    """Fetch one HTTP(S) resource and store the response as a file."""

    name: str
    kind: Literal["api", "http"]
    url: str
    output_name: str
    auth_env: str | None = None
    timeout_seconds: int = Field(default=30, ge=1, le=300)
    dataset: str | None = None
    expected_format: str | None = None
    checksum: str | None = None
    checksum_algorithm: Literal["sha256", "sha1"] | None = None

    @field_validator("name")
    @classmethod
    def _name(cls, value: str) -> str:
        return _identifier(value, "source name")

    @field_validator("dataset")
    @classmethod
    def _dataset(cls, value: str | None) -> str | None:
        return None if value is None else _identifier(value, "dataset")

    @field_validator("output_name")
    @classmethod
    def _output_name(cls, value: str) -> str:
        if not value or "/" in value or "\\" in value or value in {".", ".."}:
            raise ValueError("output_name must be a single file name")
        return value


SourceConfig = Annotated[
    FilesystemSourceConfig | AdlsSourceConfig | ApiSourceConfig,
    Field(discriminator="kind"),
]


class LandingConfig(StrictModel):
    """Root configuration document."""

    config_version: str
    storage: StorageConfig
    unity_catalog: UnityCatalogConfig = Field(default_factory=UnityCatalogConfig)
    transfer: TransferConfig = Field(default_factory=TransferConfig)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    paths: PathsConfig = Field(default_factory=PathsConfig)
    sources: list[SourceConfig] = Field(default_factory=list)
    allowed_prefixes: list[str] = Field(default_factory=list)
    allowed_local_roots: list[str] = Field(default_factory=list)
    allowed_source_roots: list[str] = Field(default_factory=list)
    allowed_source_urls: list[str] = Field(default_factory=list)

    @field_validator("config_version")
    @classmethod
    def _version(cls, value: str) -> str:
        if value != CONFIG_VERSION:
            raise ValueError(f"unsupported config_version; expected {CONFIG_VERSION}")
        return value

    @model_validator(mode="after")
    def _prefixes(self) -> LandingConfig:
        if not self.allowed_prefixes:
            return self.model_copy(
                update={
                    "allowed_prefixes": [
                        prefix
                        for prefix in (
                            self.storage.base_prefix,
                            self.paths.landing_prefix,
                            self.paths.quarantine_prefix,
                        )
                        if prefix
                    ]
                }
            )
        return self

    @model_validator(mode="after")
    def _source_urls(self) -> LandingConfig:
        names = [source.name for source in self.sources]
        if len(names) != len(set(names)):
            raise ValueError("duplicate source identifier")
        for source in self.sources:
            if isinstance(source, ApiSourceConfig):
                validate_source_url(source.url, self.allowed_source_urls or None)
        return self

    @model_validator(mode="after")
    def _storage_identity(self) -> LandingConfig:
        """Reject an ABFSS root that disagrees with the declared storage account or container."""

        abfss_root = self.unity_catalog.abfss_root
        if not abfss_root:
            return self
        try:
            location = parse_abfss(abfss_root)
        except PathValidationError as exc:
            raise ValueError(str(exc)) from None
        if location.filesystem != self.storage.filesystem:
            raise ValueError("unity_catalog.abfss_root filesystem does not match storage.filesystem")
        if location.account_url != self.storage.account_url:
            raise ValueError("unity_catalog.abfss_root account does not match storage.account_url")
        landing = self.paths.landing_prefix.strip("/")
        if landing and location.path and not (
            location.path == landing
            or location.path.startswith(landing + "/")
            or landing.startswith(location.path + "/")
        ):
            raise ValueError("unity_catalog.abfss_root path does not match paths.landing_prefix")
        return self


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate keys."""


def _construct_mapping(loader: _StrictLoader, node: yaml.MappingNode) -> dict[str, Any]:
    mapping: dict[str, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=True)
        if not isinstance(key, str):
            raise ConfigValidationError("YAML mapping keys must be strings")
        if key in mapping:
            raise ConfigValidationError(f"duplicate YAML key '{key}'")
        mapping[key] = loader.construct_object(value_node, deep=True)
    return mapping


_StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping)


def _read_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise ConfigValidationError(f"config file not found: {path}")
    if path.stat().st_size > MAX_CONFIG_BYTES:
        raise ConfigValidationError("config file exceeds the maximum allowed size")
    try:
        document = yaml.load(path.read_text(encoding="utf-8"), Loader=_StrictLoader)  # noqa: S506
    except yaml.YAMLError as exc:
        raise ConfigValidationError("config file is not valid YAML") from exc
    if not isinstance(document, dict):
        raise ConfigValidationError("config root must be a mapping")
    return document


def _env_overrides() -> dict[str, Any]:
    """Apply non-secret environment overrides."""

    storage: dict[str, Any] = {}
    if url := os.environ.get("LANDING_ACCOUNT_URL"):
        storage["account_url"] = url
    if filesystem := os.environ.get("LANDING_FILESYSTEM"):
        storage["filesystem"] = filesystem
    if prefix := os.environ.get("LANDING_BASE_PREFIX"):
        storage["base_prefix"] = prefix
    overrides: dict[str, Any] = {}
    if storage:
        overrides["storage"] = storage
    if domain := os.environ.get("LANDING_DOMAIN"):
        overrides.setdefault("paths", {})["domain"] = domain
    return overrides


def _deep_merge(base: dict[str, Any], overlay: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in overlay.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def load_config(
    path: str | Path | None = None,
    *,
    overrides: dict[str, Any] | None = None,
) -> LandingConfig:
    """Load, merge, and strictly validate landing-zone configuration."""

    document: dict[str, Any] = {}
    if path is not None:
        document = _read_yaml(Path(path))
    document = _deep_merge(document, _env_overrides())
    if overrides:
        document = _deep_merge(document, overrides)
    if "config_version" not in document:
        document["config_version"] = CONFIG_VERSION
    try:
        return LandingConfig.model_validate(document)
    except ValidationError as exc:
        messages = []
        for error in exc.errors(include_url=False, include_input=False, include_context=False):
            location = ".".join(str(part) for part in error["loc"]) or "config"
            messages.append(f"{location}: {error['msg']}")
        raise ConfigValidationError("; ".join(messages)) from None


def default_config_from_env() -> LandingConfig:
    """Build a config from environment variables when no YAML file is supplied."""

    if not os.environ.get("LANDING_ACCOUNT_URL") or not os.environ.get("LANDING_FILESYSTEM"):
        raise ConfigValidationError(
            "provide --config or set LANDING_ACCOUNT_URL and LANDING_FILESYSTEM"
        )
    return load_config(None)
