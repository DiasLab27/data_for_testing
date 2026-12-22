"""Shared result and summary models."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from landing_zone.sanitizer import sanitize_sensitive_data

ConflictPolicy = Literal["skip", "fail", "overwrite", "versioned"]
ItemStatus = Literal[
    "processed",
    "skipped",
    "failed",
    "quarantined",
    "dry_run",
    "conflict",
    "cancelled",
    "unprocessed",
]
Verification = Literal["verified", "unverified", "mismatch", "absent"]


@dataclass(frozen=True)
class ObjectStat:
    """Metadata for a remote or local object used in idempotency checks.

    ``sha256`` is set only when a trustworthy content checksum is already known.
    ``etag`` is a resource-version validator, not a content checksum.
    """

    path: str
    size_bytes: int
    sha256: str | None = None
    etag: str | None = None
    is_directory: bool = False


@dataclass
class ItemResult:
    """Outcome of processing a single file."""

    source: str
    destination: str | None
    status: ItemStatus
    size_bytes: int = 0
    sha256: str | None = None
    duration_ms: int = 0
    error: str | None = None
    format: str | None = None
    error_code: str | None = None
    verification: str | None = None
    stage: str | None = None
    run_id: str | None = None
    source_name: str | None = None
    dataset: str | None = None
    relative_path: str | None = None
    file_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = {
            "source": self.source,
            "destination": self.destination,
            "status": self.status,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
            "duration_ms": self.duration_ms,
            "error": self.error,
            "format": self.format,
            "error_code": self.error_code,
            "verification": self.verification,
            "stage": self.stage,
            "run_id": self.run_id,
            "source_name": self.source_name,
            "dataset": self.dataset,
            "relative_path": self.relative_path,
            "file_id": self.file_id,
        }
        return sanitize_sensitive_data(payload)


@dataclass
class SummaryReport:
    """Aggregated run report emitted as JSON at the end of every command.

    Stage counters count operations. ``metrics`` separates those operations from
    distinct files that were actually landed.
    """

    command: str
    processed: int = 0
    skipped: int = 0
    failed: int = 0
    quarantined: int = 0
    dry_run: int = 0
    conflicts: int = 0
    cancelled: int = 0
    unprocessed: int = 0
    total_bytes: int = 0
    duration_ms: int = 0
    run_id: str | None = None
    items: list[ItemResult] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)

    def add(self, item: ItemResult) -> None:
        self.items.append(item)
        if item.status == "processed":
            self.processed += 1
            self.total_bytes += item.size_bytes
        elif item.status == "skipped":
            self.skipped += 1
        elif item.status == "failed":
            self.failed += 1
        elif item.status == "quarantined":
            self.quarantined += 1
        elif item.status == "dry_run":
            self.dry_run += 1
        elif item.status == "conflict":
            self.conflicts += 1
        elif item.status == "cancelled":
            self.cancelled += 1
        elif item.status == "unprocessed":
            self.unprocessed += 1

    @property
    def exit_code(self) -> int:
        return 1 if self.failed or self.conflicts else 0

    @property
    def outcome(self) -> str:
        if self.failed:
            return "failed"
        if self.conflicts:
            return "conflict"
        return "success"

    def to_dict(self, *, include_items: bool = True) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "command": self.command,
            "run_id": self.run_id,
            "processed": self.processed,
            "skipped": self.skipped,
            "failed": self.failed,
            "quarantined": self.quarantined,
            "dry_run": self.dry_run,
            "conflicts": self.conflicts,
            "cancelled": self.cancelled,
            "unprocessed": self.unprocessed,
            "total_bytes": self.total_bytes,
            "duration_ms": self.duration_ms,
            "status": self.outcome,
            "metrics": self.metrics,
        }
        if include_items:
            payload["items"] = [item.to_dict() for item in self.items]
        return sanitize_sensitive_data(payload)
