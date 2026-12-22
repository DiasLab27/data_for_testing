"""Upload organized files to ADLS Gen2 or a Unity Catalog Volume."""

from __future__ import annotations

import logging
import time
from pathlib import Path

from landing_zone.adls_client import AdlsClient
from landing_zone.config import LandingConfig
from landing_zone.conflict import decide_conflict
from landing_zone.errors import PathValidationError, TransferError, error_code_for
from landing_zone.execution import map_bounded
from landing_zone.integrity import sha256_file
from landing_zone.logging_setup import log_event
from landing_zone.models import ConflictPolicy, ItemResult, ObjectStat, SummaryReport
from landing_zone.paths import (
    authorize_remote_path,
    is_temp_object,
    join_remote,
    safe_relative_to,
    validate_local_path,
)
from landing_zone.store import ObjectStore, resolve_store

LOGGER = logging.getLogger("landing_zone")


class AdlsUploader:
    """Idempotent, optionally atomic uploader for landing-zone files."""

    def __init__(
        self,
        config: LandingConfig,
        *,
        store: ObjectStore | None = None,
        client: AdlsClient | None = None,
        destination: str | None = None,
        on_conflict: ConflictPolicy | None = None,
        atomic: bool | None = None,
        recursive: bool | None = None,
        max_workers: int | None = None,
        dry_run: bool = False,
        fail_fast: bool = False,
        run_id: str | None = None,
        skip_work_paths: bool = True,
    ) -> None:
        self.config = config
        self.store, self.prefix = resolve_store(config, destination, client=client) if store is None else (
            store,
            (destination or config.paths.landing_prefix).lstrip("/"),
        )
        if store is not None and destination:
            self.prefix = destination.lstrip("/")
        self.on_conflict = on_conflict or config.transfer.on_conflict
        self.atomic = config.transfer.atomic_upload if atomic is None else atomic
        self.recursive = config.transfer.recursive if recursive is None else recursive
        self.max_workers = max_workers or config.transfer.max_workers
        self.dry_run = dry_run
        self.fail_fast = fail_fast
        self.compare_hash = config.transfer.compare_hash
        self.run_id = run_id or "local"
        self.skip_work_paths = skip_work_paths

    def collect_local_files(self, source: str | Path) -> list[Path]:
        """Return files to upload from a file or directory."""

        path = validate_local_path(source)
        if path.is_file():
            return [path]
        if not path.is_dir():
            if self.dry_run:
                return []
            raise PathValidationError(f"source does not exist: {path}")
        iterator = path.rglob("*") if self.recursive else path.glob("*")
        files = [
            item
            for item in iterator
            if item.is_file()
            and not is_temp_object(item.name)
            and not (self.skip_work_paths and _is_work_path(item))
        ]
        return sorted(files)

    def remote_path_for(self, source_root: Path, file_path: Path) -> str:
        """Build the remote object path, preserving relative layout under the prefix."""

        if source_root.is_file():
            relative = file_path.name
        else:
            relative = safe_relative_to(file_path, source_root)
        remote = join_remote(self.prefix, relative)
        return authorize_remote_path(remote, self.config.allowed_prefixes)

    def upload(self, source: str | Path) -> SummaryReport:
        """Upload one file or a directory tree and return a summary report."""

        started = time.perf_counter()
        source_path = validate_local_path(source)
        files = self.collect_local_files(source_path)
        report = SummaryReport(command="upload", run_id=self.run_id)
        log_event(
            LOGGER,
            logging.INFO,
            "upload_started",
            source=str(source_path),
            destination=self.prefix,
            status="started",
            run_id=self.run_id,
        )
        if not files:
            report.duration_ms = _elapsed_ms(started)
            return report

        def _run(file_path: Path) -> ItemResult:
            return self._upload_one(source_path, file_path)

        results = map_bounded(
            _run,
            files,
            self.max_workers,
            self.fail_fast,
            on_cancelled=lambda path: self._status_item(path, "cancelled"),
            on_unprocessed=lambda path: self._status_item(path, "unprocessed"),
            on_error=lambda path, exc: self._status_item(
                path, "failed", error=str(exc), error_code=error_code_for(exc)
            ),
        )
        for item in results:
            report.add(item)
        report.duration_ms = _elapsed_ms(started)
        log_event(
            LOGGER,
            logging.INFO,
            "upload_finished",
            status=report.outcome,
            duration_ms=report.duration_ms,
            size_bytes=report.total_bytes,
            run_id=self.run_id,
        )
        return report

    def _upload_one(self, source_root: Path, file_path: Path) -> ItemResult:
        started = time.perf_counter()
        size = file_path.stat().st_size
        digest: str | None = None
        try:
            remote = self.remote_path_for(source_root, file_path)
            existing = self.store.stat(remote)
            existing = self._with_hash(existing, remote, size)
            digest = self._incoming_hash(file_path, existing, size)
            decision = decide_conflict(
                exists=existing is not None,
                existing_size=existing.size_bytes if existing else None,
                existing_hash=existing.sha256 if existing else None,
                incoming_size=size,
                incoming_hash=digest,
                policy=self.on_conflict,
                compare_hash=self.compare_hash,
            )
            target = remote
            if decision.action == "version":
                digest = digest or sha256_file(file_path, chunk_size=self.config.transfer.chunk_size_bytes)
                target = _versioned_name(remote, digest)
                version = self._with_hash(self.store.stat(target), target, size)
                if version is not None:
                    version_decision = decide_conflict(
                        exists=True,
                        existing_size=version.size_bytes,
                        existing_hash=version.sha256,
                        incoming_size=size,
                        incoming_hash=digest,
                        policy="fail",
                        compare_hash=self.compare_hash,
                    )
                    if version_decision.action != "skip":
                        return self._result(
                            file_path,
                            target,
                            "failed",
                            size,
                            digest,
                            started,
                            verification=version_decision.verification,
                            error="versioned destination already exists with different content",
                            error_code="DESTINATION_CONFLICT",
                        )
                    return self._result(
                        file_path, target, "skipped", size, digest, started, verification="verified"
                    )
            if decision.action == "skip":
                return self._result(
                    file_path, remote, "skipped", size, digest, started, verification=decision.verification
                )
            if decision.action in {"fail", "conflict"}:
                status = "failed" if decision.action == "fail" else "conflict"
                return self._result(
                    file_path,
                    remote,
                    status,
                    size,
                    digest,
                    started,
                    verification=decision.verification,
                    error="destination exists with different or unverified content",
                    error_code=decision.error_code,
                )
            if self.dry_run:
                return self._result(
                    file_path, target, "dry_run", size, digest, started, verification=decision.verification
                )
            digest = digest or sha256_file(file_path, chunk_size=self.config.transfer.chunk_size_bytes)
            try:
                self.store.upload_file(
                    file_path,
                    target,
                    sha256=digest,
                    overwrite=decision.action == "overwrite",
                    atomic=self.atomic,
                )
            except TransferError as exc:
                if "destination exists" not in str(exc):
                    raise
                raced = self._with_hash(self.store.stat(target), target, size)
                raced_decision = decide_conflict(
                    exists=raced is not None,
                    existing_size=raced.size_bytes if raced else None,
                    existing_hash=raced.sha256 if raced else None,
                    incoming_size=size,
                    incoming_hash=digest
                    or sha256_file(file_path, chunk_size=self.config.transfer.chunk_size_bytes),
                    policy=self.on_conflict,
                    compare_hash=self.compare_hash,
                )
                if raced_decision.action == "skip":
                    return self._result(
                        file_path,
                        target,
                        "skipped",
                        size,
                        digest,
                        started,
                        verification=raced_decision.verification,
                    )
                status = "failed" if raced_decision.action == "fail" else "conflict"
                return self._result(
                    file_path,
                    target,
                    status,
                    size,
                    digest,
                    started,
                    verification=raced_decision.verification,
                    error="destination exists with different or unverified content",
                    error_code=raced_decision.error_code,
                )
            return self._result(
                file_path, target, "processed", size, digest, started, verification=decision.verification
            )
        except Exception as exc:
            log_event(
                LOGGER,
                logging.ERROR,
                "upload_failed",
                source=str(file_path),
                status="failed",
                error=str(exc),
                duration_ms=_elapsed_ms(started),
                run_id=self.run_id,
            )
            return self._result(
                file_path,
                None,
                "failed",
                size,
                digest,
                started,
                error=str(exc),
                error_code=error_code_for(exc),
            )

    def _with_hash(self, existing: ObjectStat | None, remote: str, size: int) -> ObjectStat | None:
        if existing is None or not self.compare_hash or existing.sha256 or existing.size_bytes != size:
            return existing
        hasher = getattr(self.store, "content_sha256", None)
        if hasher is None:
            return existing
        digest = hasher(remote)
        return ObjectStat(
            path=existing.path, size_bytes=existing.size_bytes, sha256=digest, etag=existing.etag
        )

    def _incoming_hash(self, file_path: Path, existing: ObjectStat | None, size: int) -> str | None:
        if existing is None:
            return None
        if existing.size_bytes != size and self.on_conflict not in {"overwrite", "versioned"}:
            return None
        if not self.compare_hash and existing.size_bytes == size:
            return None
        return sha256_file(file_path, chunk_size=self.config.transfer.chunk_size_bytes)

    def _result(
        self,
        file_path: Path,
        destination: str | None,
        status: str,
        size: int,
        digest: str | None,
        started: float,
        *,
        verification: str | None = None,
        error: str | None = None,
        error_code: str | None = None,
    ) -> ItemResult:
        return ItemResult(
            source=str(file_path),
            destination=destination,
            status=status,  # type: ignore[arg-type]
            size_bytes=size,
            sha256=digest,
            duration_ms=_elapsed_ms(started),
            error=error,
            error_code=error_code,
            verification=verification,
            stage="upload",
            run_id=self.run_id,
            file_id=destination,
        )

    def _status_item(
        self,
        file_path: Path,
        status: str,
        *,
        error: str | None = None,
        error_code: str | None = None,
    ) -> ItemResult:
        return ItemResult(
            source=str(file_path),
            destination=None,
            status=status,  # type: ignore[arg-type]
            error=error,
            error_code=error_code,
            stage="upload",
            run_id=self.run_id,
        )


def _versioned_name(remote: str, digest: str) -> str:
    path = Path(remote)
    return join_remote(str(path.parent).replace("\\", "/"), f"{path.stem}.{digest[:16]}{path.suffix}")


def _is_work_path(path: Path) -> bool:
    return any(part.startswith("._") or part in {"_manifests", "_work", "_quarantine"} for part in path.parts)


def _map_parallel(fn, items, max_workers: int, fail_fast: bool):
    """Compatibility wrapper used by older callers."""

    return map_bounded(
        fn,
        items,
        max_workers,
        fail_fast,
        on_cancelled=lambda item: ItemResult(source=str(item), destination=None, status="cancelled"),
        on_unprocessed=lambda item: ItemResult(source=str(item), destination=None, status="unprocessed"),
        on_error=lambda item, exc: ItemResult(
            source=str(item), destination=None, status="failed", error=str(exc)
        ),
    )


def _elapsed_ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)
