"""Classify files by format into a collision-safe Auto Loader layout.

Published files land under:

``<destination>/<domain>/<source>/<dataset>/<format>/<relative_path>``

A ZIP, PDF, Excel, or other binary file is not quarantined just because of its
extension. Quarantine is reserved for files that fail validation or are rejected
by an explicit policy.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
from pathlib import Path

from landing_zone.conflict import decide_conflict
from landing_zone.errors import ConflictError, IntegrityError, PathValidationError, error_code_for
from landing_zone.integrity import sha256_file, validate_zip_file
from landing_zone.logging_setup import log_event
from landing_zone.models import ConflictPolicy, ItemResult, SummaryReport
from landing_zone.paths import is_temp_object, unique_temp_name, validate_local_path
from landing_zone.sanitizer import sanitize_sensitive_data

LOGGER = logging.getLogger("landing_zone")

FORMAT_BY_EXTENSION: dict[str, str] = {
    ".csv": "csv",
    ".json": "json",
    ".parquet": "parquet",
    ".orc": "orc",
    ".xml": "xml",
    ".xls": "excel",
    ".xlsx": "excel",
    ".xlsm": "excel",
    ".sql": "sql",
}

ORGANIZED_FORMATS = frozenset({"csv", "json", "parquet", "orc", "xml", "excel", "sql", "other"})
_SOURCE_KINDS = {"filesystem", "adls", "api"}


def classify_extension(path: Path) -> str:
    """Return the landing format folder for a file extension."""

    return FORMAT_BY_EXTENSION.get(path.suffix.lower(), "other")


class FileOrganizer:
    """Group files into dataset-specific format folders without silent renaming."""

    def __init__(
        self,
        source_directory: str | Path,
        destination_directory: str | Path,
        *,
        domain: str = "default",
        move_files: bool = False,
        recursive: bool = True,
        organize_others: bool = True,
        on_conflict: ConflictPolicy = "skip",
        dry_run: bool = False,
        fail_fast: bool = False,
        compare_hash: bool = True,
        write_manifest: bool = True,
        source_name: str = "local",
        datasets: dict[str, str] | None = None,
        run_id: str | None = None,
        quarantine_directory: str | Path | None = None,
        allowed_roots: list[Path] | None = None,
        max_archive_entries: int = 100_000,
        max_uncompressed_bytes: int = 8_589_934_592,
        max_compression_ratio: float = 200.0,
        max_archive_bytes: int | None = None,
        manifest_directory: str | Path | None = None,
    ) -> None:
        self.source_directory = validate_local_path(source_directory, allowed_roots=allowed_roots)
        self.destination_directory = validate_local_path(destination_directory, allowed_roots=allowed_roots)
        self.domain = domain.strip("/")
        self.move_files = move_files
        self.recursive = recursive
        self.organize_others = organize_others
        self.on_conflict = on_conflict
        self.dry_run = dry_run
        self.fail_fast = fail_fast
        self.compare_hash = compare_hash
        self.write_manifest = write_manifest
        self.source_name = source_name
        self.datasets = datasets or {}
        self.run_id = run_id or "local"
        self.quarantine_directory = (
            validate_local_path(quarantine_directory, allowed_roots=allowed_roots)
            if quarantine_directory is not None
            else self.destination_directory.parent / "quarantine"
        )
        self.max_archive_entries = max_archive_entries
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.max_compression_ratio = max_compression_ratio
        self.max_archive_bytes = max_archive_bytes
        self.manifest_directory = (
            validate_local_path(manifest_directory, allowed_roots=allowed_roots)
            if manifest_directory is not None
            else self.destination_directory
        )
        if not self.source_directory.is_dir() and not self.dry_run:
            raise PathValidationError(f"source is not a directory: {self.source_directory}")

    def iter_source_files(self) -> list[Path]:
        """Return source files, skipping temp names and already organized folders."""

        if not self.source_directory.is_dir():
            return []
        files: list[Path] = []
        iterator = self.source_directory.rglob("*") if self.recursive else self.source_directory.glob("*")
        for item in iterator:
            if not item.is_file() or is_temp_object(item.name):
                continue
            if item.is_symlink():
                resolved = item.resolve()
                try:
                    resolved.relative_to(self.source_directory.resolve())
                except ValueError as exc:
                    raise PathValidationError("symbolic link resolves outside the source directory") from exc
            files.append(item)
        return sorted(files)

    def identity_for(self, source: Path) -> tuple[str, str, str]:
        """Return source name, dataset, and relative path for a staged file."""

        relative = source.relative_to(self.source_directory).as_posix()
        parts = relative.split("/")
        if len(parts) >= 3 and parts[0] in _SOURCE_KINDS:
            name = parts[1]
            rest = "/".join(parts[2:])
        else:
            name = self.source_name
            rest = relative
        dataset = self.datasets.get(name, name)
        return name, dataset, rest

    def destination_for(self, source: Path, file_format: str) -> Path:
        """Return the deterministic destination path for a source file."""

        name, dataset, relative = self.identity_for(source)
        return self.destination_directory / self.domain / name / dataset / file_format / relative

    def organize(self, planned_sources: list[Path] | None = None) -> SummaryReport:
        """Copy or move files into format folders and return a summary report."""

        started = time.perf_counter()
        report = SummaryReport(command="organize", run_id=self.run_id)
        log_event(
            LOGGER,
            logging.INFO,
            "organize_started",
            source=str(self.source_directory),
            destination=str(self.destination_directory / self.domain),
            status="started",
            run_id=self.run_id,
        )
        sources = planned_sources if planned_sources is not None else self.iter_source_files()
        for source in sources:
            item_started = time.perf_counter()
            try:
                result = self._organize_one(source)
            except Exception as exc:
                result = ItemResult(
                    source=str(source),
                    destination=None,
                    status="failed",
                    error=str(exc),
                    error_code=error_code_for(exc),
                    duration_ms=_elapsed_ms(item_started),
                    stage="organize",
                    run_id=self.run_id,
                )
                log_event(
                    LOGGER,
                    logging.ERROR,
                    "organize_failed",
                    source=str(source),
                    status="failed",
                    error=str(exc),
                    run_id=self.run_id,
                )
                report.add(result)
                if self.fail_fast:
                    break
                continue
            result.duration_ms = _elapsed_ms(item_started)
            report.add(result)
            if result.status in {"failed", "conflict"} and self.fail_fast:
                break
        report.duration_ms = _elapsed_ms(started)
        if self.write_manifest and not self.dry_run:
            self._write_manifest(report)
        log_event(
            LOGGER,
            logging.INFO,
            "organize_finished",
            status=report.outcome,
            duration_ms=report.duration_ms,
            run_id=self.run_id,
        )
        return report

    def _organize_one(self, source: Path) -> ItemResult:
        file_format = classify_extension(source)
        name, dataset, relative = self.identity_for(source)
        if self.dry_run and not source.is_file():
            destination = self.destination_for(source, file_format)
            return self._item(
                source, destination, "dry_run", 0, None, file_format, name, dataset, relative, None
            )
        size = source.stat().st_size if source.is_file() else 0
        if source.suffix.lower() == ".zip" and source.is_file():
            try:
                validate_zip_file(
                    source,
                    max_entries=self.max_archive_entries,
                    max_uncompressed_bytes=self.max_uncompressed_bytes,
                    max_compression_ratio=self.max_compression_ratio,
                    max_archive_bytes=self.max_archive_bytes,
                )
            except IntegrityError as exc:
                return self._quarantine(source, name, dataset, relative, size, str(exc), "INTEGRITY_ERROR")
        if file_format == "other" and not self.organize_others:
            return self._quarantine(
                source,
                name,
                dataset,
                relative,
                size,
                "unsupported format rejected by policy",
                "VALIDATION_ERROR",
            )
        destination = self.destination_for(source, file_format)
        exists = destination.is_file()
        existing_size = destination.stat().st_size if exists else None
        digest = None
        existing_hash = None
        if exists and existing_size == size and source.is_file():
            digest = sha256_file(source)
            existing_hash = sha256_file(destination) if self.compare_hash else None
        elif exists and self.on_conflict in {"overwrite", "versioned"} and source.is_file():
            digest = sha256_file(source)
        decision = decide_conflict(
            exists=exists,
            existing_size=existing_size,
            existing_hash=existing_hash,
            incoming_size=size,
            incoming_hash=digest,
            policy=self.on_conflict,
            compare_hash=self.compare_hash,
        )
        target = destination
        if decision.action == "version":
            if not digest and source.is_file():
                digest = sha256_file(source)
            target = destination.with_name(f"{destination.stem}.{digest[:16]}{destination.suffix}")
            if target.exists():
                version_hash = sha256_file(target) if self.compare_hash else None
                version_decision = decide_conflict(
                    exists=True,
                    existing_size=target.stat().st_size,
                    existing_hash=version_hash,
                    incoming_size=size,
                    incoming_hash=digest,
                    policy="fail",
                    compare_hash=self.compare_hash,
                )
                if version_decision.action == "skip":
                    return self._item(
                        source,
                        target,
                        "skipped",
                        size,
                        digest,
                        file_format,
                        name,
                        dataset,
                        relative,
                        "verified",
                    )
                return self._item(
                    source,
                    target,
                    "failed",
                    size,
                    digest,
                    file_format,
                    name,
                    dataset,
                    relative,
                    version_decision.verification,
                    error="versioned destination already exists with different content",
                    error_code="DESTINATION_CONFLICT",
                )
        if decision.action == "skip":
            return self._item(
                source,
                destination,
                "skipped",
                size,
                digest,
                file_format,
                name,
                dataset,
                relative,
                decision.verification,
            )
        if decision.action in {"fail", "conflict"}:
            status = "failed" if decision.action == "fail" else "conflict"
            return self._item(
                source,
                destination,
                status,
                size,
                digest,
                file_format,
                name,
                dataset,
                relative,
                decision.verification,
                error="destination exists with different or unverified content",
                error_code=decision.error_code,
            )
        if self.dry_run:
            return self._item(
                source,
                target,
                "dry_run",
                size,
                digest,
                file_format,
                name,
                dataset,
                relative,
                decision.verification,
            )
        target.parent.mkdir(parents=True, exist_ok=True)
        self._publish(source, target, overwrite=decision.action == "overwrite")
        digest = digest or (sha256_file(target) if target.is_file() else None)
        return self._item(
            source,
            target,
            "processed",
            size,
            digest,
            file_format,
            name,
            dataset,
            relative,
            decision.verification,
        )

    def _publish(self, source: Path, destination: Path, *, overwrite: bool) -> None:
        tmp = destination.with_name(unique_temp_name(destination.name, self.run_id))
        try:
            if self.move_files:
                shutil.move(str(source), str(tmp))
            else:
                shutil.copyfile(source, tmp)
            if destination.exists() and not overwrite:
                raise ConflictError(f"destination exists: {destination}")
            os.replace(tmp, destination)
        except Exception:
            if tmp.exists():
                tmp.unlink()
            raise

    def _quarantine(
        self,
        source: Path,
        name: str,
        dataset: str,
        relative: str,
        size: int,
        reason: str,
        error_code: str,
    ) -> ItemResult:
        destination = self.quarantine_directory / self.run_id / name / relative
        if self.dry_run:
            return self._item(
                source,
                destination,
                "dry_run",
                size,
                None,
                classify_extension(source),
                name,
                dataset,
                relative,
                None,
                error=reason,
                error_code=error_code,
            )
        try:
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists():
                digest = sha256_file(source) if source.is_file() else "dup"
                destination = destination.with_name(f"{destination.stem}.{digest[:16]}{destination.suffix}")
            if source.is_file():
                shutil.copyfile(source, destination)
            reason_path = destination.with_suffix(destination.suffix + ".reason.json")
            reason_path.write_text(
                json.dumps(
                    sanitize_sensitive_data(
                        {
                            "source": str(source),
                            "run_id": self.run_id,
                            "error_code": error_code,
                            "reason": reason,
                        }
                    ),
                    indent=2,
                ),
                encoding="utf-8",
            )
        except Exception as exc:
            return self._item(
                source,
                None,
                "failed",
                size,
                None,
                classify_extension(source),
                name,
                dataset,
                relative,
                None,
                error=f"quarantine failed: {exc}; original reason: {reason}",
                error_code=error_code,
            )
        return self._item(
            source,
            destination,
            "quarantined",
            size,
            None,
            classify_extension(source),
            name,
            dataset,
            relative,
            None,
            error=reason,
            error_code=error_code,
        )

    def _item(
        self,
        source: Path,
        destination: Path | None,
        status: str,
        size: int,
        digest: str | None,
        file_format: str,
        name: str,
        dataset: str,
        relative: str,
        verification: str | None,
        *,
        error: str | None = None,
        error_code: str | None = None,
    ) -> ItemResult:
        return ItemResult(
            source=str(source),
            destination=str(destination) if destination else None,
            status=status,  # type: ignore[arg-type]
            size_bytes=size,
            sha256=digest,
            error=error,
            format=file_format,
            error_code=error_code,
            verification=verification,
            stage="organize",
            run_id=self.run_id,
            source_name=name,
            dataset=dataset,
            relative_path=relative,
            file_id=f"{name}/{dataset}/{relative}",
        )

    def _write_manifest(self, report: SummaryReport) -> None:
        manifest_dir = self.manifest_directory / "_manifests"
        manifest_dir.mkdir(parents=True, exist_ok=True)
        manifest_path = manifest_dir / f"{self.run_id}.json"
        if manifest_path.exists():
            return
        manifest_path.write_text(
            json.dumps(sanitize_sensitive_data(report.to_dict()), indent=2, sort_keys=True),
            encoding="utf-8",
        )


def _elapsed_ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)
