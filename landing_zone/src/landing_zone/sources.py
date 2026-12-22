"""Extract raw files from filesystems, ADLS, and HTTP APIs into a staging area."""

from __future__ import annotations

import logging
import os
import shutil
import time
from pathlib import Path

from landing_zone.config import (
    AdlsSourceConfig,
    ApiSourceConfig,
    FilesystemSourceConfig,
    LandingConfig,
    SourceConfig,
)
from landing_zone.conflict import decide_conflict
from landing_zone.downloader import AdlsDownloader
from landing_zone.errors import ConfigValidationError, IntegrityError, error_code_for
from landing_zone.http_fetch import HttpFetcher
from landing_zone.http_fetch import resource_id as _api_resource_id
from landing_zone.integrity import sha256_file, validate_zip_file
from landing_zone.logging_setup import log_event
from landing_zone.models import ConflictPolicy, ItemResult, SummaryReport
from landing_zone.paths import is_temp_object, unique_temp_name, validate_local_path
from landing_zone.uploader import _elapsed_ms

LOGGER = logging.getLogger("landing_zone")


class SourceExtractor:
    """Pull configured sources into a local staging directory."""

    def __init__(
        self,
        config: LandingConfig,
        *,
        on_conflict: ConflictPolicy | None = None,
        dry_run: bool = False,
        fail_fast: bool = False,
        max_workers: int | None = None,
        run_id: str | None = None,
        resume_dir: str | Path | None = None,
        quarantine_dir: str | Path | None = None,
        http: HttpFetcher | None = None,
    ) -> None:
        self.config = config
        self.on_conflict = on_conflict or config.transfer.on_conflict
        self.dry_run = dry_run
        self.fail_fast = fail_fast
        self.max_workers = max_workers or config.transfer.max_workers
        self.run_id = run_id or "local"
        self.resume_dir = Path(resume_dir) if resume_dir else None
        self.quarantine_dir = Path(quarantine_dir) if quarantine_dir else None
        self.http = http or HttpFetcher(config)

    def fetch(
        self,
        staging_dir: str | Path,
        *,
        source_names: list[str] | None = None,
        extra_sources: list[SourceConfig] | None = None,
    ) -> SummaryReport:
        """Extract every selected source into ``staging_dir``."""

        started = time.perf_counter()
        roots = [Path(root) for root in self.config.allowed_local_roots] or None
        staging = validate_local_path(staging_dir, allowed_roots=roots)
        if not self.dry_run:
            staging.mkdir(parents=True, exist_ok=True)
        selected = self._select_sources(source_names, extra_sources)
        report = SummaryReport(command="fetch", run_id=self.run_id)
        log_event(
            LOGGER,
            logging.INFO,
            "fetch_started",
            destination=str(staging),
            status="started",
            run_id=self.run_id,
        )
        for source in selected:
            source_report = self._fetch_one(source, staging)
            for item in source_report.items:
                report.add(item)
            if self.fail_fast and (source_report.failed or source_report.conflicts):
                break
        report.duration_ms = _elapsed_ms(started)
        log_event(
            LOGGER,
            logging.INFO,
            "fetch_finished",
            status=report.outcome,
            duration_ms=report.duration_ms,
            size_bytes=report.total_bytes,
            run_id=self.run_id,
        )
        return report

    def _select_sources(
        self,
        source_names: list[str] | None,
        extra_sources: list[SourceConfig] | None,
    ) -> list[SourceConfig]:
        catalog = list(self.config.sources)
        if extra_sources:
            catalog.extend(extra_sources)
        if not catalog:
            raise ConfigValidationError(
                "no sources configured; add sources to YAML or pass --filesystem/--api-url"
            )
        if not source_names:
            return catalog
        wanted = set(source_names)
        selected = [source for source in catalog if source.name in wanted]
        missing = wanted - {source.name for source in selected}
        if missing:
            raise ConfigValidationError(f"unknown source name: {sorted(missing)[0]}")
        return selected

    def _fetch_one(self, source: SourceConfig, staging: Path) -> SummaryReport:
        if isinstance(source, FilesystemSourceConfig):
            return self._fetch_filesystem(source, staging)
        if isinstance(source, AdlsSourceConfig):
            return self._fetch_adls(source, staging)
        if isinstance(source, ApiSourceConfig):
            return self._fetch_api(source, staging)
        raise ConfigValidationError(f"unsupported source kind for {source.name}")

    def _fetch_filesystem(self, source: FilesystemSourceConfig, staging: Path) -> SummaryReport:
        report = SummaryReport(command="fetch", run_id=self.run_id)
        roots = [Path(root) for root in self.config.allowed_source_roots] or None
        source_root = validate_local_path(source.path, allowed_roots=roots)
        if not source_root.exists():
            report.add(
                ItemResult(
                    source=str(source_root),
                    destination=str(staging),
                    status="failed",
                    error="filesystem source does not exist",
                    error_code="VALIDATION_ERROR",
                    stage="fetch",
                    run_id=self.run_id,
                    source_name=source.name,
                )
            )
            return report
        files = (
            [source_root]
            if source_root.is_file()
            else self._list_files(source_root, source.recursive, roots)
        )
        destination_root = staging / "filesystem" / source.name
        for file_path in files:
            report.add(self._copy_local(file_path, source_root, destination_root, source))
            if self.fail_fast and report.failed:
                break
        return report

    def _fetch_adls(self, source: AdlsSourceConfig, staging: Path) -> SummaryReport:
        destination = staging / "adls" / source.name
        downloader = AdlsDownloader(
            self.config,
            source=source.prefix,
            on_conflict=self.on_conflict,
            recursive=source.recursive,
            max_workers=self.max_workers,
            dry_run=self.dry_run,
            fail_fast=self.fail_fast,
            run_id=self.run_id,
        )
        report = downloader.download([source.prefix], destination)
        report.command = "fetch"
        return report

    def _fetch_api(self, source: ApiSourceConfig, staging: Path) -> SummaryReport:
        started = time.perf_counter()
        report = SummaryReport(command="fetch", run_id=self.run_id)
        destination = staging / "api" / source.name / source.output_name
        resume_dir = self.resume_dir or staging.parent / "resume"
        incoming = destination
        try:
            if self.dry_run:
                self.http.download(
                    source,
                    destination,
                    resume_dir=resume_dir,
                    dry_run=True,
                    run_id=self.run_id,
                )
                report.add(
                    ItemResult(
                        source=source.url,
                        destination=str(destination),
                        status="dry_run",
                        duration_ms=_elapsed_ms(started),
                        stage="fetch",
                        run_id=self.run_id,
                        source_name=source.name,
                        dataset=source.dataset or source.name,
                        relative_path=source.output_name,
                        file_id=f"{source.name}/{source.dataset or source.name}/{source.output_name}",
                    )
                )
                return report
            incoming = destination
            if destination.exists():
                incoming = destination.with_name(unique_temp_name(destination.name, self.run_id))
            outcome = self.http.download(
                source,
                incoming,
                resume_dir=resume_dir,
                dry_run=False,
                run_id=self.run_id,
            )
            if destination.exists() and incoming != destination:
                decided = self._apply_api_conflict(source, destination, incoming, outcome, started)
                report.add(decided)
                return report
            report.add(
                ItemResult(
                    source=source.url,
                    destination=str(destination),
                    status="processed",
                    size_bytes=outcome.size_bytes,
                    sha256=outcome.sha256,
                    duration_ms=_elapsed_ms(started),
                    verification="verified",
                    stage="fetch",
                    run_id=self.run_id,
                    source_name=source.name,
                    dataset=source.dataset or source.name,
                    relative_path=source.output_name,
                    file_id=f"{source.name}/{source.dataset or source.name}/{source.output_name}",
                )
            )
        except IntegrityError as exc:
            report.add(self._quarantine_api(source, destination, incoming, resume_dir, str(exc), started))
        except Exception as exc:
            log_event(
                LOGGER,
                logging.ERROR,
                "fetch_api_failed",
                source=source.url,
                status="failed",
                error=str(exc),
                duration_ms=_elapsed_ms(started),
                run_id=self.run_id,
            )
            report.add(
                ItemResult(
                    source=source.url,
                    destination=str(destination),
                    status="failed",
                    error=str(exc),
                    error_code=error_code_for(exc),
                    duration_ms=_elapsed_ms(started),
                    stage="fetch",
                    run_id=self.run_id,
                    source_name=source.name,
                )
            )
        return report

    def _apply_api_conflict(
        self, source, destination: Path, incoming: Path, outcome, started: float
    ) -> ItemResult:
        existing_hash = sha256_file(destination) if self.config.transfer.compare_hash else None
        decision = decide_conflict(
            exists=True,
            existing_size=destination.stat().st_size,
            existing_hash=existing_hash,
            incoming_size=outcome.size_bytes,
            incoming_hash=outcome.sha256,
            policy=self.on_conflict,
            compare_hash=self.config.transfer.compare_hash,
        )
        dataset = source.dataset or source.name
        if decision.action == "skip":
            incoming.unlink(missing_ok=True)
            status = "skipped"
            target = destination
        elif decision.action in {"fail", "conflict"}:
            incoming.unlink(missing_ok=True)
            status = "failed" if decision.action == "fail" else "conflict"
            target = destination
        elif decision.action == "version":
            target = destination.with_name(f"{destination.stem}.{outcome.sha256[:16]}{destination.suffix}")
            if target.exists():
                existing_version_hash = sha256_file(target)
                incoming.unlink(missing_ok=True)
                if existing_version_hash == outcome.sha256:
                    status = "skipped"
                    decision = decide_conflict(
                        exists=True,
                        existing_size=target.stat().st_size,
                        existing_hash=existing_version_hash,
                        incoming_size=outcome.size_bytes,
                        incoming_hash=outcome.sha256,
                        policy="fail",
                        compare_hash=True,
                    )
                else:
                    status = "failed"
                    decision = decide_conflict(
                        exists=True,
                        existing_size=target.stat().st_size,
                        existing_hash=existing_version_hash,
                        incoming_size=outcome.size_bytes,
                        incoming_hash=outcome.sha256,
                        policy="fail",
                        compare_hash=True,
                    )
            else:
                incoming.replace(target)
                status = "processed"
        else:
            incoming.replace(destination)
            status = "processed"
            target = destination
        return ItemResult(
            source=source.url,
            destination=str(target),
            status=status,  # type: ignore[arg-type]
            size_bytes=outcome.size_bytes,
            sha256=outcome.sha256,
            duration_ms=_elapsed_ms(started),
            verification=decision.verification,
            error=None if status in {"skipped", "processed"} else "destination exists with different content",
            error_code=None if status in {"skipped", "processed"} else decision.error_code,
            stage="fetch",
            run_id=self.run_id,
            source_name=source.name,
            dataset=dataset,
            relative_path=source.output_name,
            file_id=f"{source.name}/{dataset}/{source.output_name}",
        )

    def _quarantine_api(
        self,
        source: ApiSourceConfig,
        destination: Path,
        incoming: Path,
        resume_dir: Path,
        reason: str,
        started: float,
    ) -> ItemResult:
        quarantine = (
            (self.quarantine_dir or destination.parent) / self.run_id / source.name / source.output_name
        )
        artifact = _first_existing(
            incoming,
            destination,
            resume_dir / source.name / _api_resource_id(source.url) / "body.part",
        )
        try:
            if artifact is None:
                raise IntegrityError("rejected artifact was not available for quarantine")
            if not self.dry_run:
                quarantine.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(artifact, quarantine)
                if destination.exists():
                    destination.unlink()
                if incoming != destination and incoming.exists():
                    incoming.unlink()
        except Exception as exc:
            return ItemResult(
                source=source.url,
                destination=None,
                status="failed",
                error=f"quarantine failed: {exc}; original reason: {reason}",
                error_code="INTEGRITY_ERROR",
                duration_ms=_elapsed_ms(started),
                stage="fetch",
                run_id=self.run_id,
                source_name=source.name,
            )
        return ItemResult(
            source=source.url,
            destination=str(quarantine),
            status="quarantined",
            error=reason,
            error_code="INTEGRITY_ERROR",
            duration_ms=_elapsed_ms(started),
            stage="fetch",
            run_id=self.run_id,
            source_name=source.name,
        )

    def _copy_local(
        self,
        file_path: Path,
        source_root: Path,
        destination_root: Path,
        source: FilesystemSourceConfig,
    ) -> ItemResult:
        started = time.perf_counter()
        relative = file_path.name if source_root.is_file() else file_path.relative_to(source_root).as_posix()
        destination = destination_root / relative
        size = file_path.stat().st_size
        try:
            if file_path.is_symlink():
                resolved = file_path.resolve()
                root = source_root.resolve() if source_root.is_dir() else source_root.parent.resolve()
                resolved.relative_to(root)
            digest = None
            if destination.exists():
                existing_size = destination.stat().st_size
                existing_hash = None
                if existing_size == size or self.on_conflict in {"overwrite", "versioned"}:
                    digest = sha256_file(file_path, chunk_size=self.config.transfer.chunk_size_bytes)
                    if existing_size == size and self.config.transfer.compare_hash:
                        existing_hash = sha256_file(
                            destination, chunk_size=self.config.transfer.chunk_size_bytes
                        )
                decision = decide_conflict(
                    exists=True,
                    existing_size=existing_size,
                    existing_hash=existing_hash,
                    incoming_size=size,
                    incoming_hash=digest,
                    policy=self.on_conflict,
                    compare_hash=self.config.transfer.compare_hash,
                )
                if decision.action == "skip":
                    return self._copy_result(
                        file_path,
                        destination,
                        "skipped",
                        size,
                        digest,
                        source,
                        relative,
                        decision.verification,
                        started,
                    )
                if decision.action in {"fail", "conflict"}:
                    status = "failed" if decision.action == "fail" else "conflict"
                    return self._copy_result(
                        file_path,
                        destination,
                        status,
                        size,
                        digest,
                        source,
                        relative,
                        decision.verification,
                        started,
                        error="destination exists with different or unverified content",
                        error_code=decision.error_code,
                    )
                if decision.action == "version":
                    version_name = f"{destination.stem}.{digest[:16]}{destination.suffix}"
                    destination = destination.with_name(version_name)
                    if destination.exists():
                        version_hash = sha256_file(destination)
                        if version_hash == digest:
                            return self._copy_result(
                                file_path,
                                destination,
                                "skipped",
                                size,
                                digest,
                                source,
                                relative,
                                "verified",
                                started,
                            )
                        return self._copy_result(
                            file_path,
                            destination,
                            "failed",
                            size,
                            digest,
                            source,
                            relative,
                            "mismatch",
                            started,
                            error="versioned destination already exists with different content",
                            error_code="DESTINATION_CONFLICT",
                        )
            if file_path.suffix.lower() == ".zip":
                validate_zip_file(
                    file_path,
                    max_entries=self.config.transfer.max_archive_entries,
                    max_uncompressed_bytes=self.config.transfer.max_uncompressed_bytes,
                    max_compression_ratio=self.config.transfer.max_compression_ratio,
                )
            if self.dry_run:
                return self._copy_result(
                    file_path, destination, "dry_run", size, digest, source, relative, None, started
                )
            destination.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = destination.with_name(unique_temp_name(destination.name, self.run_id))
            shutil.copyfile(file_path, tmp_path)
            os.replace(tmp_path, destination)
            digest = digest or sha256_file(destination, chunk_size=self.config.transfer.chunk_size_bytes)
            log_event(
                LOGGER,
                logging.INFO,
                "fetch_filesystem_completed",
                source=str(file_path),
                destination=str(destination),
                size_bytes=size,
                sha256=digest,
                status="processed",
                duration_ms=_elapsed_ms(started),
                run_id=self.run_id,
            )
            return self._copy_result(
                file_path, destination, "processed", size, digest, source, relative, "verified", started
            )
        except IntegrityError as exc:
            return self._quarantine_local(file_path, source, relative, size, str(exc), started)
        except Exception as exc:
            return self._copy_result(
                file_path,
                destination,
                "failed",
                size,
                None,
                source,
                relative,
                None,
                started,
                error=str(exc),
                error_code=error_code_for(exc),
            )

    def _quarantine_local(
        self,
        file_path: Path,
        source: FilesystemSourceConfig,
        relative: str,
        size: int,
        reason: str,
        started: float,
    ) -> ItemResult:
        destination = (self.quarantine_dir or file_path.parent) / self.run_id / source.name / relative
        try:
            if not self.dry_run:
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(file_path, destination)
        except Exception as exc:
            return self._copy_result(
                file_path,
                None,
                "failed",
                size,
                None,
                source,
                relative,
                None,
                started,
                error=f"quarantine failed: {exc}; original reason: {reason}",
                error_code="INTEGRITY_ERROR",
            )
        return self._copy_result(
            file_path,
            destination,
            "quarantined",
            size,
            None,
            source,
            relative,
            None,
            started,
            error=reason,
            error_code="INTEGRITY_ERROR",
        )

    def _copy_result(
        self,
        file_path: Path,
        destination: Path | None,
        status: str,
        size: int,
        digest: str | None,
        source: FilesystemSourceConfig,
        relative: str,
        verification: str | None,
        started: float,
        *,
        error: str | None = None,
        error_code: str | None = None,
    ) -> ItemResult:
        dataset = source.dataset or source.name
        return ItemResult(
            source=str(file_path),
            destination=str(destination) if destination else None,
            status=status,  # type: ignore[arg-type]
            size_bytes=size,
            sha256=digest,
            duration_ms=_elapsed_ms(started),
            error=error,
            error_code=error_code,
            verification=verification,
            stage="fetch",
            run_id=self.run_id,
            source_name=source.name,
            dataset=dataset,
            relative_path=relative,
            file_id=f"{source.name}/{dataset}/{relative}",
        )

    def _list_files(self, root: Path, recursive: bool, roots: list[Path] | None) -> list[Path]:
        iterator = root.rglob("*") if recursive else root.glob("*")
        files: list[Path] = []
        for path in sorted(iterator):
            if not path.is_file() or is_temp_object(path.name):
                continue
            if path.is_symlink():
                validate_local_path(path, allowed_roots=roots or [root])
            files.append(path)
        return files


def _first_existing(*paths: Path) -> Path | None:
    for path in paths:
        if path.is_file():
            return path
    return None


def sources_from_cli(
    *,
    filesystem: list[str] | None = None,
    adls: list[str] | None = None,
    api_url: list[str] | None = None,
    api_output: list[str] | None = None,
) -> list[SourceConfig]:
    """Build ad-hoc sources from CLI flags. Names use the same identifier rules as YAML."""

    extras: list[SourceConfig] = []
    for index, path in enumerate(filesystem or [], start=1):
        extras.append(FilesystemSourceConfig(name=f"cli_filesystem_{index}", kind="filesystem", path=path))
    for index, prefix in enumerate(adls or [], start=1):
        extras.append(AdlsSourceConfig(name=f"cli_adls_{index}", kind="adls", prefix=prefix))
    urls = api_url or []
    outputs = api_output or []
    if urls and len(outputs) not in {0, len(urls)}:
        raise ConfigValidationError("pass one --api-output for each --api-url")
    for index, url in enumerate(urls, start=1):
        output_name = outputs[index - 1] if outputs else f"api_{index}.json"
        extras.append(ApiSourceConfig(name=f"cli_api_{index}", kind="api", url=url, output_name=output_name))
    return extras
