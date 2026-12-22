"""End-to-end landing pipeline: fetch from sources, organize, then upload."""

from __future__ import annotations

import logging
import time
import uuid
from pathlib import Path

from landing_zone.config import LandingConfig, SourceConfig, load_config
from landing_zone.downloader import AdlsDownloader
from landing_zone.errors import ConfigValidationError
from landing_zone.logging_setup import log_event
from landing_zone.models import ItemResult, SummaryReport
from landing_zone.organizer import FileOrganizer
from landing_zone.paths import validate_local_path
from landing_zone.sources import SourceExtractor
from landing_zone.store import ObjectStore
from landing_zone.uploader import AdlsUploader, _elapsed_ms

LOGGER = logging.getLogger("landing_zone")


def run_pipeline(
    config: LandingConfig,
    *,
    source_prefix: str | None = None,
    source_names: list[str] | None = None,
    extra_sources: list[SourceConfig] | None = None,
    domain: str | None = None,
    destination: str | None = None,
    dry_run: bool = False,
    fail_fast: bool = False,
    on_conflict: str | None = None,
    max_workers: int | None = None,
    run_id: str | None = None,
    store: ObjectStore | None = None,
) -> SummaryReport:
    """Fetch source data, classify it, and land files under the dataset layout."""

    started = time.perf_counter()
    run_id = run_id or uuid.uuid4().hex
    domain_name = domain or config.paths.domain
    conflict = on_conflict or config.transfer.on_conflict
    staging, organized, resume_dir, quarantine_dir = _run_directories(config, run_id, dry_run=dry_run)
    datasets = {source.name: source.dataset or source.name for source in config.sources}

    if source_prefix and not extra_sources and not config.sources:
        fetch_report = _download_adls_prefix(
            config,
            source_prefix=source_prefix,
            staging=staging,
            dry_run=dry_run,
            fail_fast=fail_fast,
            on_conflict=conflict,
            max_workers=max_workers,
            run_id=run_id,
        )
    else:
        extras = list(extra_sources or [])
        if source_prefix:
            from landing_zone.config import AdlsSourceConfig

            extras.append(AdlsSourceConfig(name="cli_adls_source", kind="adls", prefix=source_prefix))
            datasets["cli_adls_source"] = "cli_adls_source"
        fetch_report = SourceExtractor(
            config,
            dry_run=dry_run,
            fail_fast=fail_fast,
            on_conflict=conflict,  # type: ignore[arg-type]
            max_workers=max_workers,
            run_id=run_id,
            resume_dir=resume_dir,
            quarantine_dir=quarantine_dir,
        ).fetch(staging, source_names=source_names, extra_sources=extras or None)

    if fail_fast and (fetch_report.failed or fetch_report.conflicts):
        return _finish(fetch_report, "run", run_id, started, fetch_report, None, None)

    planned = None
    if dry_run:
        planned = [
            Path(item.destination)
            for item in fetch_report.items
            if item.destination and item.status == "dry_run"
        ]
    organizer = FileOrganizer(
        staging,
        organized,
        domain=domain_name,
        recursive=True,
        on_conflict=conflict,  # type: ignore[arg-type]
        dry_run=dry_run,
        fail_fast=fail_fast,
        compare_hash=config.transfer.compare_hash,
        datasets=datasets,
        run_id=run_id,
        quarantine_directory=quarantine_dir,
        max_archive_entries=config.transfer.max_archive_entries,
        max_uncompressed_bytes=config.transfer.max_uncompressed_bytes,
        max_compression_ratio=config.transfer.max_compression_ratio,
        max_archive_bytes=config.transfer.max_archive_bytes,
        manifest_directory=organized.parent,
    )
    organize_report = organizer.organize(planned_sources=planned)
    if fail_fast and (organize_report.failed or organize_report.conflicts):
        return _finish(organize_report, "run", run_id, started, fetch_report, organize_report, None)

    default_destination = config.unity_catalog.volume_root or config.paths.landing_prefix
    landing_destination = destination_with_domain(destination or default_destination, domain_name)
    if dry_run:
        upload_report = _plan_upload(organize_report, landing_destination, domain_name, run_id)
    else:
        uploader = AdlsUploader(
            config,
            destination=landing_destination,
            dry_run=False,
            fail_fast=fail_fast,
            on_conflict=conflict,  # type: ignore[arg-type]
            max_workers=max_workers,
            run_id=run_id,
            store=store,
        )
        upload_source = organized / domain_name
        if not upload_source.exists():
            upload_report = SummaryReport(command="upload", run_id=run_id)
        else:
            upload_report = uploader.upload(upload_source)
        _publish_quarantine(
            config, quarantine_dir, run_id, upload_report, fail_fast, conflict, max_workers, store=store
        )

    return _finish(
        SummaryReport(command="run", run_id=run_id),
        "run",
        run_id,
        started,
        fetch_report,
        organize_report,
        upload_report,
    )


def run_from_yaml(config_path: str, *, dry_run: bool = False, fail_fast: bool = True) -> SummaryReport:
    """Load YAML and run fetch, organize, and upload. Used by the Databricks notebook."""

    config = load_config(config_path)
    if not config.sources:
        raise ConfigValidationError("add at least one source in the YAML config file")
    return run_pipeline(config, dry_run=dry_run, fail_fast=fail_fast)


def destination_with_domain(destination: str, domain: str) -> str:
    """Append ``domain`` unless the destination already ends with that folder."""

    trimmed = destination.rstrip("/")
    if trimmed == domain or trimmed.endswith("/" + domain):
        return trimmed
    return f"{trimmed}/{domain}"


def _run_directories(
    config: LandingConfig,
    run_id: str,
    *,
    dry_run: bool,
) -> tuple[Path, Path, Path, Path]:
    roots = [Path(root) for root in config.allowed_local_roots] or None
    staging_root = validate_local_path(config.paths.local_staging, allowed_roots=roots)
    organized_root = validate_local_path(config.paths.local_organized, allowed_roots=roots)
    resume = Path(config.paths.local_resume) if config.paths.local_resume else staging_root.parent / "resume"
    quarantine = (
        Path(config.paths.local_quarantine)
        if config.paths.local_quarantine
        else staging_root.parent / "quarantine"
    )
    resume = validate_local_path(resume, allowed_roots=roots)
    quarantine = validate_local_path(quarantine, allowed_roots=roots)
    if not dry_run:
        resume.mkdir(parents=True, exist_ok=True)
        quarantine.mkdir(parents=True, exist_ok=True)
    return staging_root / run_id, organized_root / run_id, resume, quarantine


def _plan_upload(
    organize_report: SummaryReport, landing_destination: str, domain: str, run_id: str
) -> SummaryReport:
    report = SummaryReport(command="upload", run_id=run_id)
    marker = f"/{domain}/"
    for item in organize_report.items:
        if item.status != "dry_run" or not item.destination:
            continue
        relative = (
            item.destination.split(marker, 1)[-1]
            if marker in item.destination
            else Path(item.destination).name
        )
        report.add(
            ItemResult(
                source=item.destination,
                destination=f"{landing_destination.rstrip('/')}/{relative}",
                status="dry_run",
                size_bytes=item.size_bytes,
                sha256=item.sha256,
                format=item.format,
                stage="upload",
                run_id=run_id,
                source_name=item.source_name,
                dataset=item.dataset,
                relative_path=item.relative_path,
                file_id=item.file_id,
            )
        )
    return report


def _publish_quarantine(
    config: LandingConfig,
    quarantine_dir: Path,
    run_id: str,
    upload_report: SummaryReport,
    fail_fast: bool,
    conflict: str,
    max_workers: int | None,
    store: ObjectStore | None = None,
) -> None:
    run_dir = quarantine_dir / run_id
    if not run_dir.is_dir():
        return
    destination = config.paths.quarantine_prefix
    try:
        uploader = AdlsUploader(
            config,
            destination=destination,
            fail_fast=fail_fast,
            on_conflict=conflict,  # type: ignore[arg-type]
            max_workers=max_workers,
            run_id=run_id,
            skip_work_paths=False,
            store=store,
        )
        quarantine_report = uploader.upload(run_dir)
    except Exception as exc:
        upload_report.add(
            ItemResult(
                source=str(run_dir),
                destination=destination,
                status="failed",
                error=f"quarantine publication failed: {exc}",
                error_code="TRANSFER_ERROR",
                stage="quarantine",
                run_id=run_id,
            )
        )
        return
    for item in quarantine_report.items:
        item.stage = "quarantine"
        if item.status == "processed":
            item.status = "quarantined"
        upload_report.add(item)


def _finish(
    seed: SummaryReport,
    command: str,
    run_id: str,
    started: float,
    fetch_report: SummaryReport,
    organize_report: SummaryReport | None,
    upload_report: SummaryReport | None,
) -> SummaryReport:
    combined = SummaryReport(command=command, run_id=run_id)
    stages = {"fetch": fetch_report}
    if organize_report is not None:
        stages["organize"] = organize_report
    if upload_report is not None:
        stages["upload"] = upload_report
    landed: dict[str, int] = {}
    for name, report in stages.items():
        for item in report.items:
            item.stage = item.stage or name
            item.run_id = item.run_id or run_id
            combined.add(item)
            if name == "upload" and item.status == "processed" and item.file_id:
                landed[item.file_id] = item.size_bytes
    combined.metrics = {
        "stages": {
            name: {
                "processed": report.processed,
                "skipped": report.skipped,
                "failed": report.failed,
                "quarantined": report.quarantined,
                "conflicts": report.conflicts,
                "dry_run": report.dry_run,
                "bytes": report.total_bytes,
            }
            for name, report in stages.items()
        },
        "distinct_landed_files": len(landed),
        "distinct_landed_bytes": sum(landed.values()),
    }
    combined.duration_ms = _elapsed_ms(started)
    if seed.command != "run":
        combined.command = command
    log_event(
        LOGGER,
        logging.INFO,
        "pipeline_finished",
        status=combined.outcome,
        duration_ms=combined.duration_ms,
        size_bytes=combined.total_bytes,
        run_id=run_id,
    )
    return combined


def _download_adls_prefix(
    config: LandingConfig,
    *,
    source_prefix: str,
    staging: Path,
    dry_run: bool,
    fail_fast: bool,
    on_conflict: str,
    max_workers: int | None,
    run_id: str,
) -> SummaryReport:
    downloader = AdlsDownloader(
        config,
        source=source_prefix,
        dry_run=dry_run,
        fail_fast=fail_fast,
        on_conflict=on_conflict,  # type: ignore[arg-type]
        max_workers=max_workers,
        run_id=run_id,
    )
    return downloader.download([source_prefix], staging)
