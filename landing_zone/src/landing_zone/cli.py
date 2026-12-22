"""Unified command-line entry point for landing-zone operations."""

from __future__ import annotations

import argparse
import json
import logging
import sys
from typing import Any

from landing_zone.config import LandingConfig, default_config_from_env, load_config
from landing_zone.downloader import AdlsDownloader
from landing_zone.errors import (
    EXIT_CONFIG,
    EXIT_FAILURE,
    ConfigValidationError,
    LandingZoneError,
)
from landing_zone.logging_setup import configure_logging, log_event
from landing_zone.models import ItemResult, SummaryReport
from landing_zone.organizer import FileOrganizer
from landing_zone.pipeline import run_pipeline
from landing_zone.sources import SourceExtractor, sources_from_cli
from landing_zone.uploader import AdlsUploader

LOGGER = logging.getLogger("landing_zone")


def build_parser() -> argparse.ArgumentParser:
    """Create the landing-zone argument parser."""

    parser = argparse.ArgumentParser(
        prog="landing-zone",
        description="Fetch from filesystems, ADLS, or APIs, then organize and land for Auto Loader.",
    )
    parser.add_argument("--config", help="Path to landing_config YAML")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--dry-run", action="store_true", help="Plan actions without writing files")
    parser.add_argument("--fail-fast", action="store_true", help="Stop at the first failure")
    parser.add_argument("--max-workers", type=int, help="Override transfer concurrency")
    parser.add_argument(
        "--on-conflict",
        choices=["skip", "fail", "overwrite", "versioned"],
        help="Conflict policy when a destination object already exists",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    fetch = sub.add_parser("fetch", help="Extract files from filesystem, ADLS, or HTTP API sources")
    fetch.add_argument("--local-dir", help="Staging directory; defaults to paths.local_staging")
    fetch.add_argument("--source-name", action="append", help="Configured source name; repeatable")
    fetch.add_argument("--filesystem", action="append", help="Filesystem or Volume source path; repeatable")
    fetch.add_argument("--adls", action="append", help="ADLS prefix to download; repeatable")
    fetch.add_argument("--api-url", action="append", help="HTTP(S) API or file URL; repeatable")
    fetch.add_argument("--api-output", action="append", help="Output file name for each --api-url")

    download = sub.add_parser("download", help="Download files from ADLS Gen2 or a UC Volume")
    download.add_argument(
        "--source",
        action="append",
        required=True,
        help="Remote file or prefix; repeatable",
    )
    download.add_argument("--local-dir", required=True, help="Local staging directory")
    download.add_argument("--no-recursive", action="store_true")
    download.add_argument("--flat", action="store_true", help="Do not preserve remote folder structure")

    organize = sub.add_parser("organize", help="Group local files by format for Auto Loader")
    organize.add_argument("--source", required=True, help="Local source directory")
    organize.add_argument("--dest", required=True, help="Local organized output directory")
    organize.add_argument("--domain", default=None, help="Business domain folder name")
    organize.add_argument("--move", action="store_true", help="Move files instead of copying")
    organize.add_argument("--no-recursive", action="store_true")
    organize.add_argument("--no-organize-others", action="store_true")

    upload = sub.add_parser("upload", help="Upload organized files to ADLS Gen2 or a UC Volume")
    upload.add_argument("--source", required=True, help="Local file or directory")
    upload.add_argument("--destination", help="abfss:// URI, /Volumes path, or remote prefix")
    upload.add_argument("--no-recursive", action="store_true")
    upload.add_argument("--no-atomic", action="store_true", help="Disable temp-name upload and rename")

    run = sub.add_parser("run", help="Fetch sources, organize, and upload in one job")
    run.add_argument("--source", help="ADLS source prefix; optional when YAML sources are set")
    run.add_argument("--source-name", action="append", help="Configured source name; repeatable")
    run.add_argument("--filesystem", action="append", help="Filesystem or Volume source path; repeatable")
    run.add_argument("--adls", action="append", help="ADLS prefix to download; repeatable")
    run.add_argument("--api-url", action="append", help="HTTP(S) API or file URL; repeatable")
    run.add_argument("--api-output", action="append", help="Output file name for each --api-url")
    run.add_argument("--domain", default=None)
    run.add_argument("--destination", help="Landing prefix, abfss:// URI, or /Volumes path")

    listing = sub.add_parser("list", help="List remote files under a prefix")
    listing.add_argument("--source", required=True, help="Remote prefix or file")

    return parser


def _load(args: argparse.Namespace) -> LandingConfig:
    overrides: dict[str, Any] = {}
    transfer: dict[str, Any] = {}
    if args.max_workers is not None:
        transfer["max_workers"] = args.max_workers
    if args.on_conflict is not None:
        transfer["on_conflict"] = args.on_conflict
    if getattr(args, "no_recursive", False):
        transfer["recursive"] = False
    if getattr(args, "flat", False):
        transfer["preserve_structure"] = False
    if getattr(args, "no_atomic", False):
        transfer["atomic_upload"] = False
    if transfer:
        overrides["transfer"] = transfer
    if args.config:
        return load_config(args.config, overrides=overrides or None)
    if args.command in {"organize", "fetch"}:
        # Local organize/fetch can run without a live ADLS account.
        overrides.setdefault(
            "storage",
            {"account_url": "https://localdev.dfs.core.windows.net", "filesystem": "landing"},
        )
        return load_config(None, overrides=overrides)
    return default_config_from_env() if not overrides else load_config(None, overrides=overrides)


def _emit_summary(report: SummaryReport) -> None:
    sys.stdout.write(json.dumps(report.to_dict(), indent=2, sort_keys=True) + "\n")


def dispatch(args: argparse.Namespace) -> int:
    """Run the selected command and return a process exit code."""

    configure_logging(args.log_level)
    try:
        config = _load(args)
    except ConfigValidationError as exc:
        configure_logging(args.log_level)
        log_event(LOGGER, logging.ERROR, "config_invalid", status="failed", error=str(exc))
        return EXIT_CONFIG

    try:
        if args.command == "fetch":
            extras = sources_from_cli(
                filesystem=args.filesystem,
                adls=args.adls,
                api_url=args.api_url,
                api_output=args.api_output,
            )
            report = SourceExtractor(
                config,
                dry_run=args.dry_run,
                fail_fast=args.fail_fast,
                on_conflict=args.on_conflict,
                max_workers=args.max_workers,
            ).fetch(
                args.local_dir or config.paths.local_staging,
                source_names=args.source_name,
                extra_sources=extras or None,
            )
        elif args.command == "download":
            report = AdlsDownloader(
                config,
                dry_run=args.dry_run,
                fail_fast=args.fail_fast,
                on_conflict=args.on_conflict,
                max_workers=args.max_workers,
                recursive=not args.no_recursive,
                preserve_structure=not args.flat,
            ).download(args.source, args.local_dir)
        elif args.command == "organize":
            report = FileOrganizer(
                args.source,
                args.dest,
                domain=args.domain or config.paths.domain,
                move_files=args.move,
                recursive=not args.no_recursive,
                organize_others=not args.no_organize_others,
                on_conflict=args.on_conflict or config.transfer.on_conflict,
                dry_run=args.dry_run,
                fail_fast=args.fail_fast,
                compare_hash=config.transfer.compare_hash,
            ).organize()
        elif args.command == "upload":
            report = AdlsUploader(
                config,
                destination=args.destination,
                dry_run=args.dry_run,
                fail_fast=args.fail_fast,
                on_conflict=args.on_conflict,
                atomic=not args.no_atomic,
                recursive=not args.no_recursive,
                max_workers=args.max_workers,
            ).upload(args.source)
        elif args.command == "run":
            extras = sources_from_cli(
                filesystem=args.filesystem,
                adls=args.adls,
                api_url=args.api_url,
                api_output=args.api_output,
            )
            report = run_pipeline(
                config,
                source_prefix=args.source,
                source_names=args.source_name,
                extra_sources=extras or None,
                domain=args.domain,
                destination=args.destination,
                dry_run=args.dry_run,
                fail_fast=args.fail_fast,
                on_conflict=args.on_conflict,
                max_workers=args.max_workers,
            )
        elif args.command == "list":
            downloader = AdlsDownloader(config)
            files = downloader.list_remote(args.source)
            report = SummaryReport(command="list")
            for item in files:
                report.add(
                    ItemResult(
                        source=item.path,
                        destination=None,
                        status="skipped",
                        size_bytes=item.size_bytes,
                        sha256=item.sha256,
                    )
                )
        else:
            raise ConfigValidationError(f"unknown command: {args.command}")
    except ConfigValidationError as exc:
        log_event(LOGGER, logging.ERROR, "validation_failed", status="failed", error=str(exc))
        return EXIT_CONFIG
    except LandingZoneError as exc:
        log_event(LOGGER, logging.ERROR, "command_failed", status="failed", error=str(exc))
        return exc.exit_code
    except Exception as exc:
        log_event(LOGGER, logging.ERROR, "command_failed", status="failed", error=str(exc))
        return EXIT_FAILURE

    _emit_summary(report)
    return report.exit_code


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""

    parser = build_parser()
    args = parser.parse_args(argv)
    return dispatch(args)


if __name__ == "__main__":
    sys.exit(main())
