"""Download files from ADLS Gen2 or a Unity Catalog Volume into a local staging area."""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path

from landing_zone.adls_client import AdlsClient
from landing_zone.config import LandingConfig
from landing_zone.conflict import decide_conflict
from landing_zone.errors import IntegrityError, PathValidationError, error_code_for
from landing_zone.execution import map_bounded
from landing_zone.integrity import sha256_file
from landing_zone.logging_setup import log_event
from landing_zone.models import ConflictPolicy, ItemResult, ObjectStat, SummaryReport
from landing_zone.paths import authorize_remote_path, is_temp_object, unique_temp_name, validate_local_path
from landing_zone.store import ObjectStore, resolve_store
from landing_zone.uploader import _elapsed_ms, _versioned_name

LOGGER = logging.getLogger("landing_zone")


class AdlsDownloader:
    """Paginated, idempotent downloader with integrity checks."""

    def __init__(
        self,
        config: LandingConfig,
        *,
        store: ObjectStore | None = None,
        client: AdlsClient | None = None,
        source: str | None = None,
        on_conflict: ConflictPolicy | None = None,
        recursive: bool | None = None,
        preserve_structure: bool | None = None,
        max_workers: int | None = None,
        dry_run: bool = False,
        fail_fast: bool = False,
        run_id: str | None = None,
    ) -> None:
        self.config = config
        if store is None:
            self.store, self.prefix = resolve_store(config, source, client=client)
        else:
            self.store = store
            self.prefix = (source or config.storage.base_prefix).lstrip("/")
        self.on_conflict = on_conflict or config.transfer.on_conflict
        self.recursive = config.transfer.recursive if recursive is None else recursive
        self.preserve_structure = (
            config.transfer.preserve_structure if preserve_structure is None else preserve_structure
        )
        self.max_workers = max_workers or config.transfer.max_workers
        self.dry_run = dry_run
        self.fail_fast = fail_fast
        self.compare_hash = config.transfer.compare_hash
        self.run_id = run_id or "local"

    def list_remote(self, remote_path: str) -> list[ObjectStat]:
        """List a single file or every file under a prefix without hashing contents."""

        authorized = authorize_remote_path(remote_path, self.config.allowed_prefixes)
        stat = self.store.stat(authorized)
        if stat is not None:
            return [stat]
        files: list[ObjectStat] = []
        for item in self.store.list_files(authorized, recursive=self.recursive):
            if is_temp_object(item.path):
                continue
            files.append(item)
        return files

    def local_path_for(self, local_dir: Path, remote: ObjectStat, prefix: str) -> Path:
        """Map a remote object to a local destination path."""

        if self.preserve_structure:
            relative = remote.path
            normalized_prefix = prefix.strip("/")
            if normalized_prefix and (
                relative == normalized_prefix or relative.startswith(normalized_prefix + "/")
            ):
                relative = relative[len(normalized_prefix) :].lstrip("/")
            if not relative:
                relative = Path(remote.path).name
            destination = local_dir / relative
        else:
            destination = local_dir / Path(remote.path).name
        resolved = destination.resolve()
        try:
            resolved.relative_to(local_dir.resolve())
        except ValueError as exc:
            raise PathValidationError("download destination escapes the local directory") from exc
        if destination.exists() and destination.is_dir():
            raise PathValidationError("download destination is a directory")
        return destination

    def download(self, remote_paths: list[str], local_dir: str | Path) -> SummaryReport:
        """Download one or more remote files or prefixes into ``local_dir``."""

        started = time.perf_counter()
        destination_root = validate_local_path(local_dir)
        if not self.dry_run:
            destination_root.mkdir(parents=True, exist_ok=True)
        report = SummaryReport(command="download", run_id=self.run_id)
        objects: list[tuple[str, ObjectStat]] = []
        for remote_path in remote_paths:
            listed = self.list_remote(remote_path)
            if not listed:
                report.add(
                    ItemResult(
                        source=remote_path,
                        destination=str(destination_root),
                        status="failed",
                        error="no objects found",
                        error_code="VALIDATION_ERROR",
                        stage="download",
                        run_id=self.run_id,
                    )
                )
                if self.fail_fast:
                    report.duration_ms = _elapsed_ms(started)
                    return report
                continue
            for item in listed:
                objects.append((remote_path, item))

        def _run(pair: tuple[str, ObjectStat]) -> ItemResult:
            prefix, remote = pair
            return self._download_one(remote, destination_root, prefix)

        for item in map_bounded(
            _run,
            objects,
            self.max_workers,
            self.fail_fast,
            on_cancelled=lambda pair: ItemResult(
                source=pair[1].path,
                destination=None,
                status="cancelled",
                stage="download",
                run_id=self.run_id,
            ),
            on_unprocessed=lambda pair: ItemResult(
                source=pair[1].path,
                destination=None,
                status="unprocessed",
                stage="download",
                run_id=self.run_id,
            ),
            on_error=lambda pair, exc: ItemResult(
                source=pair[1].path,
                destination=None,
                status="failed",
                error=str(exc),
                error_code=error_code_for(exc),
                stage="download",
                run_id=self.run_id,
            ),
        ):
            report.add(item)
        report.duration_ms = _elapsed_ms(started)
        log_event(
            LOGGER,
            logging.INFO,
            "download_finished",
            destination=str(destination_root),
            status=report.outcome,
            duration_ms=report.duration_ms,
            size_bytes=report.total_bytes,
            run_id=self.run_id,
        )
        return report

    def _download_one(self, remote: ObjectStat, local_dir: Path, prefix: str) -> ItemResult:
        started = time.perf_counter()
        try:
            local_path = self.local_path_for(local_dir, remote, prefix)
            remote = self._with_hash(remote)
            local_hash = None
            if local_path.is_file() and self.compare_hash and local_path.stat().st_size == remote.size_bytes:
                local_hash = sha256_file(local_path, chunk_size=self.config.transfer.chunk_size_bytes)
            decision = decide_conflict(
                exists=local_path.exists(),
                existing_size=local_path.stat().st_size if local_path.is_file() else None,
                existing_hash=local_hash,
                incoming_size=remote.size_bytes,
                incoming_hash=remote.sha256,
                policy=self.on_conflict,
                compare_hash=self.compare_hash,
            )
            target = local_path
            if decision.action == "version":
                digest_for_name = remote.sha256
                if not digest_for_name:
                    digest_for_name = self._download_hash(remote)
                target = local_path.with_name(Path(_versioned_name(local_path.name, digest_for_name)).name)
                if target.is_file():
                    version_hash = sha256_file(target, chunk_size=self.config.transfer.chunk_size_bytes)
                    if version_hash == digest_for_name:
                        return self._result(
                            remote,
                            target,
                            "skipped",
                            started,
                            digest=digest_for_name,
                            verification="verified",
                        )
                    return self._result(
                        remote,
                        target,
                        "failed",
                        started,
                        digest=digest_for_name,
                        verification="mismatch",
                        error="versioned destination already exists with different content",
                        error_code="DESTINATION_CONFLICT",
                    )
            if decision.action == "skip":
                return self._result(remote, target, "skipped", started, verification=decision.verification)
            if decision.action in {"fail", "conflict"}:
                status = "failed" if decision.action == "fail" else "conflict"
                return self._result(
                    remote,
                    target,
                    status,
                    started,
                    verification=decision.verification,
                    error="destination exists with different or unverified content",
                    error_code=decision.error_code,
                )
            if self.dry_run:
                return self._result(remote, target, "dry_run", started, verification=decision.verification)
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = target.with_name(unique_temp_name(target.name, self.run_id))
            try:
                self.store.download_file(remote.path, tmp_path)
                digest = sha256_file(tmp_path, chunk_size=self.config.transfer.chunk_size_bytes)
                size = tmp_path.stat().st_size
                if size != remote.size_bytes:
                    raise IntegrityError("downloaded size does not match remote size")
                if self.compare_hash and remote.sha256 and digest != remote.sha256:
                    raise IntegrityError("downloaded SHA-256 does not match remote metadata")
                if target.exists() and decision.action != "overwrite":
                    raise PathValidationError("destination exists and overwrite is disabled")
                os.replace(tmp_path, target)
            except Exception:
                if tmp_path.exists():
                    tmp_path.unlink()
                raise
            return self._result(
                remote, target, "processed", started, digest=digest, size=size, verification="verified"
            )
        except Exception as exc:
            log_event(
                LOGGER,
                logging.ERROR,
                "download_failed",
                source=remote.path,
                status="failed",
                error=str(exc),
                duration_ms=_elapsed_ms(started),
                run_id=self.run_id,
            )
            return ItemResult(
                source=remote.path,
                destination=None,
                status="failed",
                size_bytes=remote.size_bytes,
                sha256=remote.sha256,
                duration_ms=_elapsed_ms(started),
                error=str(exc),
                error_code=error_code_for(exc),
                stage="download",
                run_id=self.run_id,
            )

    def _download_hash(self, remote: ObjectStat) -> str:
        hasher = getattr(self.store, "content_sha256", None)
        if hasher is not None:
            digest = hasher(remote.path)
            if digest:
                return digest
        raise IntegrityError("versioned download requires a trustworthy content hash")

    def _with_hash(self, remote: ObjectStat) -> ObjectStat:
        if not self.compare_hash or remote.sha256:
            return remote
        hasher = getattr(self.store, "content_sha256", None)
        if hasher is None:
            return remote
        digest = hasher(remote.path)
        return ObjectStat(path=remote.path, size_bytes=remote.size_bytes, sha256=digest, etag=remote.etag)

    def _result(
        self,
        remote: ObjectStat,
        target: Path,
        status: str,
        started: float,
        *,
        digest: str | None = None,
        size: int | None = None,
        verification: str | None = None,
        error: str | None = None,
        error_code: str | None = None,
    ) -> ItemResult:
        return ItemResult(
            source=remote.path,
            destination=str(target),
            status=status,  # type: ignore[arg-type]
            size_bytes=remote.size_bytes if size is None else size,
            sha256=digest or remote.sha256,
            duration_ms=_elapsed_ms(started),
            error=error,
            error_code=error_code,
            verification=verification,
            stage="download",
            run_id=self.run_id,
        )
