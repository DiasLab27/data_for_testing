"""Shared conflict-policy decisions for fetch, organize, download, and upload."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from landing_zone.errors import DESTINATION_CONFLICT
from landing_zone.models import ConflictPolicy

Action = Literal["write", "skip", "fail", "conflict", "overwrite", "version"]
Verification = Literal["verified", "unverified", "mismatch", "absent"]


@dataclass(frozen=True)
class Decision:
    """What a stage should do with one existing destination."""

    action: Action
    verification: Verification
    error_code: str | None = None

    @property
    def terminal(self) -> bool:
        return self.action in {"fail", "conflict"}


def decide_conflict(
    *,
    exists: bool,
    existing_size: int | None,
    existing_hash: str | None,
    incoming_size: int,
    incoming_hash: str | None,
    policy: ConflictPolicy,
    compare_hash: bool,
) -> Decision:
    """Apply one conflict policy.

    ``compare_hash=True`` never treats a missing checksum as proof of equality.
    ``compare_hash=False`` may skip on size alone and reports that comparison as
    unverified. It is not a cryptographic match.
    """

    if not exists:
        return Decision("write", "absent")
    size_equal = existing_size == incoming_size
    if compare_hash:
        if size_equal and existing_hash and incoming_hash and existing_hash == incoming_hash:
            return Decision("skip", "verified")
        if size_equal and (not existing_hash or not incoming_hash):
            return _different(policy, "unverified")
        return _different(policy, "mismatch")
    if size_equal:
        return Decision("skip", "unverified")
    return _different(policy, "mismatch")


def _different(policy: ConflictPolicy, verification: Verification) -> Decision:
    if policy == "overwrite":
        return Decision("overwrite", verification)
    if policy == "versioned":
        return Decision("version", verification)
    if policy == "fail":
        return Decision("fail", verification, DESTINATION_CONFLICT)
    return Decision("conflict", verification, DESTINATION_CONFLICT)
