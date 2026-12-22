"""Typed errors and process exit codes for the landing-zone CLI."""

from __future__ import annotations

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_CONFIG = 2

DESTINATION_CONFLICT = "DESTINATION_CONFLICT"
INTEGRITY_ERROR = "INTEGRITY_ERROR"
NETWORK_ERROR = "NETWORK_ERROR"
AUTHORIZATION_ERROR = "AUTHORIZATION_ERROR"
TRANSFER_ERROR = "TRANSFER_ERROR"
VALIDATION_ERROR = "VALIDATION_ERROR"


class LandingZoneError(Exception):
    """Base error for landing-zone operations."""

    exit_code = EXIT_FAILURE
    code = TRANSFER_ERROR


class ConfigValidationError(LandingZoneError):
    """Configuration, path, or argument validation failed."""

    exit_code = EXIT_CONFIG
    code = VALIDATION_ERROR


class PathValidationError(ConfigValidationError):
    """A local, Volume, or ADLS path failed security validation."""


class ConflictError(LandingZoneError):
    """A destination already exists and the conflict policy forbids replacement."""

    code = DESTINATION_CONFLICT


class IntegrityError(LandingZoneError):
    """Downloaded or uploaded bytes failed size, checksum, or archive validation."""

    code = INTEGRITY_ERROR


class TransferError(LandingZoneError):
    """An upload or download failed after retries."""

    code = TRANSFER_ERROR


class NetworkError(TransferError):
    """A transient or remote HTTP/storage failure."""

    code = NETWORK_ERROR


class AuthorizationError(LandingZoneError):
    """A path or URL is outside the configured authorization rules."""

    code = AUTHORIZATION_ERROR


def error_code_for(exc: BaseException) -> str:
    """Return the operational error code for an exception."""

    code = getattr(exc, "code", None)
    if isinstance(code, str) and code.isupper():
        return code
    if isinstance(exc, ConflictError):
        return DESTINATION_CONFLICT
    if isinstance(exc, IntegrityError):
        return INTEGRITY_ERROR
    if isinstance(exc, AuthorizationError):
        return AUTHORIZATION_ERROR
    if isinstance(exc, (ConfigValidationError, PathValidationError)):
        return VALIDATION_ERROR
    if isinstance(exc, NetworkError):
        return NETWORK_ERROR
    if isinstance(exc, TransferError):
        return TRANSFER_ERROR
    return TRANSFER_ERROR
