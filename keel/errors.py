"""Exception hierarchy and process exit codes.

Exit codes are chosen to interoperate with existing supervisors: 3 for a worker
that failed to boot and 4 for an application that failed to load are the de-facto
convention established by Gunicorn and adopted by Uvicorn.
"""

from __future__ import annotations

import enum


class ExitCode(enum.IntEnum):
    OK = 0
    FATAL = 1
    CONFIG = 2
    WORKER_BOOT = 3
    APP_LOAD = 4
    BIND = 5
    DRAIN_TIMEOUT = 6
    MAX_REQUESTS = 7  # Reserved for planned worker recycling.
    MASTER_LOST = 8
    #: A worker gave up on itself: WSGI threads could not be reclaimed. The
    #: master treats it as an unexpected exit and spawns a replacement.
    WSGI_STUCK = 9


class KeelError(Exception):
    """Base class for all Keel errors."""

    exit_code: int = ExitCode.FATAL


class ConfigError(KeelError):
    exit_code = ExitCode.CONFIG


class ConfigParseError(ConfigError):
    pass


class ConfigValidationError(ConfigError):
    pass


class AppLoadError(KeelError):
    """The application object could not be imported or constructed."""

    exit_code = ExitCode.APP_LOAD


class AppStartupError(KeelError):
    """``lifespan.startup`` reported failure."""

    exit_code = ExitCode.WORKER_BOOT


class BindError(KeelError):
    exit_code = ExitCode.BIND


class ClientDisconnected(KeelError):
    """The peer went away; not a server fault."""


class RequestBodyError(KeelError):
    """Request parsing failed while the application was consuming the body."""

    def __init__(self, message: str, status: int = 400) -> None:
        super().__init__(message)
        self.status = status


class RequestBodyTimeout(RequestBodyError):
    """The upload stalled between body chunks."""

    def __init__(self, message: str) -> None:
        super().__init__(message, 408)


class ProtocolViolation(KeelError):
    """The peer sent something we refuse to interpret."""

    def __init__(self, kind: str, message: str, *, status: int = 400) -> None:
        super().__init__(f"{kind}: {message}")
        self.kind = kind
        self.status = status


class AppProtocolError(KeelError):
    """The application violated the ASGI protocol."""
