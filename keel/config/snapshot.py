"""Configuration model.

``Config`` is an immutable snapshot. Runtime code never mutates it; a reload
builds a new instance. Keeping that invariant from day one is what makes
hot reload tractable later.
"""

from __future__ import annotations

import os

import dataclasses
import hashlib
import json
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from keel._version import VERSION


#: Protocols keel can actually serve over TLS. Advertising more than this
#: (h2, for instance) invites a client to negotiate something we cannot speak.
SUPPORTED_ALPN = frozenset({"http/1.1"})
#: Versions a server may be configured with. 1.0/1.1 are deprecated and are
#: rejected rather than warned about: there is no good reason to enable them.
ALLOWED_TLS_VERSIONS = frozenset({"TLSv1.2", "TLSv1.3"})


@dataclass(frozen=True, slots=True)
class Config:
    # ---- binding -------------------------------------------------------
    host: str = "127.0.0.1"
    port: int = 8000
    uds: str | None = None
    fd: int | None = None
    backlog: int = 2048
    reuse_port: bool = False

    # ---- process -------------------------------------------------------
    workers: int = 1
    threads: int = 8
    preload: bool = False
    #: ``server:`` response header. Derived from the package version so the
    #: advertisement cannot disagree with ``keel --version``. Empty disables it.
    server_header: str = f"keel/{VERSION}"

    # ---- supervision (Master side) --------------------------------------
    heartbeat_interval: float = 2.0
    #: 0 derives ``max(3 * heartbeat_interval, 10)`` at use time.
    heartbeat_timeout: float = 0.0
    boot_timeout: float = 30.0
    probe_grace: float = 1.0
    drain_grace: float = 10.0
    restart_base: float = 0.5
    restart_cap: float = 30.0
    flap_window: float = 60.0
    flap_threshold: int = 5
    master_tick: float = 0.2
    #: Floor on healthy workers during a rolling replacement.
    min_healthy_ratio: float = 0.5

    # ---- TLS -------------------------------------------------------------
    #: Server certificate and its key. Both or neither; empty disables TLS.
    tls_certfile: str = ""
    tls_keyfile: str = ""
    #: OpenSSL cipher list for TLS 1.2 and below (TLS 1.3 suites are not
    #: configurable through Python's ssl module).
    tls_ciphers: str = ""
    #: Minimum acceptable protocol version. 1.0/1.1 are rejected outright.
    tls_min_version: str = "TLSv1.2"
    #: ALPN protocols to advertise. Only http/1.1 is implemented.
    tls_alpn: tuple[str, ...] = ("http/1.1",)
    #: Client-certificate verification: "" disables it, otherwise a CA file.
    tls_client_ca: str = ""
    #: "none" | "optional" | "required" (mutual TLS needs "required").
    tls_client_auth: str = "none"
    #: How long a TLS handshake may take before the connection is dropped.
    tls_handshake_timeout: float = 10.0
    #: Extra certificates selected by SNI: [{"host": ..., "certfile": ..., "keyfile": ...}]
    tls_sni: tuple[dict[str, Any], ...] = ()

    # ---- reload ----------------------------------------------------
    #: How often the master looks for changed files (0 disables watching).
    reload_interval: float = 1.0
    #: Extra directories to watch. A change under one of them cannot be expressed
    #: in a config diff, so it replaces the workers (a code edit) - which is what
    #: makes "save the file, see the change" work in development. Requires
    #: ``--config``: without a config file there is nothing to rebuild, and the
    #: master refuses to guess. ``--preload`` makes this a no-op, because the
    #: application modules were already imported by the master.
    reload_dirs: tuple[str, ...] = ()
    #: Debounce window: editors write-then-rename, which is two events.
    reload_debounce: float = 0.3
    #: ``strict`` rejects immutable changes; ``restart`` is accepted but
    #: currently logged and treated as strict (no exec-based self restart).
    reload_mode: str = "strict"
    reload_throttle_window: float = 10.0
    reload_throttle_max: int = 3
    reload_cooldown: float = 30.0

    # ---- timeouts (seconds) --------------------------------------------
    #: Budget for the request line + headers of one request.
    header_timeout: float = 5.0
    #: Largest gap allowed between two request-body chunks (not the whole
    #: upload: a slow but steady client is legitimate). 0 disables it. Expiry
    #: answers 408 when nothing has been written yet, otherwise it aborts.
    body_timeout: float = 30.0
    #: Wall-clock budget for one request as seen by the application. ``None`` or
    #: 0 disables it.
    request_timeout: float | None = 30.0
    #: How long a kept-alive connection may sit idle before it is closed.
    idle_timeout: float = 5.0
    #: How long a write may wait for the peer to drain its socket before the
    #: connection is aborted. Bounds the memory a non-reading client can pin.
    send_timeout: float = 30.0
    graceful_timeout: float = 30.0
    lifespan_timeout: float = 5.0
    #: How long an idle connection may stay open after its worker starts
    #: draining, so that a request already on the wire is served instead of
    #: reset. This is what makes a rolling replacement invisible to clients.
    drain_idle_grace: float = 0.25

    # ---- limits --------------------------------------------------------
    #: Open connections per worker. Further connections are answered with 503 +
    #: ``Retry-After`` before a parser is even built, and (on platforms with the
    #: acceptor thread) accepting pauses so the kernel backlog absorbs the rest.
    #: 0 disables the limit.
    max_connections: int = 1000
    #: Requests in flight per worker. Past it, new requests are shed with 503 +
    #: ``Retry-After`` instead of queueing. 0 disables the limit.
    max_inflight: int = 1000
    max_request_line: int = 8192
    max_header_size: int = 16384
    max_header_count: int = 100
    max_body_size: int | None = None
    max_drain_bytes: int = 1 << 20
    #: WSGI only: how many requests may wait for a thread before the server
    #: starts answering 503. Queueing past this only converts a fast rejection
    #: into a slow timeout, and the client is still there to be told.
    wsgi_queue_limit: int = 128

    # ---- protocol ------------------------------------------------------
    parser: str = "auto"
    #: Event loop backend: ``auto`` (uvloop when importable), ``uvloop`` or
    #: ``asyncio``. Read once per process, before anything is scheduled.
    loop: str = "auto"
    http1: bool = True
    root_path: str = ""
    interface: str = "auto"
    lifespan: bool = True
    #: ``[[apps]]`` tables. Empty means "one application from the CLI position".
    apps: tuple[dict[str, Any], ...] = ()

    # ---- websocket -----------------------------------------------------
    #: Answer ``Upgrade: websocket`` handshakes. When false every attempt gets
    #: 400, which is what a deployment behind a proxy that terminates WebSocket
    #: itself wants.
    websocket: bool = True
    #: Largest message accepted from a peer, counted *after* reassembly, so a
    #: fragmented message cannot exceed it either. Exceeding it closes the
    #: connection with 1009.
    ws_max_message_size: int = 1 << 20
    #: Server-initiated ping interval. 0 disables the keepalive entirely.
    ws_ping_interval: float = 20.0
    #: How long a ping may stay unanswered before the session fails.
    ws_ping_timeout: float = 20.0
    #: How long to wait for the peer's close frame before dropping TCP, so the
    #: close frame we sent is not destroyed by a reset.
    ws_close_timeout: float = 5.0

    # ---- observability -------------------------------------------------
    log_level: str = "info"
    access_log: bool = True
    #: When false, the worker writes each access record synchronously.
    access_log_thread: bool = True
    metrics_enabled: bool = True
    #: Where ``/metrics``, ``/healthz`` and ``/readyz`` are served. Empty or
    #: ``off`` disables the endpoint. It is separate from the business port on
    #: purpose: those paths leak internal topology and must not be reachable
    #: through a public Ingress.
    metrics_bind: str = "127.0.0.1:9100"
    enable_debug_endpoints: bool = False
    access_log_sample_rate: float = 1.0
    #: Where access records go. Empty (the default) means stderr, which is what
    #: a container runtime or supervisor captures anyway.
    access_log_file: str = ""
    #: Rotate the file once it exceeds this many bytes (0 disables in-process
    #: rotation; use logrotate + SIGHUP/USR1 instead).
    access_log_max_bytes: int = 0
    #: How many rotated files to keep (``access.log.1`` .. ``access.log.N``).
    access_log_backups: int = 3
    trust_request_id: bool = True

    # ---- derived / bookkeeping -----------------------------------------
    config_path: Path | None = None
    overrides: Mapping[str, Any] = field(default_factory=dict, repr=False)

    # ------------------------------------------------------------------
    def __post_init__(self) -> None:
        # TOML and JSON deliver lists. Normalize them for stable snapshot
        # comparisons across config files, environment variables and IPC.
        for name in ("apps", "tls_sni", "tls_alpn", "reload_dirs"):
            value = getattr(self, name)
            if isinstance(value, list):
                object.__setattr__(self, name, tuple(value))

    def _validate_fields(self) -> None:
        """Check input types before comparing values or passing them to the OS."""
        from keel.errors import ConfigValidationError

        for f in dataclasses.fields(self):
            if f.name in {"config_path", "overrides"}:
                continue
            value = getattr(self, f.name)
            default = f.default
            if value is None and (default is None or f.name == "request_timeout"):
                continue
            if default is None:
                default = "" if f.name == "uds" else 0
            if isinstance(default, float):
                if type(value) not in (int, float) or not abs(value) <= sys.float_info.max:
                    raise ConfigValidationError(f"{f.name} must be a finite number")
            elif type(value) is not type(default):  # bool is not an integer setting
                raise ConfigValidationError(f"{f.name} must be a {type(default).__name__}")
        for name in (
            "graceful_timeout", "drain_grace", "probe_grace", "drain_idle_grace",
            "reload_debounce", "reload_cooldown", "max_drain_bytes", "heartbeat_timeout",
            "max_body_size", "fd",
        ):
            value = getattr(self, name)
            if value is not None and value < 0:
                raise ConfigValidationError(f"{name} must be >= 0")
        for name in (
            "backlog", "max_request_line", "max_header_size", "lifespan_timeout",
            "flap_window", "reload_throttle_window",
        ):
            if getattr(self, name) <= 0:
                raise ConfigValidationError(f"{name} must be > 0")
        if self.log_level.lower() not in {"critical", "error", "warning", "info", "debug", "trace"}:
            raise ConfigValidationError(f"unknown log level: {self.log_level}")
        for directory in self.reload_dirs:
            if not isinstance(directory, str) or not os.path.isdir(directory):
                raise ConfigValidationError(f"reload_dirs: invalid directory {directory!r}")
        if not all(isinstance(p, str) for p in self.tls_alpn):
            raise ConfigValidationError("tls_alpn must contain strings")

    def _validate_tls(self) -> None:
        from keel.errors import ConfigValidationError

        if bool(self.tls_certfile) != bool(self.tls_keyfile):
            raise ConfigValidationError(
                "tls_certfile and tls_keyfile must be set together"
            )
        for label, path in (
            ("tls_certfile", self.tls_certfile),
            ("tls_keyfile", self.tls_keyfile),
            ("tls_client_ca", self.tls_client_ca),
        ):
            if not path:
                continue
            if not os.path.isfile(path):
                raise ConfigValidationError(f"{label}: file does not exist: {path}")
        if self.tls_min_version not in ALLOWED_TLS_VERSIONS:
            raise ConfigValidationError(
                f"tls_min_version must be one of {sorted(ALLOWED_TLS_VERSIONS)}; "
                f"TLS 1.0/1.1 are not acceptable for a server"
            )
        if self.tls_client_auth not in ("none", "optional", "required"):
            raise ConfigValidationError(
                "tls_client_auth must be one of none, optional, required"
            )
        if self.tls_client_auth != "none" and not self.tls_client_ca:
            raise ConfigValidationError(
                "tls_client_auth requires tls_client_ca (the CA to verify against)"
            )
        hosts = set()
        for entry in self.tls_sni:
            if not isinstance(entry, dict):
                raise ConfigValidationError("tls_sni entries must be tables")
            missing = {"host", "certfile", "keyfile"} - set(entry)
            if missing:
                raise ConfigValidationError(
                    f"tls_sni entries need {sorted(missing)}: {entry!r}"
                )
            if not all(isinstance(entry[k], str) and entry[k] for k in ("host", "certfile", "keyfile")):
                raise ConfigValidationError("tls_sni requires non-empty host, certfile and keyfile strings")
            host = entry["host"].lower()
            if host in hosts:
                raise ConfigValidationError(f"duplicate tls_sni hostname: {host}")
            hosts.add(host)
            for key in ("certfile", "keyfile"):
                if not os.path.isfile(str(entry[key])):
                    raise ConfigValidationError(
                        f"tls_sni {entry['host']}: {key} does not exist: {entry[key]}"
                    )
        for protocol in self.tls_alpn:
            if protocol not in SUPPORTED_ALPN:
                raise ConfigValidationError(
                    f"tls_alpn: {protocol!r} is not implemented "
                    f"(available: {sorted(SUPPORTED_ALPN)})"
                )
        if self.tls_handshake_timeout <= 0:
            raise ConfigValidationError("tls_handshake_timeout must be > 0")

    def merge(self, **changes: Any) -> "Config":
        """Return a new snapshot with ``changes`` applied (``None`` = keep)."""
        clean = {k: v for k, v in changes.items() if v is not None}
        unknown = set(clean) - {f.name for f in dataclasses.fields(self)}
        if unknown:
            raise TypeError(f"unknown config keys: {', '.join(sorted(unknown))}")
        return dataclasses.replace(self, **clean)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for f in dataclasses.fields(self):
            if f.name in {"overrides", "config_path"}:
                continue
            out[f.name] = getattr(self, f.name)
        return out

    @property
    def digest(self) -> str:
        payload = json.dumps(self.to_dict(), sort_keys=True, default=str)
        return hashlib.sha256(payload.encode()).hexdigest()[:16]

    @property
    def address(self) -> str:
        if self.uds:
            return f"unix:{self.uds}"
        if self.fd is not None:
            return f"fd:{self.fd}"
        return f"{self.host}:{self.port}"

    @property
    def effective_heartbeat_timeout(self) -> float:
        """Heartbeat silence budget.

        Derived rather than configured when unset, so that raising the interval
        cannot accidentally produce a timeout that fires before the first
        heartbeat even arrives.
        """
        if self.heartbeat_timeout > 0:
            return self.heartbeat_timeout
        return max(3 * self.heartbeat_interval, 10.0)

    def validate(self) -> None:
        from keel.errors import ConfigValidationError

        self._validate_fields()
        if not (0 <= self.port <= 65535):
            raise ConfigValidationError(f"port out of range: {self.port}")
        if self.workers < 1:
            raise ConfigValidationError("workers must be >= 1")
        if self.threads < 0:
            raise ConfigValidationError("threads must be >= 0")
        if self.wsgi_queue_limit < 0:
            raise ConfigValidationError("wsgi_queue_limit must be >= 0")
        if self.max_header_count < 1:
            raise ConfigValidationError("max_header_count must be >= 1")
        if self.parser not in ("auto", "h11", "httptools", "cpp"):
            raise ConfigValidationError(f"unknown parser: {self.parser}")
        if self.interface not in ("auto", "asgi", "wsgi"):
            raise ConfigValidationError(f"unknown interface: {self.interface}")
        if self.loop not in ("auto", "uvloop", "asyncio"):
            raise ConfigValidationError(f"unknown loop: {self.loop}")
        if self.loop == "uvloop":
            # Checked here, not when the worker starts: a missing uvloop would
            # otherwise become a crash loop whose only symptom is a restart
            # banner, and ``auto`` exists precisely so this is not fatal.
            # Imported lazily - the loop module lives under ``keel.runtime``,
            # whose package __init__ imports the server, which imports this
            # module.
            from keel.runtime.loop import availability, install_hint

            usable, reason = availability()
            if not usable:
                raise ConfigValidationError(
                    f"loop = uvloop is not usable here: {reason}. {install_hint()}"
                )
        if not self.http1:
            # There is nothing else to speak: HTTP/2 is not implemented, so
            # ``http1 = false`` could only mean "serve nothing". Rejecting it
            # here is better than accepting a flag that no code path reads.
            raise ConfigValidationError(
                "http1 = false is not supported: HTTP/1.1 is the only protocol "
                "implemented (HTTP/2 is not available yet)"
            )
        if self.max_connections < 0:
            raise ConfigValidationError("max_connections must be >= 0 (0 = unlimited)")
        if self.max_inflight < 0:
            raise ConfigValidationError("max_inflight must be >= 0 (0 = unlimited)")
        for label in ("header_timeout", "body_timeout", "send_timeout", "idle_timeout"):
            value = getattr(self, label)
            if value < 0:
                raise ConfigValidationError(f"{label} must be >= 0 (0 disables it)")
        if self.request_timeout is not None and self.request_timeout < 0:
            raise ConfigValidationError(
                "request_timeout must be >= 0 (0 or None disables it)"
            )
        if self.ws_max_message_size < 1:
            raise ConfigValidationError("ws_max_message_size must be >= 1")
        for label in ("ws_ping_interval", "ws_ping_timeout", "ws_close_timeout"):
            if getattr(self, label) < 0:
                raise ConfigValidationError(f"{label} must be >= 0 (0 disables it)")
        if self.heartbeat_interval < 0.1:
            raise ConfigValidationError("heartbeat_interval must be >= 0.1")
        if 0 < self.heartbeat_timeout <= self.heartbeat_interval:
            raise ConfigValidationError(
                "heartbeat_timeout must be greater than heartbeat_interval"
            )
        if self.boot_timeout <= 0:
            raise ConfigValidationError("boot_timeout must be > 0")
        if self.restart_base <= 0 or self.restart_cap < self.restart_base:
            raise ConfigValidationError(
                "restart_cap must be >= restart_base and both must be > 0"
            )
        if self.flap_threshold < 1:
            raise ConfigValidationError("flap_threshold must be >= 1")
        if not (0.01 <= self.master_tick <= 5.0):
            raise ConfigValidationError("master_tick must be within [0.01, 5.0]")
        self._validate_tls()

        if self.parser == "cpp":
            # Check both extension availability and native integer bounds at startup.
            from keel.protocol.parser import create_parser

            create_parser(self)
        if self.parser == "httptools":
            # Fail at config time (exit 2) rather than per connection: the parser
            # is built in connection_made, where an ImportError would turn into
            # a broken socket instead of a clear message.
            try:
                import httptools  # noqa: F401
            except ImportError as exc:
                raise ConfigValidationError(
                    "parser='httptools' requires the httptools package "
                    "(pip install httptools), or use parser='h11'/'auto'"
                ) from exc
        if not 0.0 < self.min_healthy_ratio <= 1.0:
            raise ConfigValidationError("min_healthy_ratio must be within (0, 1]")
        if self.reload_mode not in ("strict", "restart"):
            raise ConfigValidationError(f"unknown reload_mode: {self.reload_mode}")
        if self.reload_interval < 0:
            raise ConfigValidationError("reload_interval must be >= 0")
        if self.reload_throttle_max < 1:
            raise ConfigValidationError("reload_throttle_max must be >= 1")
        if not 0.0 <= self.access_log_sample_rate <= 1.0:
            raise ConfigValidationError("access_log_sample_rate must be within [0, 1]")
        if self.access_log_max_bytes < 0:
            raise ConfigValidationError("access_log_max_bytes must be >= 0 (0 disables rotation)")
        if self.access_log_backups < 1:
            raise ConfigValidationError("access_log_backups must be >= 1")
        if self.access_log_file:
            parent = os.path.dirname(os.path.abspath(self.access_log_file))
            if parent and not os.path.isdir(parent):
                raise ConfigValidationError(
                    f"access_log_file: directory does not exist: {parent}"
                )
        if not isinstance(self.metrics_bind, str):
            raise ConfigValidationError("metrics_bind must be a string")
        if self.metrics_bind.strip().lower() not in ("", "off", "none"):
            from keel.runtime.internal_ep import parse_bind

            try:
                parse_bind(self.metrics_bind)
            except ValueError as exc:
                raise ConfigValidationError(f"metrics_bind: {exc}") from exc
        if self.apps:
            from keel.apps.router import AppSpec

            names: set[str] = set()
            for index, raw in enumerate(self.apps):
                spec = AppSpec.from_config(index, raw)
                if spec.name in names:
                    raise ConfigValidationError(f"duplicate app name: {spec.name}")
                names.add(spec.name)
