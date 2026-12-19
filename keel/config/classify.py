"""Change classification: what a config edit actually requires.

Reload safety is decided here, before anything is touched. Every field belongs
to exactly one of four classes, and the class determines the *cheapest correct*
action:

``HOT_M``
    A master-side number. Swap the field; the next tick uses it. No worker is
    disturbed, no connection is affected.

``HOT_W``
    A worker-side number. Broadcast it, and every worker applies it to new
    requests; in-flight requests keep the old value because they already read
    it. Still no restart.

``ROLL``
    A structural change (thread pool size, interface, parser, app modules).
    Pick it up by replacing workers one at a time, oldest first, never dropping
    below ``min_healthy``.

``IMMUT``
    Cannot be changed without restarting the master: the bind address is
    already published, the forking strategy is already committed.

Anything not listed defaults to ``ROLL``. That is the safe default: a forgotten
field gets a worker restart rather than being silently ignored - the failure
mode of "changed the config, nothing happened" is much harder to diagnose than
a rolling restart.
"""

from __future__ import annotations

import dataclasses
import logging
from dataclasses import dataclass
from typing import Any

__all__ = ["ChangeSet", "HOT_M", "HOT_W", "IMMUT", "ROLL", "class_of", "diff"]

HOT_M = "hot_m"
HOT_W = "hot_w"
ROLL = "roll"
IMMUT = "immut"

#: Master-local knobs. Applied between two ticks.
_MASTER = frozenset(
    {
        "heartbeat_timeout",
        "boot_timeout",
        "probe_grace",
        "drain_grace",
        "restart_base",
        "restart_cap",
        "flap_window",
        "flap_threshold",
        "master_tick",
        "graceful_timeout",
        "backlog",
        # Scaling up or down is a master decision; the mechanism is a rollout
        # (see ``needs_rollout``), not a worker restart of its own.
        "workers",
        "min_healthy_ratio",
        # The master owns the internal endpoint.
        "metrics_enabled",
        "metrics_bind",
        "enable_debug_endpoints",
        "reload_interval",
        "reload_dirs",
        "reload_debounce",
        "reload_mode",
        "reload_throttle_window",
        "reload_throttle_max",
        "reload_cooldown",
    }
)

#: Worker-local knobs, applied in place by the running process.
_WORKER = frozenset(
    {
        "heartbeat_interval",
        "drain_idle_grace",
        "log_level",
        "access_log",
        "access_log_thread",
        "access_log_sample_rate",
        "access_log_file",
        "access_log_max_bytes",
        "access_log_backups",
        "trust_request_id",
        # A new certificate can be loaded into the live context: the next
        # handshake uses it, established connections keep theirs.
        "tls_certfile",
        "tls_keyfile",
        "request_timeout",
        "header_timeout",
        "body_timeout",
        "idle_timeout",
        "send_timeout",
        "max_connections",
        "max_inflight",
        "max_request_line",
        "max_header_size",
        "max_header_count",
        "max_body_size",
        "max_drain_bytes",
        "server_header",
        # WebSocket knobs are read when a session starts, so a live worker can
        # pick them up without a restart; sessions already running keep the
        # snapshot they began with.
        "websocket",
        "ws_max_message_size",
        "ws_ping_interval",
        "ws_ping_timeout",
        "ws_close_timeout",
    }
)

#: Cannot change while the master lives: the socket is bound, the process model
#: is committed, or the change would alter scopes that already exist.
_IMMUTABLE = frozenset(
    {
        "host",
        "port",
        "uds",
        "fd",
        "reuse_port",
        "preload",
        "root_path",
    }
)

#: Structural: needs new workers.
_ROLL = frozenset(
    {
        "threads",
        "wsgi_queue_limit",
        "parser",
        # The loop is created before the server binds: a running worker cannot
        # swap it, so a change means "start me again".
        "loop",
        "interface",
        "http1",
        "apps",
        "lifespan",
        "lifespan_timeout",
        # TLS stack parameters need new contexts, and contexts are owned by the
        # listener that created them.
        "tls_ciphers",
        "tls_min_version",
        "tls_alpn",
        "tls_client_ca",
        "tls_client_auth",
        "tls_handshake_timeout",
        "tls_sni",
    }
)

#: Bookkeeping fields that are never part of a diff.
_SKIP = frozenset({"overrides", "config_path", "version"})


def class_of(name: str) -> str:
    if name in _MASTER:
        return HOT_M
    if name in _WORKER:
        return HOT_W
    if name in _IMMUTABLE:
        return IMMUT
    if name not in _ROLL:
        logging.getLogger(__name__).debug("unclassified field %r defaults to rollout", name)
    return ROLL


@dataclass(frozen=True, slots=True)
class ChangeSet:
    #: field -> (old, new)
    hot_m: dict[str, tuple[Any, Any]]
    hot_w: dict[str, tuple[Any, Any]]
    roll: dict[str, tuple[Any, Any]]
    immut: dict[str, tuple[Any, Any]]
    worker_count: tuple[int, int] | None = None

    @property
    def is_empty(self) -> bool:
        return not (self.hot_m or self.hot_w or self.roll or self.immut) and (
            self.worker_count is None
        )

    @property
    def needs_rollout(self) -> bool:
        """Rollouts are for structure *and* for capacity."""
        return bool(self.roll) or self.worker_count is not None

    @property
    def blocked(self) -> bool:
        return bool(self.immut)

    def describe(self) -> str:
        parts = []
        for label, changes in (
            ("hot-m", self.hot_m),
            ("hot-w", self.hot_w),
            ("roll", self.roll),
        ):
            if changes:
                parts.append(f"{label}: {', '.join(sorted(changes))}")
        if self.worker_count is not None:
            parts.append(f"workers: {self.worker_count[0]} -> {self.worker_count[1]}")
        if self.immut:
            parts.append(f"immutable: {', '.join(sorted(self.immut))}")
        return "; ".join(parts) or "no changes"

    def why_blocked(self) -> str:
        if not self.immut:
            return ""
        return (
            "cannot change without restarting the master: "
            + ", ".join(sorted(self.immut))
        )


def diff(old, new) -> ChangeSet:
    """Compare two :class:`~keel.config.snapshot.Config` snapshots."""
    buckets: dict[str, dict[str, tuple[Any, Any]]] = {
        HOT_M: {},
        HOT_W: {},
        ROLL: {},
        IMMUT: {},
    }
    worker_count = None
    for field in dataclasses.fields(old):
        name = field.name
        if name in _SKIP:
            continue
        before = getattr(old, name)
        after = getattr(new, name)
        if before == after:
            continue
        if name == "workers":
            worker_count = (int(before), int(after))
            continue
        # Changing the chain in place is safe only when TLS remains enabled.
        kind = class_of(name)
        if name in ("tls_certfile", "tls_keyfile") and bool(before) != bool(after):
            kind = ROLL
        buckets[kind][name] = (before, after)
    return ChangeSet(
        hot_m=buckets[HOT_M],
        hot_w=buckets[HOT_W],
        roll=buckets[ROLL],
        immut=buckets[IMMUT],
        worker_count=worker_count,
    )
