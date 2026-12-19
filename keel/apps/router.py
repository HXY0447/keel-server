"""Routing several applications inside one process.

This is the reason the project exists: a WSGI legacy app on ``/`` and an ASGI
service on ``/api`` served by the same worker, sharing the connection pool,
timeouts and shutdown sequence. Everything here is about making that one
decision cheap and predictable.

Matching rules, highest priority first:

1. an exact ``Host`` match beats a wildcard entry;
2. within the same host group, the longest ``mount`` prefix wins (``/api`` beats
   ``/``);
3. no match means the server answers 404 itself - an application is never
   invoked for a path it did not claim.

The mount prefix is *removed* before the application sees the request
(``root_path`` for ASGI, ``SCRIPT_NAME`` for WSGI), so a framework mounted at
``/api`` sees ``/users`` and keeps generating correct absolute URLs.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from keel.errors import ConfigError
from keel.log import get_logger

log = get_logger("apps.router")

__all__ = ["AppSpec", "Mount", "Router", "build_router", "strip_mount"]


@dataclass(frozen=True, slots=True)
class AppSpec:
    """One configured application."""

    name: str
    module: str
    interface: str = "auto"
    mount: str = "/"
    hosts: tuple[str, ...] = ()
    optional: bool = False

    @classmethod
    def from_config(cls, index: int, raw: dict) -> "AppSpec":
        if not isinstance(raw, dict):
            raise ConfigError(f"apps[{index}] must be a table")
        module = raw.get("module") or raw.get("app") or raw.get("path")
        if not module or not isinstance(module, str):
            raise ConfigError(f"apps[{index}] needs a 'module' entry")
        interface = str(raw.get("interface", "auto"))
        if interface not in ("auto", "asgi", "wsgi"):
            raise ConfigError(f"apps[{index}]: unknown interface {interface!r}")
        hosts = raw.get("hosts", ())
        if isinstance(hosts, str):
            hosts = (hosts,)
        if not isinstance(hosts, (tuple, list)) or not all(isinstance(h, str) for h in hosts):
            raise ConfigError(f"apps[{index}]: hosts must contain strings")
        if not isinstance(raw.get("optional", False), bool):
            raise ConfigError(f"apps[{index}]: optional must be a boolean")
        return cls(
            name=str(raw.get("name") or f"app{index}"),
            module=module,
            interface=interface,
            mount=normalise_mount(str(raw.get("mount", "/"))),
            hosts=tuple(_hostname(h) for h in hosts),
            optional=bool(raw.get("optional", False)),
        )


@dataclass(frozen=True, slots=True)
class Mount:
    """An application, its adapter, and the prefix it is mounted at."""

    spec: AppSpec
    adapter: Any
    lifespan: Any = field(default=None, repr=False, compare=False)
    #: Prefix to strip, as ``script_name``/``root_path``; ``""`` for a root mount.
    script_name: str = ""


class Router:
    """Host + longest-prefix matcher over a fixed set of applications."""

    __slots__ = ("_ordered", "_sorted")

    def __init__(self, mounts: list[Mount]) -> None:
        if not mounts:
            raise ConfigError("the router needs at least one application")
        self._set_mounts(mounts)

    def _set_mounts(self, mounts: list[Mount]) -> None:
        # Configuration order drives startup/shutdown; match order is by
        # descending prefix length so the first hit is the most specific.
        self._ordered = list(mounts)
        self._sorted = sorted(
            mounts, key=lambda m: (-len(m.script_name), m.spec.name)
        )

    def __len__(self) -> int:
        return len(self._ordered)

    @property
    def mounts(self) -> list[Mount]:
        return list(self._ordered)

    def adapters(self) -> list[Any]:
        return [m.adapter for m in self._ordered]

    def match(self, host: str | None, path: str) -> Mount | None:
        hostname = _hostname(host or "")
        host_hit: Mount | None = None
        wildcard: Mount | None = None
        for mount in self._sorted:
            if mount.spec.hosts:
                if host_hit is None and hostname in mount.spec.hosts:
                    if _prefix_ok(path, mount.script_name):
                        host_hit = mount
                continue
            if wildcard is None and _prefix_ok(path, mount.script_name):
                wildcard = mount
        return host_hit or wildcard

    # ---- lifecycle -----------------------------------------------------
    async def startup(self) -> None:
        started: list[Mount] = []
        for mount in self._ordered:
            try:
                await mount.adapter.startup()
                if mount.lifespan is not None:
                    await mount.lifespan.startup()
            except Exception as exc:
                # The adapter may already own resources when lifespan fails.
                await self._shutdown_reverse([mount])
                if not mount.spec.optional:
                    # Roll back what did start, so a failed boot does not leave
                    # half a process running.
                    await self._shutdown_reverse(started)
                    self._set_mounts([])
                    raise
                log.warning(
                    "optional application %r failed to start: %s", mount.spec.name, exc
                )
                continue
            started.append(mount)
        self._set_mounts(started)

    async def shutdown(self) -> None:
        await self._shutdown_reverse(self._ordered)

    async def _shutdown_reverse(self, mounts: list[Mount]) -> None:
        for mount in reversed(mounts):
            try:
                if mount.lifespan is not None:
                    await mount.lifespan.shutdown()
            except Exception:  # pragma: no cover - teardown best effort
                log.exception("lifespan shutdown failed for %r", mount.spec.name)
            try:
                await mount.adapter.shutdown()
            except Exception:  # pragma: no cover
                log.exception("adapter shutdown failed for %r", mount.spec.name)

    def describe(self) -> str:
        return " ".join(
            f"{m.spec.name}@{','.join(m.spec.hosts) or '*'}{m.script_name or '/'}"
            for m in self._ordered
        )


def build_router(apps: Iterable[AppSpec], make_adapter) -> Router:
    """Import every configured application and pair it with an adapter."""
    from keel.importer import import_app

    mounts: list[Mount] = []
    for spec in apps:
        try:
            obj = import_app(spec.module, interface=spec.interface)
            adapter, lifespan = make_adapter(obj, spec)
        except Exception as exc:
            if spec.optional:
                # A missing optional app degrades a feature; it must not take
                # the whole worker down with it.
                log.warning("optional application %r failed to load: %s", spec.name, exc)
                continue
            raise
        mounts.append(
            Mount(
                spec=spec,
                adapter=adapter,
                lifespan=lifespan,
                script_name=spec.mount,
            )
        )
    if not mounts:
        raise ConfigError("no application could be loaded")
    return Router(mounts)


def normalise_mount(mount: str) -> str:
    if not mount or mount == "/":
        return ""
    if not mount.startswith("/"):
        raise ConfigError(f"mount must start with '/': {mount!r}")
    return mount.rstrip("/")


def strip_mount(path: str, script_name: str) -> str:
    """Remove the mount prefix, keeping a leading slash."""
    if not script_name:
        return path
    rest = path[len(script_name) :]
    return rest or "/"


def _hostname(authority: str) -> str:
    if authority.startswith("["):
        return authority[1:].partition("]")[0].lower()
    if authority.count(":") == 1:
        authority = authority.partition(":")[0]
    return authority.lower()


def _prefix_ok(path: str, prefix: str) -> bool:
    if not prefix:
        return True
    return path == prefix or path.startswith(prefix + "/")
