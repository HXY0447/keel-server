"""Adapter selection: one app in, one ``(adapter, lifespan)`` out.

A WSGI process has no lifespan by definition, and an ASGI app only gets one when
``lifespan`` is enabled - keeping that decision in one place is what lets
``Server`` stay unaware of which protocol it is driving.
"""

from __future__ import annotations

from typing import Any, Callable

from keel.apps.asgi import ASGIAdapter
from keel.apps.detect import resolve_interface
from keel.apps.lifespan import LifespanManager
from keel.apps.wsgi import WSGIAdapter


def build_adapter(
    app: Any,
    config,
    *,
    metrics=None,
    recycle: Callable[[int, int], None] | None = None,
) -> tuple[Any, LifespanManager | None]:
    interface = resolve_interface(app, config.interface)
    if interface == "wsgi":
        adapter = WSGIAdapter(app, config, metrics, recycle=recycle)
    else:
        adapter = ASGIAdapter(app)
    lifespan = None
    if config.lifespan and adapter.supports_lifespan():
        lifespan = LifespanManager(app, config.lifespan_timeout)
    return adapter, lifespan


__all__ = ["build_adapter"]
