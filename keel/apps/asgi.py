"""ASGI 3.0 protocol adapter.

Thin by design: the connection layer already builds the scope and implements
``receive``/``send``, because those are inseparable from HTTP framing. The
adapter exists so the WSGI path can plug into the same connection driver - both
expose ``startup``/``shutdown``/``handle`` and differ only in how the application
is called.
"""

from __future__ import annotations

from keel._typing import ASGIApp
from keel.errors import AppProtocolError


class ASGIAdapter:
    interface = "asgi"
    #: ASGI can hand the socket to an application; the connection layer checks
    #: this before it answers an upgrade request.
    supports_websocket = True

    def __init__(self, app: ASGIApp) -> None:
        if not callable(app):
            raise AppProtocolError(f"ASGI application is not callable: {app!r}")
        self.app = app

    async def startup(self) -> None:
        return None

    async def shutdown(self) -> None:
        return None

    def supports_lifespan(self) -> bool:
        return True

    async def handle(self, cycle) -> None:
        await self.app(cycle.scope, cycle.receive, cycle.send)

    async def handle_websocket(self, scope, receive, send) -> None:
        """Same application, different protocol.

        ASGI apps dispatch on ``scope["type"]`` themselves, so there is nothing
        to adapt: the connection layer already speaks the websocket message
        grammar on the other side of ``receive``/``send``.
        """
        await self.app(scope, receive, send)


__all__ = ["ASGIAdapter"]
