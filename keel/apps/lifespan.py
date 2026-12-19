"""Lifespan protocol.

Per spec, lifespan is optional: an application that does not understand the
scope simply raises (or returns). That must *not* be fatal. Only an explicit
``lifespan.startup.failed`` message is.
"""

from __future__ import annotations

import asyncio

from keel._typing import ASGIApp, Message
from keel.errors import AppStartupError
from keel.log import get_logger

log = get_logger("apps.lifespan")


class LifespanManager:
    def __init__(self, app: ASGIApp, timeout: float = 5.0) -> None:
        self.app = app
        self.timeout = timeout
        self.state: dict = {}
        self.supported = False
        self._task: asyncio.Task | None = None
        self._recv: asyncio.Queue | None = None
        self._send: asyncio.Queue | None = None

    async def startup(self) -> None:
        self._recv = asyncio.Queue()
        self._send = asyncio.Queue()
        # The namespace must be *this* dict: ASGI says the server passes the
        # same one to the lifespan scope and to request scopes, and frameworks
        # (Starlette/FastAPI) populate it in place - ``scope["state"].update(...)``.
        # A throwaway dict here silently loses everything startup stored.
        scope = {
            "type": "lifespan",
            "asgi": {"version": "3.0", "spec_version": "2.0"},
            "state": self.state,
        }
        loop = asyncio.get_running_loop()
        self._task = loop.create_task(self.app(scope, self._recv.get, self._send.put))
        await self._recv.put({"type": "lifespan.startup"})
        message = await self._await_message("startup")
        if message is None:
            return
        if message["type"] == "lifespan.startup.failed":
            raise AppStartupError(message.get("message") or "application startup failed")
        self.supported = True
        # Tolerate the (non-standard) habit of returning state on the message
        # instead of mutating the scope dict.
        state = message.get("state")
        if isinstance(state, dict):
            self.state.update(state)
        log.debug("lifespan startup complete")

    async def shutdown(self) -> None:
        if self._task is None:
            return
        if not self.supported:
            # Failed or timed out startup has no shutdown handshake. The
            # application may still be waiting for input in its lifespan task.
            if not self._task.done():
                self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            return
        assert self._recv is not None
        try:
            await self._recv.put({"type": "lifespan.shutdown"})
            message = await self._await_message("shutdown")
            if message is not None and message["type"] == "lifespan.shutdown.failed":
                log.error("lifespan shutdown failed: %s", message.get("message", ""))
        finally:
            try:
                await asyncio.wait_for(asyncio.shield(self._task), 1.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()
            except Exception:  # pragma: no cover - app teardown errors
                log.debug("lifespan task raised during shutdown", exc_info=True)

    # ------------------------------------------------------------------
    async def _await_message(self, phase: str) -> Message | None:
        assert self._send is not None
        getter = asyncio.create_task(self._send.get())
        try:
            done, _ = await asyncio.wait(
                {getter, self._task},
                timeout=self.timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        except asyncio.CancelledError:
            getter.cancel()
            raise

        if getter in done:
            return getter.result()

        getter.cancel()
        if self._task is not None and self._task.done():
            if not self._task.cancelled():
                exc = self._task.exception()
                if exc is not None:
                    log.debug("application does not support lifespan: %r", exc)
                else:
                    log.debug("application returned from lifespan without a message")
            return None
        raise AppStartupError(f"lifespan {phase} timed out after {self.timeout:.1f}s")
