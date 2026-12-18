"""Per-request ASGI surface: scope construction, ``receive`` and ``send``.

State machine:

    receive: BODY -> DONE -> (hang until disconnect)
    send:    PRE_START -> STREAMING -> DONE -> error on further sends
"""

from __future__ import annotations

import asyncio

from urllib.parse import unquote_to_bytes

from keel._typing import HeaderList, Message, Scope
from keel.errors import AppProtocolError, ClientDisconnected, RequestBodyError, RequestBodyTimeout
from keel.log import get_logger
from keel.protocol.events import (
    NEED_DATA,
    PAUSED,
    BodyChunk,
    BodyComplete,
    ConnectionClosed,
    Header,
    ParseError,
    RequestStart,
)
from keel.protocol.writer import ResponseWriter

log = get_logger("protocol.cycle")


def strip_mount(path: str, prefix: str) -> str:
    """Remove a mount prefix from a decoded path, keeping a leading slash."""
    if not prefix:
        return path
    rest = path[len(prefix) :]
    return rest or "/"


def build_scope(
    *,
    protocol,
    request: RequestStart,
    headers: HeaderList,
    kind: str = "http",
    mount=None,
    root_path: str = "",
    extra: dict | None = None,
) -> Scope:
    """Build the ASGI scope for one request.

    Shared by HTTP and WebSocket on purpose: the path decoding, the mount
    stripping and the ``client``/``server`` pairs must not drift apart between
    the two, and a WebSocket is an HTTP request until the upgrade completes.
    """
    raw_path, _, query = request.target.partition(b"?")
    path = unquote_to_bytes(raw_path).decode("utf-8", "surrogateescape")
    transport = protocol.transport
    if mount is not None:
        path = strip_mount(path, root_path)
    scheme = protocol.scheme
    if kind == "websocket":
        # A WebSocket scope says ws/wss, not http/https: frameworks branch on it
        # to build absolute URLs.
        scheme = "wss" if scheme == "https" else "ws"
    scope: Scope = {
        "type": kind,
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": request.http_version,
        "scheme": scheme,
        "path": path,
        "raw_path": raw_path,
        "query_string": query,
        "root_path": root_path,
        "headers": list(headers),
        "client": _as_pair(transport.get_extra_info("peername")),
        "server": _as_pair(transport.get_extra_info("sockname")),
        "state": protocol.server.scope_state(mount),
        "extensions": {},
    }
    if kind == "http":
        scope["method"] = request.method.decode("ascii", "replace")
    if extra:
        scope.update(extra)
    return scope


class RequestCycle:
    __slots__ = (
        "_protocol",
        "request",
        "headers",
        "writer",
        "scope",
        "mount",
        "root_path",
        "adapter",
        "_body_done",
        "_sent_continue",
        "_response_started",
        "_response_complete",
        "_expect_continue",
        "timed_out",
    )

    def __init__(
        self,
        protocol,
        request: RequestStart,
        headers: HeaderList,
        writer: ResponseWriter,
        *,
        expect_continue: bool,
        mount=None,
    ) -> None:
        self._protocol = protocol
        self.request = request
        self.headers = headers
        self.writer = writer
        self.mount = mount
        self._body_done = False
        self._sent_continue = False
        self._response_started = False
        self._response_complete = False
        self._expect_continue = expect_continue
        self.timed_out = False
        server = protocol.server
        if mount is not None:
            # A routed application is mounted at a prefix: it owns everything
            # below it and must not see the prefix itself.
            self.root_path = mount.script_name
            self.adapter = mount.adapter
        else:
            self.root_path = server.config.root_path
            self.adapter = server.adapter
        self.scope = self._build_scope()

    @property
    def max_drain_bytes(self) -> int:
        return self._protocol.config.max_drain_bytes

    # ---- scope ---------------------------------------------------------
    def _build_scope(self) -> Scope:
        return build_scope(
            protocol=self._protocol,
            request=self.request,
            headers=self.headers,
            mount=self.mount,
            root_path=self.root_path,
        )

    # ---- receive -------------------------------------------------------
    async def receive(self) -> Message:
        protocol = self._protocol
        if protocol.disconnected.is_set():
            return {"type": "http.disconnect"}

        if self._expect_continue and not self._sent_continue:
            self._sent_continue = True
            self.writer.write_continue()

        if self._body_done:
            # Per spec, once the body is exhausted receive() must block and
            # eventually report http.disconnect - not return an empty body.
            await protocol.wait_disconnect()
            return {"type": "http.disconnect"}

        while True:
            event = await self._next_body_event()
            if isinstance(event, BodyChunk):
                return {"type": "http.request", "body": event.data, "more_body": True}
            if isinstance(event, BodyComplete):
                self._body_done = True
                return {"type": "http.request", "body": b"", "more_body": False}
            if isinstance(event, ConnectionClosed):
                protocol.mark_disconnected()
                return {"type": "http.disconnect"}
            if isinstance(event, ParseError):
                raise RequestBodyError(event.message, event.status)
            if event is PAUSED:
                raise RequestBodyError("parser paused before the request body ended")
            raise AppProtocolError(f"unexpected parser event during body: {event!r}")

    async def _next_body_event(self):
        """Next body event, enforcing ``body_timeout`` between chunks.

        The timeout bounds the *gap*, not the whole upload: a slow but steady
        client is legitimate, one that stops sending is not. ``0`` disables it.

        The parser is re-checked after every wakeup, including the one caused by
        the deadline expiring - a chunk that lands in the same instant as the
        deadline must not turn into a 408.
        """
        protocol = self._protocol
        timeout = protocol.config.body_timeout
        if not timeout or timeout <= 0:
            while True:
                event = protocol.parser.next_event()
                if event is not NEED_DATA:
                    return event
                try:
                    await protocol.wait_data()
                except ClientDisconnected:
                    return ConnectionClosed()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            event = protocol.parser.next_event()
            if event is not NEED_DATA:
                return event
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise RequestBodyTimeout(f"request body stalled for {timeout:.1f}s")
            try:
                await asyncio.wait_for(protocol.wait_data(), remaining)
            except asyncio.TimeoutError:
                continue
            except ClientDisconnected:
                return ConnectionClosed()

    # ---- send ----------------------------------------------------------
    def start_response(self, status: int, headers: HeaderList) -> None:
        """Write the response head once. Used by both adapters."""
        if self._response_started:
            raise AppProtocolError("response head sent twice")
        self._response_started = True
        self.writer.write_head(status, headers)

    async def write_body(self, data: bytes, *, more: bool = True) -> None:
        if not self._response_started:
            self.start_response(200, [])
        await self.writer.write_body(data, more=more)
        if not more:
            self._response_complete = True

    async def end_response(self) -> None:
        """Finish a response written through :meth:`start_response`."""
        if self._response_complete:
            return
        self._response_complete = True
        await self.writer.finish()

    def close_after_response(self) -> None:
        """Force the connection closed once this response is done.

        Needed when the application left part of the request body unread: those
        bytes would otherwise be parsed as the next request on a keep-alive
        connection.
        """
        self._protocol.close_after_response()

    async def send(self, message: Message) -> None:
        if self._response_complete:
            raise RuntimeError("response already completed")
        mtype = message.get("type")

        if mtype == "http.response.start":
            status = int(message["status"])
            headers = _normalize_headers(message.get("headers") or [])
            self.start_response(status, headers)
            return

        if mtype == "http.response.body":
            body = message.get("body", b"")
            if isinstance(body, str):
                body = body.encode("utf-8")
            more = bool(message.get("more_body", False))
            await self.write_body(body, more=more)
            return

        if mtype == "http.response.trailers":
            raise AppProtocolError("trailers were not advertised in scope['extensions']")

        raise AppProtocolError(f"unknown ASGI message type: {mtype!r}")

    # ---- teardown ------------------------------------------------------
    async def finish(self) -> None:
        if self._response_complete:
            return
        if self.timed_out:
            if self.writer.headers_sent:
                # Never finish an incomplete stream or reuse its connection.
                self.writer.abort()
            else:
                try:
                    self.writer.write_head(500, [(b"content-type", b"text/plain; charset=utf-8")])
                    await self.writer.write_body(b"Request Timeout", more=False)
                except Exception:  # pragma: no cover - best effort
                    self._protocol.abort()
            return
        if not self._response_started:
            log.error("application returned without starting a response")
            try:
                self.writer.write_head(500, [(b"content-type", b"text/plain; charset=utf-8")])
                await self.writer.write_body(b"Internal Server Error", more=False)
            except Exception:  # pragma: no cover - best effort
                self._protocol.abort()
            return
        await self.writer.finish()

    @property
    def response_complete(self) -> bool:
        return self._response_complete or self.writer.finished

    @property
    def status(self) -> int:
        return self.writer.status or 500


def _normalize_headers(headers) -> HeaderList:
    out: HeaderList = []
    for item in headers:
        try:
            name, value = item
        except (TypeError, ValueError) as exc:
            raise AppProtocolError(f"header must be a 2-tuple, got {item!r}") from exc
        if isinstance(name, str):
            name = name.encode("latin-1")
        if isinstance(value, str):
            value = value.encode("latin-1")
        if not isinstance(name, bytes) or not isinstance(value, bytes):
            raise AppProtocolError("header names and values must be bytes")
        out.append((name.lower(), value))
    return out


def _as_pair(value):
    if isinstance(value, tuple) and len(value) >= 2:
        return (str(value[0]), int(value[1]))
    return None
