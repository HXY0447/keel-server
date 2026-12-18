"""HTTP/1.1 connection driver.

One asyncio protocol instance per TCP connection. Requests on a connection are
processed strictly serially: pipelined bytes stay buffered inside the parser
until the current response completes, which keeps response ordering correct
without any application-visible concurrency.
"""

from __future__ import annotations

import asyncio
import time
from urllib.parse import unquote_to_bytes, urlsplit

from keel.errors import ClientDisconnected, RequestBodyError
from keel.log import get_logger
from keel.protocol.cycle import RequestCycle

from keel.protocol.events import (
    NEED_DATA,
    PAUSED,
    BodyChunk,
    BodyComplete,
    ConnectionClosed,
    Header,
    HeadersComplete,
    ParseError,
    RequestStart,
)
from keel.protocol.parser import create_parser
from keel.protocol.errors import reason_phrase
from keel.protocol.websocket import (
    HandshakeError,
    WebSocketSession,
    is_websocket_upgrade,
    parse_handshake,
)
from keel.obs.access import new_request_id
from keel.protocol.writer import ResponseWriter, http_date

log = get_logger("protocol.http1")

_HIGH_WATERMARK = 64 * 1024
_ROUTE_OTHER = "__default__"
#: Sentinel from the router: the path matched nothing, answer 404 ourselves.
_NO_MATCH = object()


class _RequestTimedOut(Exception):
    """Only the server deadline can raise this, not application I/O."""


class HTTP1Protocol(asyncio.Protocol):
    def __init__(self, server) -> None:
        self.server = server
        self.metrics = server.metrics
        self.parser = None
        self.transport: asyncio.Transport | None = None

        self._loop: asyncio.AbstractEventLoop | None = None
        self._closed = False
        #: Refused before it ever served anything (capacity limit): the
        #: connection counters were never incremented, so they must not be
        #: decremented either.
        self._rejected = False
        self._processing = False
        self._task: asyncio.Task | None = None
        self._cycle: RequestCycle | None = None
        self._timer: asyncio.TimerHandle | None = None
        self._keep_alive = True
        self._draining = False
        self._requests = 0
        self._inflight = 0
        self._drained = 0
        self._reading_paused = False
        self._request_id = ""
        self._app_name = ""
        self._http_version = "1.1"
        self._secure = False
        self._connected_at = 0.0

        self._data_event = asyncio.Event()
        self.disconnected = asyncio.Event()
        self._write_paused = False
        self._write_resumed = asyncio.Event()
        self._write_resumed.set()
        #: Set for the lifetime of a WebSocket session. While it is not None the
        #: socket carries frames, not HTTP, so every byte goes to the session.
        self._websocket = None

    # ---- asyncio.Protocol ---------------------------------------------
    @property
    def config(self):
        """Read the *live* snapshot, not the one captured at accept time.

        A HOT-W reload swaps ``Server.config``; a connection that outlives the
        reload must serve its next requests with the new timeouts and limits,
        which is exactly what the HOT-W class promises.
        """
        return self.server.config

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        self._loop = asyncio.get_running_loop()
        try:
            self._secure = transport.get_extra_info("ssl_object") is not None
        except (AttributeError, NotImplementedError):  # pragma: no cover
            self._secure = False
        self._connected_at = time.monotonic()
        try:
            transport.set_write_buffer_limits(high=_HIGH_WATERMARK)
        except (AttributeError, NotImplementedError):  # pragma: no cover
            pass
        if self.server.at_capacity:
            # Answer before parsing: the client is already here and a reset
            # would tell it less than a 503 with Retry-After does.
            self._rejected = True
            self.server.note_rejected("max_connections")
            self._reject_early(503, b"Server at capacity", retry_after=True)
            return
        self.parser = create_parser(self.config)
        self._arm_timer(self.config.header_timeout, self._on_header_timeout)
        self.metrics.counter(
            "keel_connections_total", "Accepted connections", ("proto",)
        ).inc(proto="http/1.1")
        self.metrics.gauge("keel_connections_active", "Open connections").inc()
        self.server._register(self)

    def data_received(self, data: bytes) -> None:
        if self._websocket is not None:
            # After the 101 this socket is a frame stream. The HTTP parser must
            # never see these bytes - it would read a frame header as a request
            # line and answer 400 in the middle of a WebSocket conversation.
            self._websocket.feed(data)
            return
        if self._closed or self.parser is None:
            return
        if not self._processing and self._requests > 0 and self._cycle is None:
            # First bytes of a subsequent request: switch from the idle
            # timeout to the stricter header timeout.
            self._arm_timer(self.config.header_timeout, self._on_header_timeout)
        self.parser.feed_data(data)
        self._data_event.set()
        self._ensure_processing()

    def eof_received(self) -> bool:
        if self._websocket is not None:
            self._websocket.feed_eof()
            return False
        if self.parser is not None and not self._closed:
            self.parser.feed_data(b"")
            # An idle connection has no pump waiting for _data_event. Consume
            # EOF now so the socket releases its slot before the idle timeout.
            self._ensure_processing()
        self._data_event.set()
        # Half-close is a TCP concept. Over TLS asyncio ignores a True return and
        # logs a warning, so say "close after EOF" instead of pretending.
        return not self._secure

    def connection_lost(self, exc: Exception | None) -> None:
        if self._requests == 0 and self._draining:
            # Worth a line: it means a connection was closed while its worker
            # was draining and it never served anything.
            log.debug("connection closed while draining before any request: %r", exc)
        self._closed = True
        self._cancel_timer()
        if self._websocket is not None:
            # Unblocks the session's pending receive() with a disconnect.
            self._websocket.feed_eof()
        self.disconnected.set()
        self._data_event.set()
        # A writer parked in drain() would otherwise never be woken: the loop
        # stops calling resume_writing() once the connection is gone, so the
        # application (and its thread) would wait forever.
        self._write_paused = False
        self._write_resumed.set()
        if self._rejected:
            # It was never counted as an open connection; see connection_made.
            return
        duration = time.monotonic() - self._connected_at
        self.metrics.gauge("keel_connections_active", "Open connections").dec()
        self.metrics.histogram(
            "keel_connection_duration_seconds",
            "Connection lifetime",
            ("proto",),
        ).observe(duration, proto="http/1.1")
        self.server._unregister(self)

    def pause_writing(self) -> None:
        self._write_paused = True
        self._write_resumed.clear()

    def resume_writing(self) -> None:
        self._write_paused = False
        self._write_resumed.set()

    # ---- public surface used by writer/cycle --------------------------
    @property
    def keep_alive(self) -> bool:
        return self._keep_alive and not self._closed and not self._draining

    @property
    def inflight(self) -> int:
        """Requests currently being handled on this connection."""
        return self._inflight

    @property
    def draining(self) -> bool:
        return self._draining

    @property
    def http_version(self) -> str:
        """Version of the request currently being served (for response framing)."""
        return self._http_version

    @property
    def scheme(self) -> str:
        if self.transport is None:
            return "http"
        try:
            if self.transport.get_extra_info("ssl_object") is not None:
                return "https"
        except (AttributeError, NotImplementedError):  # pragma: no cover
            pass
        return "http"

    def write(self, data: bytes) -> None:
        if not data:
            return
        if self._closed or self.transport is None or self.transport.is_closing():
            raise ClientDisconnected("connection closed")
        try:
            self.transport.write(data)
        except Exception as exc:  # pragma: no cover - transport level
            self.abort()
            raise ClientDisconnected(str(exc)) from exc

    async def drain(self) -> None:
        if self._closed:
            raise ClientDisconnected("connection closed")
        if self._write_paused:
            self._write_resumed.clear()
            timeout = self.config.send_timeout
            try:
                if timeout and timeout > 0:
                    await asyncio.wait_for(self._write_resumed.wait(), timeout)
                else:
                    await self._write_resumed.wait()
            except asyncio.TimeoutError:
                # The peer stopped reading while we had data for it. There is no
                # way to finish the response, and holding the buffer open is how
                # a slow client turns into a memory leak.
                self.metrics.counter(
                    "keel_send_timeout_total",
                    "Connections aborted because a write stalled",
                ).inc()
                self.abort()
                raise ClientDisconnected(f"send timed out after {timeout:.1f}s") from None
            if self._closed:
                raise ClientDisconnected("connection closed")

    async def wait_data(self) -> None:
        if self._closed:
            raise ClientDisconnected("connection closed")
        self._data_event.clear()
        await self._data_event.wait()
        if self._closed:
            raise ClientDisconnected("connection closed")

    async def wait_disconnect(self) -> None:
        await self.disconnected.wait()

    def mark_disconnected(self) -> None:
        self.disconnected.set()

    def close_after_response(self) -> None:
        """Keep-alive is not safe after this response (unread request body)."""
        self._keep_alive = False

    def pause_reading(self) -> None:
        if not self._reading_paused and self.transport is not None:
            self._reading_paused = True
            try:
                self.transport.pause_reading()
            except (AttributeError, NotImplementedError):  # pragma: no cover
                pass

    def resume_reading(self) -> None:
        if self._reading_paused and self.transport is not None:
            self._reading_paused = False
            try:
                self.transport.resume_reading()
            except (AttributeError, NotImplementedError):  # pragma: no cover
                pass

    def abort(self) -> None:
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.abort()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.close()

    def _reject_early(
        self, status: int, message: bytes, *, retry_after: bool = False
    ) -> None:
        """Answer and close before a parser exists.

        Only reachable from ``connection_made`` when an admission limit is
        already hit: no request has been parsed, so there is nothing to frame and
        the response is written by hand.
        """
        head = b"HTTP/1.1 %d %s\r\n" % (status, reason_phrase(status))
        head += b"content-type: text/plain; charset=utf-8\r\n"
        head += b"content-length: %d\r\n" % len(message)
        head += b"connection: close\r\n"
        if retry_after:
            head += b"retry-after: 1\r\n"
        head += b"\r\n"
        try:
            if self.transport is not None:
                self.transport.write(head + message)
        except Exception:  # pragma: no cover - transport already gone
            pass
        self._closed = True
        self._keep_alive = False
        self._cancel_timer()
        self.disconnected.set()
        if self.transport is not None and not self.transport.is_closing():
            self.transport.close()

    def retire_parser(self) -> None:
        """Finish current HTTP work under its original limits. Leave upgraded sockets alone."""
        if self._websocket is None:
            self.begin_drain()

    def begin_drain(self, *, idle_grace: float = 0.0) -> None:
        """Stop taking new requests; finish what is already here."""
        self._draining = True
        self._keep_alive = False
        if self._websocket is not None:
            # A WebSocket has no "request to finish": closing it with 1001 is
            # the only graceful action, and the session unblocks its own
            # application with a disconnect.
            self._websocket.request_close()
            return
        if self._cycle is not None or self._processing:
            return
        if idle_grace > 0:
            # The connection may have been accepted microseconds ago with a
            # request still on the wire. Closing now would turn that request
            # into a connection reset; giving it a moment costs nothing and is
            # the difference between a clean reload and a dropped request.
            self._arm_timer(idle_grace, self._on_drain_idle)
            return
        self.close()

    def _on_drain_idle(self) -> None:
        self._timer = None
        if self._cycle is None and not self._processing:
            self.close()

    # ---- request pump --------------------------------------------------
    def _ensure_processing(self) -> None:
        if self._processing or self._closed:
            return
        if self._task is not None and not self._task.done():
            return
        self._task = self._loop.create_task(self._process())

    async def _process(self) -> None:
        if self._processing:
            return
        self._processing = True
        try:
            while not self._closed:
                event = self.parser.next_event()
                if event is NEED_DATA:
                    break
                if event is PAUSED:
                    if self.parser.can_recycle():
                        self.parser.start_next_cycle()
                        if self._draining:
                            break
                        self._arm_timer(self.config.idle_timeout, self._on_idle_timeout)
                        continue
                    break
                if isinstance(event, ParseError):
                    self._fail(event.status, event.message)
                    break
                if isinstance(event, ConnectionClosed):
                    self.close()
                    break
                if isinstance(event, (BodyChunk, BodyComplete)):
                    # Leftover body from a request we answered early. Discard a
                    # bounded amount so the connection can be reused; beyond
                    # that, closing is cheaper than buffering.
                    if isinstance(event, BodyChunk):
                        self._drained += len(event.data)
                    if self._drained > self.config.max_drain_bytes:
                        self.close()
                        break
                    continue
                if isinstance(event, Header):
                    continue
                if isinstance(event, RequestStart):
                    keep = await self._handle_request(event)
                    if self._closed:
                        break
                    if not keep:
                        self.close()
                        break
                    continue
        except asyncio.CancelledError:  # pragma: no cover - shutdown path
            raise
        except Exception:  # pragma: no cover - defensive
            log.exception("unhandled error in connection pump")
            self.abort()
        finally:
            self._processing = False

    async def _read_head(self) -> tuple[list[tuple[bytes, bytes]], HeadersComplete] | None:
        headers: list[tuple[bytes, bytes]] = []
        while True:
            event = self.parser.next_event()
            if isinstance(event, Header):
                headers.append((event.name, event.value))
                continue
            if isinstance(event, HeadersComplete):
                return headers, event
            if event is NEED_DATA:
                try:
                    await self.wait_data()
                except ClientDisconnected:
                    return None
                continue
            if isinstance(event, ParseError):
                self._fail(event.status, event.message)
                return None
            self._fail(400, "Malformed request")
            return None

    async def _handle_request(self, start: RequestStart) -> bool:
        head = await self._read_head()
        if head is None:
            return False
        headers, complete = head
        if start.target.startswith((b"h", b"H")) and start.target[:8].lower().startswith(
            (b"http://", b"https://")
        ):
            # Absolute-form uses the target authority, including for routing.
            try:
                url = urlsplit(start.target)
                if not url.hostname or url.username is not None or url.fragment:
                    raise ValueError
                _ = url.port  # validate the optional port
            except ValueError:
                self._fail(400, "Invalid absolute request target")
                return False
            target = (url.path or b"/") + (b"?" + url.query if url.query else b"")
            start = RequestStart(start.method, target, start.http_version)
            headers = [(k, v) for k, v in headers if k.lower() != b"host"]
            headers.append((b"host", url.netloc))
        self._cancel_timer()
        self._requests += 1
        self._drained = 0
        self._keep_alive = complete.keep_alive and not self._draining

        self._http_version = start.http_version
        # Only access records consume this ID. Avoid a system RNG call for
        # every request when logging is disabled.
        self._request_id = (
            self._resolve_request_id(headers) if self.server.access is not None else ""
        )
        # Reset per request: a keep-alive connection can serve several mounts,
        # and a stale name would mislabel both the metrics and the access line.
        self._app_name = ""
        if self.config.max_body_size is not None:
            for name, value in headers:
                if name == b"content-length" and int(value) > self.config.max_body_size:
                    await self._refuse(start, 413, b"request body exceeds limit", phase="body")
                    return False
        mount = self._resolve_mount(start, headers)
        if mount is _NO_MATCH:
            # The router owns the 404: an application must never be asked about
            # a path it did not claim.
            await self._not_found(start)
            return self._keep_alive

        if mount is not None and mount is not _NO_MATCH:
            self._app_name = mount.spec.name

        if is_websocket_upgrade(headers):
            # Checked before the response writer exists: this request may stop
            # being HTTP entirely, and then there is no cycle to finish.
            await self._handle_websocket(start, headers, mount)
            return False

        limit = self.config.max_inflight
        if limit > 0 and self.server.inflight >= limit:
            # Shed before the application is invoked: queueing here would only
            # turn a fast 503 into a slow timeout with the client still waiting.
            await self._refuse(
                start, 503, b"Too many requests in flight", retry_after=True
            )
            return False
        writer = ResponseWriter(self, head_request=start.method == b"HEAD")
        cycle = RequestCycle(
            self,
            start,
            headers,
            writer,
            expect_continue=complete.expect_continue,
            mount=mount,
        )
        self._cycle = cycle
        self._inflight += 1
        self.server.note_inflight(1)
        started = time.monotonic()
        try:
            await self._run_app(cycle)
        except _RequestTimedOut:
            cycle.timed_out = True
            cycle.close_after_response()
            self._http_errors().inc(code="500", phase="app")
            log.warning("request timed out after %.1fs", self.config.request_timeout or 0)
        except RequestBodyError as exc:
            if writer.headers_sent:
                self.abort()
            else:
                # A parser may already be in its error state. Use the same
                # independent error framing as a failure while reading headers.
                writer.status = exc.status
                writer.bytes_sent = self._fail(
                    exc.status, str(exc), phase="body", head_only=writer.head_request
                )
        except ClientDisconnected:
            self._client_disconnects().inc(phase="app")
            # A TLS write can fail before connection_lost marks us closed.
            self.close()
        except Exception:
            if writer.headers_sent and not writer.finished:
                self.abort()
            log.exception("application raised")
            self._http_errors().inc(code="500", phase="app")
        finally:
            self._inflight -= 1
            self.server.note_inflight(-1)
            # An interrupted response has no final length to validate, and
            # no transport on which to send a fallback 500.
            if not self._closed:
                try:
                    await cycle.finish()
                except Exception:  # pragma: no cover - best effort
                    self.abort()
            self._cycle = None
            self._record_request(start, cycle.status, cycle.writer.bytes_sent, started)

        if self._closed or self._draining:
            return False
        if self._keep_alive:
            self._arm_timer(self.config.idle_timeout, self._on_idle_timeout)
        return self._keep_alive

    async def _run_app(self, cycle: RequestCycle) -> None:
        coro = cycle.adapter.handle(cycle)
        timeout = self.config.request_timeout
        if not timeout or timeout <= 0:
            await coro
            return
        task = self._loop.create_task(coro)
        done, pending = await asyncio.wait({task}, timeout=timeout)
        if pending:
            task.cancel()
            task.add_done_callback(_consume_task)
            raise _RequestTimedOut
        task.result()

    def _resolve_request_id(self, headers) -> str:
        """Correlate this request with the caller's logs when it asks us to."""
        if not self.config.trust_request_id:
            return new_request_id()
        for name, value in headers:
            if name.lower() == b"x-request-id":
                candidate = value.decode("latin-1").strip()
                # Bounded and printable: an id ends up in log lines, and a raw
                # header must not be able to inject newlines or blow up a line.
                if 0 < len(candidate) <= 200 and candidate.isprintable():
                    return candidate
                break
        return new_request_id()

    # ---- websocket ------------------------------------------------------
    async def _handle_websocket(self, start: RequestStart, headers, mount) -> None:
        """Run one WebSocket session to completion.

        Everything before the 101 can still be refused with an ordinary HTTP
        response, which is why the handshake is validated here rather than in
        the session: a 400 with a reason is more useful to a client than a
        socket that closes for unknown reasons.
        """
        adapter = mount.adapter if mount is not None else self.server.adapter
        if not self.config.websocket:
            self._websocket_rejected("disabled")
            await self._refuse(start, 400, b"WebSocket support is disabled")
            return
        if adapter is None or not getattr(adapter, "supports_websocket", False):
            # WSGI: PEP 3333 cannot hand the socket to the application, and
            # answering 101 without one would leave a dead connection.
            self._websocket_rejected("wsgi")
            await self._refuse(
                start, 400, b"WebSocket is not supported by this application"
            )
            return
        try:
            handshake = parse_handshake(start.method, start.http_version, headers)
        except HandshakeError as exc:
            self._websocket_rejected("handshake")
            await self._refuse(
                start,
                exc.status,
                exc.message.encode("utf-8", "replace"),
                extra=exc.headers,
            )
            return

        session = WebSocketSession(
            self, start, headers, mount, handshake, adapter=adapter
        )
        self._websocket = session
        self.metrics.counter(
            "keel_websocket_connections_total", "WebSocket sessions started"
        ).inc()
        self.metrics.gauge(
            "keel_websocket_connections_active", "Open WebSocket sessions"
        ).inc()
        started = time.monotonic()
        result = None
        try:
            result = await session.run()
        finally:
            # Cleared before the access line so a scrape during teardown does
            # not count the session twice.
            self._websocket = None
            self.metrics.gauge(
                "keel_websocket_connections_active", "Open WebSocket sessions"
            ).dec()
            if result is not None:
                self._record_websocket(start, result, time.monotonic() - started)

    def _websocket_rejected(self, reason: str) -> None:
        self.metrics.counter(
            "keel_websocket_rejected_total",
            "Upgrade requests refused before the session started",
            ("reason",),
        ).inc(reason=reason)

    def _record_websocket(self, start: RequestStart, result, duration: float) -> None:
        self.metrics.counter(
            "keel_websocket_closed_total",
            "WebSocket sessions finished, by close code",
            ("code",),
        ).inc(code=str(result.close_code))
        access = self.server.access
        if access is None:
            return
        peer = None
        if self.transport is not None:
            try:
                peer = self.transport.get_extra_info("peername")
            except (AttributeError, NotImplementedError):  # pragma: no cover
                peer = None
        access.record(
            method=start.method.decode("ascii", "replace"),
            path=start.target.partition(b"?")[0].decode("latin-1"),
            # A session is one request that lasted as long as the conversation:
            # 101 is what the client got, and the duration is the point.
            status=result.status,
            duration=duration,
            bytes_sent=result.bytes_sent,
            route=self._app_name or _ROUTE_OTHER,
            client=str(peer[0]) if isinstance(peer, tuple) else None,
            proto=f"HTTP/{start.http_version}",
            request_id=self._request_id,
            app=self._app_name,
        )

    # ---- routing -------------------------------------------------------
    def _resolve_mount(self, start: RequestStart, headers) -> object:
        router = self.server.router
        if router is None:
            return None
        raw_path = start.target.partition(b"?")[0]
        path = unquote_to_bytes(raw_path).decode("utf-8", "surrogateescape")
        host = None
        for name, value in headers:
            if name.lower() == b"host":
                host = value.decode("latin-1")
                break
        mount = router.match(host, path)
        return mount if mount is not None else _NO_MATCH

    async def _not_found(self, start: RequestStart) -> None:
        await self._refuse(start, 404, b"Not Found", count_error=False)

    async def _refuse(
        self,
        start: RequestStart,
        status: int,
        body: bytes,
        *,
        retry_after: bool = False,
        extra=(),
        count_error: bool = True,
        phase: str = "admission",
    ) -> None:
        """Answer a request the server itself handles, then close.

        Used for 404 (the router owns the decision) and for admission refusals
        (too many requests in flight). Always closes: a refused request may have
        an unread body, and reusing the connection would feed those bytes to the
        parser as a new request.
        """
        started = time.monotonic()
        if count_error:
            self._http_errors().inc(code=str(status), phase=phase)
        head = (
            b"HTTP/1.1 %d %s\r\n" % (status, reason_phrase(status))
            + b"content-type: text/plain; charset=utf-8\r\n"
            + b"content-length: %d\r\n" % len(body)
        )
        if retry_after:
            head += b"retry-after: 1\r\n"
        for name, value in extra:
            if b"\r" in value or b"\n" in value:
                continue  # derived from the request, but never trusted blindly
            head += name + b": " + value + b"\r\n"
        if self.server.config.server_header:
            head += b"server: " + self.server.config.server_header.encode("latin-1") + b"\r\n"
        head += b"date: " + http_date() + b"\r\n"
        head += b"connection: close\r\n\r\n"
        try:
            self.write(head if start.method == b"HEAD" else head + body)
        except ClientDisconnected:
            self.close()
            return
        self._keep_alive = False
        self._record_request(start, status, 0 if start.method == b"HEAD" else len(body), started)
        self.close()

    # ---- error paths ---------------------------------------------------
    def _fail(
        self, status: int, message: str, *, phase: str = "parse", head_only: bool = False
    ) -> int:
        if self._closed:
            return 0
        self._http_errors().inc(code=str(status), phase=phase)
        body = message.encode("utf-8", "replace")[:512]
        head = (
            f"HTTP/1.1 {status} {reason_phrase(status).decode('latin-1')}\r\n"
            f"content-type: text/plain; charset=utf-8\r\n"
            f"content-length: {len(body)}\r\n"
            f"connection: close\r\n\r\n"
        ).encode("latin-1")
        try:
            self.write(head if head_only else head + body)
        except ClientDisconnected:
            self.close()
            return 0
        self._keep_alive = False
        self.close()
        return 0 if head_only else len(body)

    def _on_header_timeout(self) -> None:
        self._timer = None
        if self._closed or self._cycle is not None:
            return
        self._fail(408, "Request header timeout")

    def _on_idle_timeout(self) -> None:
        self._timer = None
        if self._closed or self._cycle is not None:
            return
        self.close()

    # ---- timers and metrics -------------------------------------------
    def _arm_timer(self, seconds: float, callback) -> None:
        self._cancel_timer()
        if seconds and seconds > 0 and not self._closed:
            self._timer = self._loop.call_later(seconds, callback)

    def _cancel_timer(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _record_request(
        self, start: RequestStart, status: int, bytes_sent: int, started: float
    ) -> None:
        method = start.method.decode("ascii", "replace")
        duration = time.monotonic() - started
        #: The mount name is the finest-grained route the server itself knows:
        #: once a framework owns the request, its internal routes are opaque, and
        #: inventing a path label here would be unbounded cardinality. A single
        #: application (no router) is `__default__`.
        route = self._app_name or _ROUTE_OTHER
        self.metrics.counter(
            "keel_requests_total",
            "HTTP requests",
            ("method", "route", "status"),
        ).inc(method=method, route=route, status=f"{status // 100}xx")
        self.metrics.histogram(
            "keel_request_duration_seconds",
            "Request duration",
            ("method", "route"),
        ).observe(duration, method=method, route=route)
        access = self.server.access
        if access is not None:
            path_bytes = start.target.partition(b"?")[0]
            peer = None
            if self.transport is not None:
                try:
                    peer = self.transport.get_extra_info("peername")
                except (AttributeError, NotImplementedError):  # pragma: no cover
                    peer = None
            access.record(
                method=method,
                path=path_bytes.decode("latin-1"),
                status=status,
                duration=duration,
                bytes_sent=bytes_sent,
                route=route,
                client=str(peer[0]) if isinstance(peer, tuple) else None,
                proto=f"HTTP/{start.http_version}",
                request_id=self._request_id,
                app=self._app_name,
            )

    def _http_errors(self):
        return self.metrics.counter(
            "keel_http_errors_total", "Server-generated error responses", ("code", "phase")
        )

    def _client_disconnects(self):
        return self.metrics.counter(
            "keel_client_disconnect_total", "Client disconnects", ("phase",)
        )


def _consume_task(task: asyncio.Task) -> None:
    if task.cancelled():
        return
    try:
        task.exception()
    except Exception:  # pragma: no cover
        pass
