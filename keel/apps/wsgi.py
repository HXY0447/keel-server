"""PEP 3333 adapter.

The shape of this file follows the constraint that makes WSGI hard inside an
async server: the application owns a *thread*, the socket belongs to the *loop*,
and neither may block on the other. Everything else is bookkeeping.

One request, end to end::

    loop                                thread (pool)
    ----                                -------------
    build environ (input stream)
    submit(app)  ---------------------> app(environ, start_response)
    pump body    <--- body pipe ------  environ["wsgi.input"].read()
    write head   <--- output bridge --  start_response()
    write+drain  <--- credit window --  yield chunk
    finish       <--- END ------------  iterable.close()

Errors are the interesting part, and they are all treated the same way: a
response that has not started can still become a clean 500; one that already
started can only be aborted, because the framing state is gone.
"""

from __future__ import annotations

import asyncio
import threading
import time
from typing import Any
from urllib.parse import unquote_to_bytes

from keel.apps.pool import BoundedExecutor, PoolSaturated
from keel.apps.wsgi_input import DEFAULT_WINDOW, BodyPipe, WSGIInputStream
from keel.apps.wsgi_output import (
    ClientGone,
    FileWrapper,
    OutputBridge,
    WSGIResponder,
)
from keel.errors import ClientDisconnected, RequestBodyTimeout
from keel.log import get_logger

log = get_logger("apps.wsgi")

_CONTENT_TYPE = b"content-type"
_CONTENT_LENGTH = b"content-length"
_TRANSFER_ENCODING = b"transfer-encoding"
#: How long the server will spend throwing away an unread body before it gives
#: up and closes the connection instead.
_DRAIN_DEADLINE = 1.0


class WSGIAdapter:
    interface = "wsgi"
    #: PEP 3333 has no way to surrender the socket, so a WSGI mount cannot host
    #: a WebSocket. The connection layer answers 400 for an upgrade request that
    #: lands on one, instead of calling the application with a normal request.
    supports_websocket = False

    def __init__(self, app, config, metrics=None, *, recycle=None) -> None:
        if not callable(app):
            raise TypeError(f"WSGI application is not callable: {app!r}")
        self.app = app
        self.config = config
        self.metrics = metrics
        self._recycle = recycle
        self._pool: BoundedExecutor | None = None
        self._active = 0
        self._started = False

    # ---- lifecycle -----------------------------------------------------
    async def startup(self) -> None:
        if self._started:
            return
        threads = max(1, int(self.config.threads or 1))
        self._pool = BoundedExecutor(
            threads,
            int(self.config.wsgi_queue_limit),
            name="keel-wsgi",
        )
        self._started = True
        self._update_gauges()
        log.debug(
            "wsgi thread pool ready (threads=%d, queue_limit=%d)",
            threads,
            self.config.wsgi_queue_limit,
        )

    async def shutdown(self) -> None:
        if self._pool is not None:
            # Not waited on: the connection drain already gave every in-flight
            # request its budget, and blocking the loop here would defeat it.
            self._pool.shutdown(wait=False)
        self._started = False

    def supports_lifespan(self) -> bool:
        return False

    @property
    def saturated(self) -> bool:
        """True when every WSGI thread is busy.

        Reported in the heartbeat so the master can see the thread pool as the
        bottleneck - a worker with 8/8 threads running and no requests queued
        looks perfectly healthy from the outside otherwise.
        """
        pool = self._pool
        return pool is not None and pool.running >= pool.max_workers

    # ---- request -------------------------------------------------------
    async def handle(self, cycle) -> None:
        pool = self._pool
        if pool is None:  # pragma: no cover - Server always calls startup()
            raise RuntimeError("WSGIAdapter.handle() before startup()")

        loop = asyncio.get_running_loop()
        bridge = OutputBridge(loop)
        pipe = BodyPipe(loop, window=DEFAULT_WINDOW, on_first_read=None)
        has_body = _has_body(cycle.headers)
        responder = WSGIResponder(
            bridge, head_request=cycle.request.method == b"HEAD"
        )
        environ = self.build_environ(cycle, pipe)
        state = _TaskState()
        declared = _declared_length(cycle.headers)
        if declared is not None and declared > int(self.config.max_drain_bytes):
            # Too big to throw away later: say so before the head is written,
            # so the client is not invited to reuse the connection.
            cycle.close_after_response()

        pump_task: asyncio.Task | None = None

        def start_pump() -> None:
            """Schedule the body pump from the worker thread."""
            nonlocal pump_task
            if pump_task is not None:
                return
            # create_task() must not be called from another thread: without the
            # thread-safe hop the loop is never woken and the application waits
            # for a body nobody is reading.
            try:
                loop.call_soon_threadsafe(_spawn)
            except RuntimeError:  # pragma: no cover - loop already closed
                pass

        def _spawn() -> None:
            nonlocal pump_task
            if pump_task is None:
                pump_task = loop.create_task(self._pump_body(cycle, pipe))

        if has_body:
            # The body is only pulled when the application asks for it, so a
            # request it ignores costs nothing and 100-continue stays lazy.
            pipe.set_on_first_read(start_pump)
        else:
            pipe.feed_eof()

        try:
            pool.submit(self._thread_main, responder, environ, bridge, state)
        except PoolSaturated as exc:
            log.warning("wsgi pool saturated, shedding request: %s", exc)
            pipe.feed_abort()
            if self.metrics is not None:
                self.metrics.counter(
                    "keel_wsgi_pool_saturated_total",
                    "Requests shed because the pool was full",
                ).inc()
            await self._send_error(
                cycle,
                503,
                b"Service Unavailable",
                extra=[(b"retry-after", b"1")],
            )
            cycle.close_after_response()
            self._update_gauges()
            return

        self._active += 1
        try:
            completed = await self._drive(cycle, bridge)
        except asyncio.CancelledError:
            bridge.abort()
            self._note_abandoned(pool, state)
            raise
        except BaseException:
            bridge.abort()
            self._note_abandoned(pool, state)
            raise
        finally:
            self._active -= 1
            if not pipe.fully_consumed():
                pipe.feed_abort()
            if pump_task is not None:
                pump_task.cancel()
                await asyncio.gather(pump_task, return_exceptions=True)
            self._update_gauges()

        if not completed:
            # The loop gave up on this response (timeout, disconnect, drain).
            cycle.writer.abort()
            return

        error = bridge.error
        if error is not None:
            self._note_abandoned(pool, state)
            if not cycle.writer.headers_sent:
                await self._send_error(cycle, 500, b"Internal Server Error")
            else:
                cycle.writer.abort()
            raise error

        if not bridge.head_queued:
            log.error("WSGI application returned without calling start_response()")
            await self._send_error(cycle, 500, b"Internal Server Error")
            return

        await cycle.end_response()

        if not pipe.fully_consumed():
            # Whatever the application left behind is still in flight. Reading it
            # and throwing it away is what keeps a keep-alive connection usable;
            # if it is too big (or the client stalls) the connection must close,
            # because those bytes would otherwise be parsed as a new request.
            drained = await self._discard_remaining(pipe, start_pump)
            if not drained:
                cycle.close_after_response()

        self._maybe_recycle(pool)

    async def _drive(self, cycle, bridge) -> bool:
        def on_head(status: int, headers) -> None:
            cycle.start_response(status, headers)

        async def on_body(chunk: bytes) -> None:
            await cycle.write_body(chunk, more=True)

        return await bridge.pump(on_head, on_body)

    # ---- body pump -----------------------------------------------------
    async def _discard_remaining(self, pipe: BodyPipe, start_pump) -> bool:
        """Consume an unread request body so keep-alive stays safe.

        Bounded twice: by ``max_drain_bytes`` and by a short deadline, because
        the client may still be uploading. Giving up means closing the
        connection instead of buffering somebody else's mistake.
        """
        if pipe.fully_consumed():
            return True
        start_pump()
        loop = asyncio.get_running_loop()
        budget = int(self.config.max_drain_bytes)
        deadline = loop.time() + _DRAIN_DEADLINE
        dropped = 0
        while dropped < budget:
            dropped += pipe.discard(budget - dropped)
            if pipe.at_eof():
                return True
            if loop.time() >= deadline:
                break
            await asyncio.sleep(0.005)
        return pipe.at_eof()

    async def _pump_body(self, cycle, pipe: BodyPipe) -> None:
        try:
            while True:
                message = await cycle.receive()
                if message["type"] == "http.disconnect":
                    pipe.feed_abort()
                    return
                body = message.get("body", b"")
                if body:
                    await pipe.feed(body)
                if not message.get("more_body", False):
                    pipe.feed_eof()
                    return
        except asyncio.CancelledError:
            pipe.feed_abort()
            raise
        except RequestBodyTimeout as exc:
            # A stalled upload. The response head may already be owned by the
            # application thread (it can call start_response before reading), so
            # a 408 cannot be injected safely from here - closing the connection
            # is the honest signal, and it unparks the thread's blocking read.
            log.warning("%s; closing the connection", exc)
            pipe.feed_abort()
            if not cycle.writer.headers_sent:
                cycle.writer.abort()
        except ClientDisconnected:
            pipe.feed_abort()
        except Exception:  # pragma: no cover - defensive
            log.exception("failed while reading the request body")
            pipe.feed_abort()

    # ---- worker thread -------------------------------------------------
    def _thread_main(self, responder, environ, bridge, state) -> None:
        error: BaseException | None = None
        try:
            result = self.app(environ, responder.start_response)
            responder.send(result)
        except ClientGone:
            error = None  # the loop aborted us; not an application error
        except ClientDisconnected:
            error = None
        except BaseException as exc:
            error = exc
        finally:
            abandoned = state.finish()
            if abandoned and self._pool is not None:
                self._pool.thread_finished_after_abandon()
            try:
                bridge.finish(error)
            except Exception:  # pragma: no cover - loop already gone
                pass

    # ---- helpers -------------------------------------------------------
    def _note_abandoned(self, pool: BoundedExecutor, state: "_TaskState") -> None:
        if state.abandon():
            pool.note_abandoned()
            log.error(
                "abandoned a WSGI thread that has not returned yet "
                "(abandoned=%d/%d)",
                pool.abandoned,
                pool.max_workers,
            )

    def _maybe_recycle(self, pool: BoundedExecutor) -> None:
        """Replace the worker when abandoned threads have eaten the pool.

        A Python thread cannot be cancelled. When half the pool is occupied by
        requests the loop already gave up on, the only reliable recovery is a
        fresh process - the supervisor restarts it.
        """
        abandoned = pool.abandoned
        if abandoned * 2 < pool.max_workers or self._recycle is None:
            return
        log.error(
            "%d/%d WSGI threads are abandoned; asking to be replaced",
            abandoned,
            pool.max_workers,
        )
        self._recycle(abandoned, pool.max_workers)

    async def _send_error(self, cycle, status: int, body: bytes, *, extra=()) -> None:
        headers = [
            (b"content-type", b"text/plain; charset=utf-8"),
            (b"content-length", b"%d" % len(body)),
        ]
        headers.extend(extra)
        try:
            if cycle.writer.headers_sent:
                cycle.writer.abort()
                return
            cycle.start_response(status, headers)
            await cycle.write_body(body, more=False)
        except Exception:  # pragma: no cover - connection already gone
            cycle.writer.abort()

    def _update_gauges(self) -> None:
        pool = self._pool
        if pool is None or self.metrics is None:
            return
        self.metrics.gauge(
            "keel_wsgi_threads_active", "WSGI worker threads running requests"
        ).set(pool.running)
        self.metrics.gauge(
            "keel_wsgi_threads_abandoned", "WSGI threads abandoned by their request"
        ).set(pool.abandoned)

    # ---- environ -------------------------------------------------------
    def build_environ(self, cycle, pipe: BodyPipe) -> dict[str, Any]:
        request = cycle.request
        scope = cycle.scope
        raw_path, _, query = request.target.partition(b"?")
        # PEP 3333 wants a str that survives a latin-1 round trip; decoding as
        # UTF-8 here would break frameworks that re-encode and then decode.
        path_info = unquote_to_bytes(raw_path).decode("latin-1")
        script_name = cycle.root_path or ""
        if script_name and (
            path_info == script_name or path_info.startswith(script_name + "/")
        ):
            path_info = path_info[len(script_name) :] or "/"

        environ: dict[str, Any] = {
            "REQUEST_METHOD": request.method.decode("ascii", "replace"),
            "SCRIPT_NAME": script_name,
            "PATH_INFO": path_info,
            "QUERY_STRING": query.decode("latin-1"),
            "RAW_URI": request.target.decode("latin-1"),
            "REQUEST_URI": request.target.decode("latin-1"),
            "SERVER_PROTOCOL": f"HTTP/{request.http_version}",
            "wsgi.version": (1, 0),
            "wsgi.url_scheme": scope.get("scheme", "http"),
            "wsgi.input": WSGIInputStream(pipe),
            "wsgi.errors": _ErrorStream(),
            "wsgi.multithread": int(self.config.threads or 1) > 1,
            "wsgi.multiprocess": self.config.workers > 1,
            "wsgi.run_once": False,
            "wsgi.file_wrapper": FileWrapper,
        }

        seen: set[str] = set()
        chunked = False
        for name, value in cycle.headers:
            lowered = name.lower()
            if lowered == _TRANSFER_ENCODING:
                chunked = True
                continue
            if lowered == _CONTENT_TYPE:
                environ["CONTENT_TYPE"] = value.decode("latin-1")
                continue
            if lowered == _CONTENT_LENGTH:
                environ["CONTENT_LENGTH"] = value.decode("latin-1")
                continue
            key = "HTTP_" + lowered.replace(b"-", b"_").decode("latin-1").upper()
            text = value.decode("latin-1")
            if key in seen:
                # Duplicates are legal on the wire but the CGI mapping has one
                # slot, so join them the way every gateway does.
                environ[key] = f"{environ[key]}, {text}"
                continue
            seen.add(key)
            environ[key] = text

        if chunked and "CONTENT_LENGTH" not in environ:
            # A chunked body has no length to put in CONTENT_LENGTH, so the
            # framework cannot know where it ends. ``wsgi.input_terminated`` is
            # the Gunicorn/Waitress extension that says "read to EOF"; Django
            # and Werkzeug both honour it, and without it the body reads empty.
            environ["wsgi.input_terminated"] = True

        server = scope.get("server")
        client = scope.get("client")
        if isinstance(server, tuple) and len(server) == 2:
            environ["SERVER_NAME"] = str(server[0])
            environ["SERVER_PORT"] = str(server[1])
        elif self.config.uds:
            environ["SERVER_NAME"] = "localhost"
            environ["SERVER_PORT"] = ""
        else:
            environ["SERVER_NAME"] = self.config.host
            environ["SERVER_PORT"] = str(self.config.port)
        if isinstance(client, tuple) and len(client) == 2:
            environ["REMOTE_ADDR"] = str(client[0])
            environ["REMOTE_PORT"] = str(client[1])

        return environ


class _TaskState:
    """Coordination between the loop and its thread about abandonment."""

    __slots__ = ("_lock", "_done", "_abandoned")

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._done = False
        self._abandoned = False

    def finish(self) -> bool:
        """Called by the thread when it is about to return."""
        with self._lock:
            self._done = True
            return self._abandoned

    def abandon(self) -> bool:
        """Called by the loop when it stops waiting. True only once."""
        with self._lock:
            if self._done or self._abandoned:
                return False
            self._abandoned = True
            return True


class _ErrorStream:
    """``wsgi.errors``: where applications send their tracebacks."""

    __slots__ = ()

    def write(self, message: str) -> int:
        text = message.rstrip("\n")
        if text:
            log.error("%s", text)
        return len(message)

    def writelines(self, lines) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        pass

    def isatty(self) -> bool:
        return False

    def close(self) -> None:  # pragma: no cover - frameworks may call it
        pass


def _has_body(headers) -> bool:
    for name, value in headers:
        lowered = name.lower()
        if lowered == _CONTENT_LENGTH:
            try:
                return int(value) > 0
            except ValueError:
                return False
        if lowered == _TRANSFER_ENCODING:
            return True
    return False


def _declared_length(headers) -> int | None:
    for name, value in headers:
        if name.lower() == _CONTENT_LENGTH:
            try:
                return int(value)
            except ValueError:
                return None
    return None


__all__ = ["WSGIAdapter"]
