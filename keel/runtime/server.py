"""Worker-side server: asyncio listener + connection bookkeeping.

``Server`` owns the event loop side of a worker: the accept loop, the connection
set, and the shutdown sequence. It deliberately does *not* create the listening
socket when it runs under supervision - the master binds once and every worker
inherits the descriptor, so ``listener=`` is how a supervised worker gets its
socket. Standalone mode (``workers == 1``, no supervisor) still binds its own.

Windows can associate a socket with only one completion port. A dedicated
thread accepts on the shared listener, keeping it out of every worker's IOCP.
A standalone listener belongs to one loop, so it can use AcceptEx directly.
Both paths drain pending connections in batches and adopt each one through
``loop.connect_accepted_socket()``.
"""

from __future__ import annotations

import asyncio
import os
import select
import socket
import sys
import threading
import time
from typing import Any

from keel.apps.factory import build_adapter
from keel.net.tls import TlsBundle, tls_enabled
from keel.obs.access import AccessLogger
from keel.errors import BindError, ConfigError, ExitCode
from keel.log import get_logger
from keel.obs.registry import MetricsRegistry
from keel.protocol.http1 import HTTP1Protocol

log = get_logger("runtime.server")

#: Windows needs the acceptor thread (see the module docstring); POSIX
#: ``accept()`` on a shared non-blocking socket is reliable, and asyncio's own
#: accept loop has no thread hop.
_THREADED_ACCEPT = sys.platform == "win32"
#: Limit the work per accept callback so established connections get a turn.
_ACCEPT_BATCH = 64
#: How long the acceptor waits before retrying after a persistent error.
_ACCEPT_BACKOFF = 0.05


class Server:
    def __init__(
        self,
        config,
        app: Any,
        *,
        listener: socket.socket | tuple[socket.socket, ...] | None = None,
        worker_label: str | None = None,
        access=None,
    ) -> None:
        self.config = config
        self.app = app
        self.listener = listener
        self._extra_servers: list[asyncio.AbstractServer] = []
        self.metrics = MetricsRegistry()
        #: Name of the single application, if there is only one. Empty when a
        #: router is in charge (the matched mount's name is used per request).
        self.app_name = ""
        self._worker_label = worker_label
        # Built eagerly: a certificate that cannot be loaded is a startup error,
        # not something to discover on the first handshake.
        self.tls = TlsBundle(config) if tls_enabled(config) else None
        self.access = access if access is not None else self._build_access_logger(config)
        # A listener only exists when the process is a supervised worker: that
        # is the one case where dying is a recovery strategy (the master spawns
        # a replacement), so it also gates WSGI thread recycling.
        self.supervised = listener is not None
        self.router = None
        self.adapter = None
        self.lifespan = None
        if config.apps:
            from keel.apps.router import AppSpec, build_router

            specs = [
                AppSpec.from_config(index, raw)
                for index, raw in enumerate(config.apps)
            ]
            self.router = build_router(specs, self._adapter_for_spec)
        else:
            self.adapter, self.lifespan = build_adapter(
                app,
                config,
                metrics=self.metrics,
                recycle=self._recycle_worker if self.supervised else None,
            )
        self._connections: set[HTTP1Protocol] = set()
        #: Running total of requests being handled, across every connection.
        self._inflight = 0
        self._server: asyncio.AbstractServer | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_event: asyncio.Event | None = None
        self._started = False
        self._shutting_down = False
        self._forced_close = 0
        self._acceptor: threading.Thread | None = None
        self._acceptor_stop = threading.Event()
        self._accept_sockets: list[socket.socket] = []
        self._accept_tasks: list[asyncio.Task] = []
        self._adopting: set[asyncio.Task] = set()
        self._internal_server = None

    # ---- lifecycle -----------------------------------------------------
    async def start(self) -> None:
        if self._started:
            raise RuntimeError("server already started")
        if self.config.workers != 1 and self.listener is None:
            raise ConfigError(
                "a worker count above 1 requires the supervisor; "
                "use keel.api.run() or pass a shared listener"
            )
        self._stop_event = asyncio.Event()
        if self.router is not None:
            await self.router.startup()
        else:
            await self.adapter.startup()
            if self.lifespan is not None:
                await self.lifespan.startup()
        loop = asyncio.get_running_loop()
        try:
            self._server = await self._create_listener(loop)
        except OSError as exc:
            raise BindError(f"cannot bind {self.config.address}: {exc}") from exc
        self._started = True
        # Imported here, not at module scope: ``keel.runtime.__init__`` imports
        # this module, so a top-level import of a sibling would be circular.
        from keel.runtime.loop import loop_name

        log.info(
            "listening on %s (pid=%d, parser=%s, loop=%s)",
            self.config.address,
            _pid(),
            self.config.parser,
            loop_name(loop),
        )
        await self._start_internal()

    async def _start_internal(self) -> None:
        """Serve ``/metrics`` & co. when this process is the only one.

        Under supervision the master owns the endpoint because only it can see
        every worker; standalone there is nothing to aggregate, so the same
        paths are answered from this process instead of not existing at all.
        """
        cfg = self.config
        if self.supervised or not cfg.metrics_enabled:
            return
        bind = (cfg.metrics_bind or "").strip()
        if not bind or bind.lower() in ("off", "none"):
            return
        from keel.runtime.internal_ep import serve_internal_async

        try:
            self._internal_server = await serve_internal_async(
                bind,
                render=self.metrics.render_prometheus,
                ready=self._readyz,
                health=lambda: {
                    "status": "ok",
                    "pid": _pid(),
                    "workers": 1,
                    "connections": self.connections,
                },
                debug_state=(
                    self._debug_state if cfg.enable_debug_endpoints else None
                ),
            )
        except OSError as exc:
            log.warning(
                "cannot bind the internal endpoint on %s (%s); "
                "metrics will not be scraped",
                bind,
                exc,
            )
            return
        address = self._internal_server.sockets[0].getsockname()
        host, port = address[0], address[1]
        # Bracket an IPv6 literal: "::1:9100" reads as an IPv6 address, not as
        # a host/port pair.
        where = f"[{host}]:{port}" if ":" in str(host) else f"{host}:{port}"
        log.info("internal endpoint listening on %s", where)

    def _readyz(self) -> tuple[int, dict]:
        if self._shutting_down:
            return 503, {"status": "not ready", "mode": "in-process"}
        return 200, {"status": "ready", "mode": "in-process"}

    def _debug_state(self) -> dict:
        # Local import: see the note in ``start`` about the package cycle.
        from keel.runtime.loop import loop_name

        return {
            "pid": _pid(),
            "mode": "in-process",
            "connections": self.connections,
            "inflight": self.inflight,
            "interface": getattr(self.adapter, "interface", "unknown"),
            "loop": loop_name(asyncio.get_running_loop()),
            "workers": 1,
        }

    @property
    def ssl_context(self):
        return self.tls.context if self.tls is not None else None

    def _tls_kwargs(self) -> dict:
        """Keywords every ``create_server`` call needs when TLS is on."""
        if self.tls is None:
            return {}
        return {
            "ssl": self.tls.context,
            "ssl_handshake_timeout": self.config.tls_handshake_timeout,
        }

    async def _create_listener(self, loop: asyncio.AbstractEventLoop):
        cfg = self.config
        tls = self._tls_kwargs()
        if self.listener is not None:
            sockets = self.listener if isinstance(self.listener, tuple) else (self.listener,)
            if _THREADED_ACCEPT:
                # Never hand a socket that several processes call accept() on
                # to the event loop; see ``_start_acceptor_thread``. TLS is
                # applied per accepted connection in ``_adopt_connection``.
                self._loop = loop
                self._start_acceptor_thread(sockets)
                return None
            # Shared with the master and sibling workers. ``create_server``
            # takes ownership of the object but not of the bind.
            servers = []
            try:
                for sock in sockets:
                    servers.append(await loop.create_server(
                        self._factory, sock=sock, backlog=cfg.backlog, **tls
                    ))
            except BaseException:
                for server in servers:
                    server.close()
                raise
            self._extra_servers = servers[1:]
            return servers[0]
        if cfg.uds and cfg.fd is None:
            if tls:
                # A unix socket is already a local channel; encrypting it buys
                # nothing and asyncio cannot serve TLS over one.
                raise ConfigError("TLS cannot be combined with a unix socket")
            return await loop.create_unix_server(
                self._factory, path=cfg.uds, backlog=cfg.backlog
            )
        bind = (
            {"sock": socket.socket(fileno=cfg.fd)}
            if cfg.fd is not None
            else {"host": cfg.host, "port": cfg.port, "reuse_address": os.name != "nt"}
        )
        batch_accept = sys.platform == "win32" and isinstance(
            loop, asyncio.ProactorEventLoop
        )
        server = await loop.create_server(
            self._factory,
            backlog=cfg.backlog,
            start_serving=not batch_accept,
            **bind,
            **tls,
        )
        if batch_accept:
            # The proactor's built-in server posts one accept per loop turn.
            # Under load that lets a burst fill the backlog while established
            # clients keep the loop busy. Keep asyncio's address resolution
            # and binding, then drain pending accepts on owned duplicates.
            self._loop = loop
            try:
                for bound in server.sockets:
                    sock = bound.dup()
                    self._accept_sockets.append(sock)
                    sock.setblocking(False)
                    sock.listen(cfg.backlog)
                    self._accept_tasks.append(loop.create_task(self._accept_loop(sock)))
            except BaseException:
                await self._stop_accept_tasks()
                server.close()
                raise
        return server

    async def _accept_loop(self, sock: socket.socket) -> None:
        """Wait for the first connection with IOCP, then drain a ready batch."""
        assert self._loop is not None
        while not self._shutting_down:
            try:
                conn, _ = await self._loop.sock_accept(sock)
                self._adopt(conn)
                for _ in range(_ACCEPT_BATCH - 1):
                    conn, _ = sock.accept()
                    self._adopt(conn)
                # sock_accept() can complete synchronously on a busy socket.
                await asyncio.sleep(0)
            except (BlockingIOError, ConnectionResetError, ConnectionAbortedError):
                continue
            except OSError as exc:
                log.warning("accept failed: %s", exc)
                await asyncio.sleep(_ACCEPT_BACKOFF)
                continue

    async def _stop_accept_tasks(self) -> None:
        for task in self._accept_tasks:
            task.cancel()
        await asyncio.gather(*self._accept_tasks, return_exceptions=True)
        self._accept_tasks.clear()
        for sock in self._accept_sockets:
            sock.close()
        self._accept_sockets.clear()

    async def serve(self) -> None:
        await self.start()
        await self.wait_stopped()
        await self.shutdown()

    # ---- acceptor thread (shared listener on Windows) -------------------
    def _start_acceptor_thread(self, sockets: tuple[socket.socket, ...]) -> None:
        """Accept on a thread that is allowed to block.

        The loop must never be the one waiting inside ``accept()``: a shared
        listening socket on Windows can park that call indefinitely, and a
        parked loop thread stops heartbeats, DRAIN handling and every in-flight
        request with it. Blocking here costs one idle thread and nothing else,
        and a connection that another worker won costs a wakeup and a retry.
        """
        loop = self._loop
        assert loop is not None
        stop = self._acceptor_stop
        for listener in sockets:
            listener.setblocking(False)

        def adopt_batch(batch: list[socket.socket]) -> None:
            for conn in batch:
                self._adopt(conn)

        def accept_forever() -> None:
            while not stop.is_set():
                if self.at_capacity:
                    # Leave connections in the kernel backlog rather than accept
                    # them only to answer 503: the kernel already has a queue,
                    # and a worker that keeps accepting while saturated turns a
                    # connection flood into a spin loop.
                    stop.wait(0.01)
                    continue
                batch = []
                try:
                    readable, _, _ = select.select(sockets, [], [], 0.05)
                    for listener in readable:
                        for _ in range(_ACCEPT_BATCH):
                            if stop.is_set():
                                break
                            try:
                                conn, _addr = listener.accept()
                            except BlockingIOError:
                                break  # drained, possibly by another worker
                            batch.append(conn)
                except OSError as exc:
                    if not stop.is_set():
                        log.warning("accept failed: %s", exc)
                        stop.wait(_ACCEPT_BACKOFF)
                if not batch:
                    continue
                # Even while stopping, a connection already accepted must be
                # handed over: the client sent its request the moment the
                # handshake completed, and closing here is a reset for a request
                # that was never read. Adoption marks it for draining, so it is
                # served once and then closed.
                try:
                    loop.call_soon_threadsafe(adopt_batch, batch)
                except RuntimeError:  # pragma: no cover - loop already closed
                    for conn in batch:
                        _close_quietly(conn)
                    return

        self._acceptor = threading.Thread(
            target=accept_forever, name="keel-accept", daemon=True
        )
        self._acceptor.start()
        log.debug("accepting on a dedicated thread (shared listener)")

    def _adopt(self, conn: socket.socket) -> None:
        """Loop side: turn a raw accepted socket into a protocol + transport."""
        if self._loop is None:
            _close_quietly(conn)
            return
        task = self._loop.create_task(self._adopt_connection(conn))
        self._adopting.add(task)
        task.add_done_callback(self._adopting.discard)

    async def _adopt_connection(self, conn: socket.socket) -> None:
        assert self._loop is not None
        try:
            _transport, protocol = await self._loop.connect_accepted_socket(
                self._factory,
                conn,
                **self._tls_kwargs(),
            )
        except asyncio.CancelledError:  # pragma: no cover - shutdown
            _close_quietly(conn)
            raise
        except OSError as exc:
            # The client may have vanished between accept() and adoption, or the
            # TLS handshake failed (SSLError is an OSError). Either way the
            # connection was never registered, so nothing else can clean it up.
            _close_quietly(conn)
            log.debug("dropped a connection that could not be adopted: %s", exc)
            return
        if self._shutting_down:
            # The acceptor thread can hand us a connection it accepted just
            # before shutdown began. Closing it here would be a reset for a
            # client that already sent a request, so it is served and then
            # closed - the drain loop below is still waiting on it.
            protocol.begin_drain(idle_grace=self.config.drain_idle_grace)

    def _stop_acceptor(self) -> None:
        if self._acceptor is None:
            return
        self._acceptor_stop.set()
        # The thread may be parked in accept(). Closing the descriptor does not
        # reliably wake it on Windows and it is a daemon, so it is left to die
        # with the process instead of being joined. The reference is kept so a
        # test (or a future shutdown that can afford to wait) can still join it.

    def _build_access_logger(self, config):
        """One place that knows how an access log is configured."""
        if not config.access_log:
            return None
        try:
            return AccessLogger(
                path=config.access_log_file or None,
                max_bytes=config.access_log_max_bytes,
                backups=config.access_log_backups,
                worker=self._worker_label,
                sample_rate=config.access_log_sample_rate,
                threaded=config.access_log_thread,
                on_drop=self._note_access_drop,
            )
        except OSError as exc:
            raise ConfigError(f"cannot open access log {config.access_log_file}: {exc}") from exc

    def reload_certificates(self) -> None:
        """Re-read the certificate files (rotation without a config change)."""
        if self.tls is not None:
            self.tls.reload_certificates(self.config)

    def reopen_logs(self) -> None:
        """Rotate-and-reopen support: logrotate's postrotate hook lands here."""
        if self.access is not None:
            self.access.reopen()
            log.info("access log reopened (%s)", self.access.path or "stderr")

    def _note_access_drop(self, count: int) -> None:
        """Count records lost to queue overflow or a failed write."""
        self.metrics.counter(
            "keel_access_log_dropped_total", "Access log lines dropped"
        ).inc(count)

    def _recycle_worker(self, abandoned: int, threads: int) -> None:
        """Last resort for leaked WSGI threads: let the master replace us.

        A Python thread cannot be cancelled, so a request that ran away (a
        ``time.sleep(600)`` in application code, a blocking C call) keeps its
        pool slot forever. Once half the pool is gone, throughput is already
        degraded and the honest fix is a fresh process.
        """
        log.error(
            "recycling this worker: %d/%d WSGI threads are unrecoverable",
            abandoned,
            threads,
        )
        for handler in list(log.handlers):
            try:
                handler.flush()
            except Exception:  # pragma: no cover - diagnostics only
                pass
        os._exit(int(ExitCode.WSGI_STUCK))

    async def wait_stopped(self) -> None:
        assert self._stop_event is not None
        await self._stop_event.wait()

    async def shutdown(self, timeout: float | None = None) -> bool:
        """Drain and close. Returns True if every connection finished in time.

        ``timeout`` overrides ``graceful_timeout``; the supervisor passes the
        remaining budget of its own deadline so that the worker always finishes
        before the master escalates to SIGKILL.
        """
        if self._shutting_down:
            return True
        self._shutting_down = True
        self._started = False
        budget = self.config.graceful_timeout if timeout is None else timeout
        deadline = time.monotonic() + max(0.0, budget)

        if self._accept_tasks:
            await self._stop_accept_tasks()
        if self._server is not None:
            # Server.close() releases the listening sockets synchronously.
            # Server.wait_closed() additionally waits for every accepted
            # connection, which is exactly what the drain loop below does with
            # a proper timeout - so calling it here would double the budget.
            self._server.close()
            for server in self._extra_servers:
                server.close()
            self._extra_servers.clear()
            await asyncio.sleep(0)
        self._stop_acceptor()

        for conn in list(self._connections):
            conn.begin_drain(idle_grace=self.config.drain_idle_grace)

        # The acceptor thread may be parked inside accept() and hand over one
        # last connection after this loop starts. Draining until the table has
        # been empty for a quiet window is what keeps that connection from being
        # killed by the process exit - which the client sees as a reset.
        quiet = min(0.05, self.config.drain_idle_grace) if self._acceptor else 0.0
        idle_until = time.monotonic() + quiet
        while time.monotonic() < deadline:
            # A connection that is still being adopted is not in ``_connections``
            # yet: the transport exists only once connect_accepted_socket()
            # completes. Waiting for the adoption tasks too is what stops the
            # process from exiting with one of them in flight.
            if self._connections or self._adopting:
                idle_until = time.monotonic() + quiet
            elif time.monotonic() >= idle_until:
                break
            await asyncio.sleep(0.02)

        clean = not self._connections and not self._adopting
        if self._adopting:
            # A stalled TLS handshake may outlive the entire drain budget.
            # It has no registered protocol yet, so aborting _connections
            # alone would leave an adoption task and its socket behind.
            pending = tuple(self._adopting)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        if self._connections:
            self._forced_close = len(self._connections)
            log.warning(
                "forcing %d connection(s) closed after %.1fs",
                self._forced_close,
                budget,
            )
            for conn in list(self._connections):
                conn.abort()

        if self.access is not None:
            # After the drain: a request that finished during shutdown still
            # gets its line, and the flusher thread is stopped before exit.
            self.access.close()
        if self._internal_server is not None:
            # Stop serving metrics only once the connections have drained, so a
            # scrape that started during shutdown still gets an answer.
            self._internal_server.close()
            self._internal_server = None
        if self.router is not None:
            try:
                await self.router.shutdown()
            except Exception:  # pragma: no cover - teardown best effort
                log.exception("router shutdown failed")
        else:
            if self.lifespan is not None:
                try:
                    await self.lifespan.shutdown()
                except Exception:  # pragma: no cover - teardown best effort
                    log.exception("lifespan shutdown failed")
            try:
                await self.adapter.shutdown()
            except Exception:  # pragma: no cover - teardown best effort
                log.exception("adapter shutdown failed")
        log.info("server stopped")
        return clean

    def request_stop(self) -> None:
        if self._stop_event is not None:
            self._stop_event.set()

    def apply_config(self, fresh) -> None:
        """Adopt worker-side (HOT-W) settings in place.

        Only values that the request path reads per request belong here, plus the
        log level and the access-log switches. Structural settings (thread pool
        size, parser) never arrive this way - they need a new worker, which is
        what the rolling replacement is for.
        """
        old = self.config
        if (
            self.tls is not None
            and (old.tls_certfile, old.tls_keyfile)
            != (fresh.tls_certfile, fresh.tls_keyfile)
        ):
            # Same context object, new chain: the next handshake presents the
            # new certificate and established connections are untouched.
            self.tls.reload_certificates(fresh)

        old_path = (old.access_log_file, old.access_log_max_bytes, old.access_log_backups)
        new_path = (fresh.access_log_file, fresh.access_log_max_bytes, fresh.access_log_backups)
        if self.access is not None and not fresh.access_log:
            self.access.close()
            self.access = None
            log.info("access log disabled")
        elif fresh.access_log and (
            self.access is None or old.access_log_thread != fresh.access_log_thread
        ):
            # Open first so a failed reload leaves the previous logger usable.
            previous = self.access
            self.access = self._build_access_logger(fresh)
            if previous is not None:
                previous.close()  # Drain queued records before serving the next request.
            log.info(
                "access log enabled (%s) -> %s",
                "threaded" if fresh.access_log_thread else "synchronous",
                fresh.access_log_file or "stderr",
            )
        elif self.access is not None:
            if old_path != new_path:
                # Keep the logger and its current write mode.
                self.access.reconfigure(
                    path=fresh.access_log_file or None,
                    max_bytes=fresh.access_log_max_bytes,
                    backups=fresh.access_log_backups,
                )
                log.info(
                    "access log -> %s", fresh.access_log_file or "stderr"
                )
            self.access.set_sample_rate(fresh.access_log_sample_rate)
        self.config = fresh
        # A parser may already own part of a pipelined request. Retire it
        # at the response boundary instead of discarding its buffered input.
        limits = ("max_request_line", "max_header_size", "max_header_count", "max_body_size")
        if any(getattr(old, key) != getattr(fresh, key) for key in limits):
            for connection in list(self._connections):
                connection.retire_parser()
        if old.log_level != fresh.log_level:
            from keel.log import setup_logging

            setup_logging(fresh.log_level)
            log.info("log level is now %s", fresh.log_level)
        log.info("configuration applied in place (worker %d)", os.getpid())

    @property
    def draining(self) -> bool:
        return self._shutting_down

    # ---- helpers -------------------------------------------------------
    def _factory(self) -> HTTP1Protocol:
        return HTTP1Protocol(self)

    def _adapter_for_spec(self, app: Any, spec):
        """Build the adapter (and lifespan) for one routed application."""
        config = self.config.merge(
            interface=spec.interface,
            root_path=spec.mount,
            # A routed app sees the prefix stripped, so the adapter must not
            # apply it a second time.
            lifespan=self.config.lifespan,
        )
        return build_adapter(
            app,
            config,
            metrics=self.metrics,
            recycle=self._recycle_worker if self.supervised else None,
        )

    def scope_state(self, mount=None) -> dict:
        """Lifespan state for the application that will handle this request."""
        lifespan = mount.lifespan if mount is not None else self.lifespan
        if lifespan is None:
            return {}
        return dict(lifespan.state)

    def new_scope_state(self) -> dict:
        return self.scope_state(None)

    def _register(self, conn: HTTP1Protocol) -> None:
        self._connections.add(conn)

    def _unregister(self, conn: HTTP1Protocol) -> None:
        self._connections.discard(conn)

    def note_inflight(self, delta: int) -> None:
        """Maintain the server-wide in-flight counter (O(1) on the request path).

        Kept as a running count rather than ``sum(c.inflight for c in ...)``
        because the admission check reads it once per request: summing up to
        ``max_connections`` protocols on every request is real work at load.
        """
        self._inflight = max(0, self._inflight + delta)

    def note_rejected(self, reason: str) -> None:
        """Count a connection refused before it ever became a connection."""
        self.metrics.counter(
            "keel_connections_rejected_total",
            "Connections refused by an admission limit",
            ("reason",),
        ).inc(reason=reason)

    # ---- introspection -------------------------------------------------
    @property
    def connections(self) -> int:
        return len(self._connections)

    @property
    def inflight(self) -> int:
        return self._inflight

    @property
    def at_capacity(self) -> bool:
        """Would the next accepted connection exceed ``max_connections``?

        ``0`` means unlimited, which is what the default 1000 is *not* - the
        limit exists so a connection flood costs a 503 instead of an OOM.
        """
        limit = self.config.max_connections
        return limit > 0 and len(self._connections) >= limit

    @property
    def threadpool_saturated(self) -> bool:
        """True when a WSGI thread pool has no free thread.

        Only meaningful for a worker running WSGI; an ASGI-only worker never
        reports it, which is the point - the heartbeat flag says "the thread pool
        is the bottleneck", not "the server is busy".
        """
        adapters = (
            self.router.adapters() if self.router is not None else [self.adapter]
        )
        return any(getattr(adapter, "saturated", False) for adapter in adapters)

    @property
    def forced_close(self) -> int:
        return self._forced_close

    def metrics_snapshot(self) -> dict:
        return self.metrics.snapshot()

    def render_metrics(self) -> str:
        return self.metrics.render_prometheus()


def _pid() -> int:
    import os

    return os.getpid()


def _close_quietly(sock: socket.socket) -> None:
    try:
        sock.close()
    except OSError:  # pragma: no cover - already gone
        pass


__all__ = ["Server"]
