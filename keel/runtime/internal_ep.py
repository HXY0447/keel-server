"""The internal HTTP endpoint: ``/metrics``, ``/healthz``, ``/readyz``.

This is the only server inside the master process, and it is deliberately not a
general one. The rules it follows exist to keep the master's tick the only
scheduler in the process:

* ``GET``/``HEAD`` only, no keep-alive, at most :data:`MAX_CONNECTIONS` at once,
  :data:`CONN_TIMEOUT` per request, 8 KiB of request head;
* a scrape that needs fresh numbers *parks* its connection and is finished from
  the tick, so a slow or wedged worker can delay one scrape by at most
  ``collect_timeout`` but can never delay the supervisor;
* the socket is driven by the master's existing ``select()`` - the endpoint
  never blocks, therefore it cannot be the reason a heartbeat is late.

Everything Prometheus-specific lives in :mod:`keel.obs.snapshot`; this module
only decides *when* to render and *what* to write on the wire.
"""

from __future__ import annotations

import json
import selectors
import socket
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from keel.log import get_logger

log = get_logger("runtime.internal_ep")

__all__ = ["InternalEndpoint", "MetricsProvider"]

MAX_CONNECTIONS = 8
CONN_TIMEOUT = 2.0
MAX_REQUEST_HEAD = 8 * 1024
#: How long a ``/metrics`` response waits for workers to answer a collect.
COLLECT_TIMEOUT = 0.5

_TEXT = "text/plain; version=0.0.4; charset=utf-8"
_JSON = "application/json"

_READ = 1
_WAIT = 2
_WRITE = 3


class MetricsProvider:
    """What the endpoint needs from whoever owns the numbers."""

    def collect(self) -> int | None:
        """Ask for fresh data. Returns a token, or None when already fresh."""
        return None

    def collected(self, token: int) -> bool:
        """True once every worker has answered ``token`` (or gave up)."""
        return True

    def render(self) -> str:  # pragma: no cover - overridden
        return ""


@dataclass
class _Conn:
    sock: socket.socket
    fd: int
    state: int = _READ
    request: bytearray = field(default_factory=bytearray)
    response: bytes = b""
    sent: int = 0
    deadline: float = 0.0
    token: int | None = None
    method: str = "GET"


class InternalEndpoint:
    """Minimal HTTP/1.1 responder driven by an external selector."""

    def __init__(
        self,
        bind: str,
        provider: MetricsProvider,
        *,
        ready: Callable[[], tuple[int, dict]],
        health: Callable[[], dict],
        debug_state: Callable[[], dict] | None = None,
        clock: Callable[[], float] = time.monotonic,
        selector: selectors.BaseSelector | None = None,
        collect_timeout: float = COLLECT_TIMEOUT,
    ) -> None:
        self._provider = provider
        self._ready = ready
        self._health = health
        self._debug_state = debug_state
        self._clock = clock
        self._collect_timeout = collect_timeout
        self._selector = selector if selector is not None else selectors.DefaultSelector()
        self._owns_selector = selector is None
        self._conns: dict[int, _Conn] = {}
        self._started_at = clock()
        self._closed = False
        self._requests = 0
        self._listener, self.address = _bind(bind)
        self._selector.register(self._listener, selectors.EVENT_READ, ("listen", 0))

    # ---- lifecycle -----------------------------------------------------
    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for conn in list(self._conns.values()):
            self._drop(conn)
        try:
            self._selector.unregister(self._listener)
        except (KeyError, ValueError):  # pragma: no cover
            pass
        try:
            self._listener.close()
        except OSError:  # pragma: no cover
            pass
        if self._owns_selector:
            self._selector.close()

    @property
    def fds(self) -> tuple[int, ...]:
        """Master-only sockets that must be closed in a forked worker."""
        return (self._listener.fileno(), *self._conns)

    def set_debug_state(self, callback: Callable[[], dict] | None) -> None:
        self._debug_state = callback

    @property
    def connections(self) -> int:
        return len(self._conns)

    # ---- selector callbacks -------------------------------------------
    def on_event(self, key, mask: int) -> None:
        kind, fd = key.data
        if kind == "listen":
            self._accept()
            return
        conn = self._conns.get(fd)
        if conn is None:  # pragma: no cover - raced with a close
            return
        if conn.state == _READ:
            self._fill(conn)
        elif conn.state == _WRITE:
            self._flush(conn)

    def _accept(self) -> None:
        while len(self._conns) < MAX_CONNECTIONS:
            try:
                sock, _addr = self._listener.accept()
            except (BlockingIOError, InterruptedError):
                return
            except OSError as exc:  # pragma: no cover - resource exhaustion
                log.warning("internal endpoint accept failed: %s", exc)
                return
            sock.setblocking(False)
            fd = sock.fileno()
            conn = _Conn(sock=sock, fd=fd, deadline=self._clock() + CONN_TIMEOUT)
            self._conns[fd] = conn
            self._selector.register(sock, selectors.EVENT_READ, ("conn", fd))
        # A queued ninth connection would keep a level-triggered selector awake.
        self._selector.unregister(self._listener)

    # ---- request path --------------------------------------------------
    def _fill(self, conn: _Conn) -> None:
        try:
            chunk = conn.sock.recv(4096)
        except (BlockingIOError, InterruptedError):
            return
        except OSError:  # pragma: no cover - reset
            self._drop(conn)
            return
        if not chunk:
            self._drop(conn)
            return
        conn.request.extend(chunk)
        if len(conn.request) > MAX_REQUEST_HEAD:
            self._respond_body(conn, 431, _TEXT, b"request head too large")
            return
        if b"\r\n\r\n" not in conn.request:
            return
        self._dispatch(conn)

    def _dispatch(self, conn: _Conn) -> None:
        head = bytes(conn.request).split(b"\r\n\r\n", 1)[0]
        lines = head.split(b"\r\n")
        try:
            method, target, _version = lines[0].split(b" ")
        except ValueError:
            self._respond_body(conn, 400, _TEXT, b"malformed request line")
            return
        conn.method = method.decode("latin-1").upper()
        path = target.decode("latin-1").split("?", 1)[0]
        self._requests += 1

        if self._closed:  # pragma: no cover - shutting down
            self._respond_body(conn, 503, _TEXT, b"shutting down")
            return
        if conn.method not in ("GET", "HEAD"):
            self._respond_body(conn, 405, _TEXT, b"only GET and HEAD are supported")
            return

        if path == "/metrics":
            self._start_collect(conn)
            return
        if path == "/healthz":
            payload = self._health()
            self._respond_body(conn, 200, _JSON, _json(payload))
            return
        if path == "/readyz":
            status, payload = self._ready()
            self._respond_body(conn, status, _JSON, _json(payload))
            return
        if path == "/debug/state":
            if self._debug_state is None:
                self._respond_body(conn, 404, _TEXT, b"debug endpoints are disabled")
                return
            self._respond_body(conn, 200, _JSON, _json(self._debug_state()))
            return
        self._respond_body(conn, 404, _TEXT, b"not found")

    def _start_collect(self, conn: _Conn) -> None:
        token = self._provider.collect()
        if token is None or self._provider.collected(token):
            self._respond_body(conn, 200, _TEXT, self._provider.render())
            return
        conn.state = _WAIT
        conn.token = token
        conn.deadline = self._clock() + self._collect_timeout
        self._selector.unregister(conn.sock)
        # The connection is finished from tick(); nothing to wait for on the fd.

    # ---- responses -----------------------------------------------------
    def _respond_body(self, conn: _Conn, status: int, content_type: str, body) -> None:
        if isinstance(body, str):
            body = body.encode("utf-8")
        head = (
            f"HTTP/1.1 {status} {_reason(status)}\r\n"
            f"content-type: {content_type}\r\n"
            f"content-length: {len(body)}\r\n"
            "cache-control: no-store\r\n"
            "connection: close\r\n\r\n"
        ).encode("latin-1")
        conn.response = head if conn.method == "HEAD" else head + body
        conn.sent = 0
        conn.state = _WRITE
        self._flush(conn)

    def _flush(self, conn: _Conn) -> None:
        try:
            while conn.sent < len(conn.response):
                written = conn.sock.send(conn.response[conn.sent :])
                if written <= 0:  # pragma: no cover - defensive
                    break
                conn.sent += written
        except (BlockingIOError, InterruptedError):
            self._watch_write(conn)
            return
        except OSError:  # pragma: no cover - peer gone
            self._drop(conn)
            return
        self._drop(conn)

    def _watch_write(self, conn: _Conn) -> None:
        """Ask the selector for writability, whether or not the fd is registered."""
        try:
            self._selector.modify(conn.sock, selectors.EVENT_WRITE, ("conn", conn.fd))
        except KeyError:
            try:
                self._selector.register(
                    conn.sock, selectors.EVENT_WRITE, ("conn", conn.fd)
                )
            except (KeyError, ValueError):  # pragma: no cover
                self._drop(conn)

    def _drop(self, conn: _Conn) -> None:
        was_full = len(self._conns) == MAX_CONNECTIONS
        if self._conns.pop(conn.fd, None) is None:
            return
        if was_full and not self._closed:
            self._selector.register(self._listener, selectors.EVENT_READ, ("listen", 0))
        try:
            self._selector.unregister(conn.sock)
        except (KeyError, ValueError):
            pass
        try:
            conn.sock.close()
        except OSError:  # pragma: no cover
            pass

    # ---- tick ----------------------------------------------------------
    def tick(self, now: float) -> None:
        """Finish parked scrapes and reap idle connections."""
        for conn in list(self._conns.values()):
            if conn.state == _WAIT:
                if self._provider.collected(conn.token) or now >= conn.deadline:
                    self._respond_body(conn, 200, _TEXT, self._provider.render())
                continue
            if now >= conn.deadline:
                self._drop(conn)


def _json(payload: Any) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def parse_bind(bind: str) -> tuple[str, int]:
    """Split ``host:port``, accepting the bracketed IPv6 form.

    ``[::1]:9100`` is how every other tool spells an IPv6 socket address, and
    ``rpartition(":")`` alone turns it into the host ``"[::1]"`` - a name that
    cannot be resolved. An empty host falls back to the loopback default; a
    bare port is accepted for the same reason.
    """
    text = (bind or "").strip()
    if text.startswith("["):
        host, sep, rest = text[1:].partition("]")
        if not sep:
            raise ValueError(f"malformed bind address {bind!r}: missing ']'")
        if not rest.startswith(":"):
            raise ValueError(f"malformed bind address {bind!r}: expected ']:port'")
        port_text = rest[1:]
    else:
        host, sep, port_text = text.rpartition(":")
        if not sep:
            # "9100" - a port with no host at all.
            host, port_text = "", text
    if ":" in host or text.startswith("["):
        from ipaddress import IPv6Address

        IPv6Address(host)
    if not port_text.isdecimal() or int(port_text) > 65535:
        raise ValueError(f"malformed bind address {bind!r}: expected port 0..65535")
    port = int(port_text)
    return host or "127.0.0.1", port


def build_response(
    method: str,
    path: str,
    *,
    render: Callable[[], str],
    ready: Callable[[], tuple[int, dict]],
    health: Callable[[], dict],
    debug_state: Callable[[], dict] | None,
) -> tuple[int, str, bytes]:
    """The routing table, shared by the selector and asyncio variants."""
    if method not in ("GET", "HEAD"):
        return 405, _TEXT, b"only GET and HEAD are supported"
    if path == "/metrics":
        return 200, _TEXT, render().encode("utf-8")
    if path == "/healthz":
        return 200, _JSON, _json(health())
    if path == "/readyz":
        status, payload = ready()
        return status, _JSON, _json(payload)
    if path == "/debug/state":
        if debug_state is None:
            return 404, _TEXT, b"debug endpoints are disabled"
        return 200, _JSON, _json(debug_state())
    return 404, _TEXT, b"not found"


async def serve_internal_async(
    bind: str,
    *,
    render: Callable[[], str],
    ready: Callable[[], tuple[int, dict]],
    health: Callable[[], dict],
    debug_state: Callable[[], dict] | None = None,
):
    """Same endpoints, for a process that already owns an event loop.

    ``--single-process`` has no master to scrape from, so there is nothing to collect
    and every response is immediate: this exists so that ``/metrics`` behaves
    identically in both deployment modes.
    """
    import asyncio

    host, port = parse_bind(bind)

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), CONN_TIMEOUT)
        except (asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError):
            writer.close()
            return
        method_text = "GET"
        try:
            method, target, _ = head.split(b"\r\n", 1)[0].split(b" ")
            method_text = method.decode("latin-1").upper()
            path = target.decode("latin-1").split("?", 1)[0]
        except ValueError:
            status, content_type, body = 400, _TEXT, b"malformed request line"
        else:
            status, content_type, body = build_response(
                method_text,
                path,
                render=render,
                ready=ready,
                health=health,
                debug_state=debug_state,
            )
        payload = (
            f"HTTP/1.1 {status} {_reason(status)}\r\n"
            f"content-type: {content_type}\r\n"
            f"content-length: {len(body)}\r\n"
            "cache-control: no-store\r\n"
            "connection: close\r\n\r\n"
        ).encode("latin-1")
        if method_text != "HEAD":
            payload += body
        try:
            writer.write(payload)
            await writer.drain()
        except (ConnectionError, OSError):  # pragma: no cover - client gone
            pass
        finally:
            writer.close()

    return await asyncio.start_server(handle, host, port)




def _reason(status: int) -> str:
    return {
        200: "OK",
        400: "Bad Request",
        404: "Not Found",
        405: "Method Not Allowed",
        431: "Request Header Fields Too Large",
        503: "Service Unavailable",
    }.get(status, "Error")


def _bind(bind: str) -> tuple[socket.socket, str]:
    """Bind the internal listener. Raises OSError; the caller decides to warn."""
    host, port = parse_bind(bind)
    # The family follows the address, not a constant: a bind to ::1 used to
    # fail with "address family not supported" because the socket was AF_INET.
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    sock = socket.socket(family, socket.SOCK_STREAM)
    # Deliberately *not* SO_REUSEADDR: on Windows it lets a second process bind
    # a port that is already in use, which would silently split scrapes between
    # two servers.
    try:
        sock.bind((host, port))
        sock.listen(16)
        sock.setblocking(False)
    except OSError:
        sock.close()
        raise
    address = sock.getsockname()
    if family is socket.AF_INET6:
        return sock, f"[{host}]:{address[1]}"
    return sock, f"{host}:{address[1]}"
