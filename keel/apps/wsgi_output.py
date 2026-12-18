"""``start_response``, the ``write()`` callable, and the credit window.

A WSGI application produces its response from a *thread*, but only the event
loop may touch the transport. The bridge between them cannot be an unbounded
queue (a slow client would be paid for in memory) and cannot be a blocking
round trip per chunk (that costs a scheduler hop for every 64 KiB).

It is a credit window: the producer may have at most ``credit`` chunks in flight.
Producing one costs a credit, the loop returns a credit after the chunk has been
written *and drained*, and a producer that runs out of credit parks on a
condition variable until the loop gives one back. Memory is bounded by
``credit * chunk_size``, and the only cross-thread signalling is a
fire-and-forget ``call_soon_threadsafe`` - never a wait on the loop.

Cancellation has one hard requirement: the producer thread must always be able
to leave. ``abort()`` sets a flag and notifies the condition, so a parked
producer wakes up, raises :class:`ClientGone`, and unwinds through the
application's ``finally`` blocks instead of leaking a pool slot.
"""

from __future__ import annotations

import asyncio
import threading
from typing import Callable, Iterable

from keel.log import get_logger

log = get_logger("apps.wsgi_output")

#: Chunks allowed in flight. Four is enough to keep the loop busy across one
#: write+drain cycle without letting a fast producer outrun a slow socket.
DEFAULT_CREDIT = 4
#: How long a parked producer waits before re-checking the abort flag.
_POLL = 0.05

_HEAD = "head"
_BODY = "body"
_END = "end"

#: Hop-by-hop headers are the server's business, not the application's.
#: Passing them through would let an app desynchronise h11's framing.
_HOP_BY_HOP = frozenset(
    {b"transfer-encoding", b"connection", b"keep-alive", b"upgrade", b"te", b"trailer"}
)


class ClientGone(Exception):
    """The loop no longer wants this response; the producer must unwind."""


class OutputBridge:
    """Credit-window handoff of response bytes from a thread to the loop."""

    __slots__ = (
        "_loop",
        "_cond",
        "_items",
        "_credit",
        "_limit",
        "_wake",
        "_finished",
        "_aborted",
        "_head_queued",
        "_body_started",
        "error",
        "bytes_queued",
    )

    def __init__(self, loop, *, credit: int = DEFAULT_CREDIT) -> None:
        self._loop = loop
        self._cond = threading.Condition()
        self._items: list[tuple] = []
        self._limit = max(1, credit)
        self._credit = self._limit
        self._wake = asyncio.Event()
        self._finished = False
        self._aborted = False
        self._head_queued = False
        self._body_started = False
        self.error: BaseException | None = None
        self.bytes_queued = 0

    # ---- producer side (worker thread) ---------------------------------
    def set_head(self, status: int, headers: list[tuple[bytes, bytes]]) -> None:
        with self._cond:
            if self._head_queued:
                # A second start_response() is only legal while nothing has been
                # written; replacing in place keeps the queue ordered.
                if self._body_started:
                    raise AssertionError("response head already sent")
                for index, item in enumerate(self._items):
                    if item[0] is _HEAD:
                        self._items[index] = (_HEAD, status, headers)
                        break
                else:  # pragma: no cover - head is always queued first
                    raise AssertionError("response head already sent")
            else:
                self._items.append((_HEAD, status, headers))
                self._head_queued = True
            self._cond.notify_all()
        self._signal()

    @property
    def head_queued(self) -> bool:
        return self._head_queued

    @property
    def body_started(self) -> bool:
        with self._cond:
            return self._body_started

    def emit(self, chunk: bytes) -> None:
        """Queue one body chunk, blocking while the window is full."""
        with self._cond:
            while self._credit <= 0 and not self._aborted:
                self._cond.wait(_POLL)
            if self._aborted:
                raise ClientGone()
            self._credit -= 1
            self._body_started = True
            self._items.append((_BODY, chunk))
            self._cond.notify_all()
        self.bytes_queued += len(chunk)
        self._signal()

    def finish(self, error: BaseException | None = None) -> None:
        with self._cond:
            self.error = error
            self._finished = True
            self._items.append((_END,))
            self._cond.notify_all()
        self._signal()

    # ---- consumer side (event loop) ------------------------------------
    def abort(self) -> None:
        """Stop the producer; it raises :class:`ClientGone` at its next step."""
        with self._cond:
            self._aborted = True
            self._cond.notify_all()
        self._signal()

    @property
    def aborted(self) -> bool:
        with self._cond:
            return self._aborted

    async def pump(
        self,
        on_head: Callable[[int, list[tuple[bytes, bytes]]], None],
        on_body: Callable[[bytes], "asyncio.Future"],
    ) -> bool:
        """Drive the response. Returns False if the producer was aborted."""
        while True:
            await self._wake.wait()
            while True:
                with self._cond:
                    batch = self._items
                    self._items = []
                    finished = self._finished
                    aborted = self._aborted
                    if not batch:
                        # Clearing under the producer's lock is what makes the
                        # wakeup reliable: a chunk appended after this point
                        # re-sets the event.
                        self._wake.clear()
                if aborted:
                    return False
                if not batch:
                    if finished:
                        return True
                    break
                for item in batch:
                    kind = item[0]
                    if kind is _BODY:
                        await on_body(item[1])
                        with self._cond:
                            if self._credit < self._limit:
                                self._credit += 1
                                self._cond.notify_all()
                        continue
                    if kind is _HEAD:
                        on_head(item[1], item[2])
                        continue
                    return True  # _END

    def _signal(self) -> None:
        try:
            self._loop.call_soon_threadsafe(self._wake.set)
        except RuntimeError:  # pragma: no cover - loop closed under us
            pass


class WSGIResponder:
    """PEP 3333 response half: ``start_response``, ``write()``, iterable drain."""

    __slots__ = (
        "_bridge",
        "status",
        "headers",
        "headers_set",
        "_write_used",
        "_head_request",
        "_status_line",
    )

    def __init__(self, bridge: OutputBridge, *, head_request: bool = False) -> None:
        self._bridge = bridge
        self.status = 0
        self.headers: list[tuple[bytes, bytes]] = []
        self.headers_set = False
        self._write_used = False
        self._head_request = head_request
        self._status_line = ""

    # ---- PEP 3333 API --------------------------------------------------
    def start_response(self, status, headers, exc_info=None):
        if exc_info is not None:
            # PEP 3333: when the application reports a late failure, it takes
            # over if bytes are already on the wire; otherwise the replacement
            # headers win. The traceback must not leak past this call.
            try:
                if self._bridge.body_started:
                    raise exc_info[1].with_traceback(exc_info[2])
            finally:
                exc_info = None
        elif self.headers_set:
            raise AssertionError("start_response() called twice without exc_info")

        code, reason = _parse_status(status)
        prepared = _prepare_headers(headers)
        self.status = code
        self._status_line = reason
        self.headers = prepared
        self.headers_set = True
        self._bridge.set_head(code, prepared)
        return self.write

    def write(self, data) -> None:
        if not self.headers_set:
            raise AssertionError("write() called before start_response()")
        self._write_used = True
        self._emit(data)

    # ---- driving the application's output ------------------------------
    def send(self, result: Iterable) -> None:
        """Consume the iterable returned by the application."""
        if isinstance(result, (bytes, bytearray, memoryview, str)):
            # A bare bytes response is a common mistake; treat it as one chunk
            # rather than iterating an integer sequence.
            self._emit(result)
            return

        if not self._write_used:
            inferred = _infer_content_length(result)
            if inferred is not None and self.headers_set:
                self._maybe_set_content_length(inferred)

        try:
            for chunk in result:
                self._emit(chunk)
        finally:
            close = getattr(result, "close", None)
            if close is not None:
                try:
                    close()
                except Exception:  # pragma: no cover - app's own cleanup
                    log.exception("application raised while closing its iterable")

    def _maybe_set_content_length(self, length: int) -> None:
        if any(name.lower() == b"content-length" for name, _ in self.headers):
            return
        self.headers.append((b"content-length", b"%d" % length))
        # The head was queued when start_response() ran; replace it so the
        # framing header actually goes out instead of being added locally.
        self._bridge.set_head(self.status, self.headers)

    def _emit(self, data) -> None:
        chunk = _as_bytes(data)
        if not chunk:
            return
        if not self.headers_set:
            raise AssertionError("response body produced before start_response()")
        self._bridge.emit(chunk)


def _parse_status(status) -> tuple[int, str]:
    if isinstance(status, bytes):
        status = status.decode("latin-1")
    if not isinstance(status, str):
        raise TypeError(f"status must be str, got {type(status).__name__}")
    code_text, _, reason = status.partition(" ")
    try:
        code = int(code_text)
    except ValueError as exc:
        raise ValueError(f"malformed status {status!r}") from exc
    if not 100 <= code <= 599:
        raise ValueError(f"status code out of range: {code}")
    return code, reason


def _prepare_headers(headers) -> list[tuple[bytes, bytes]]:
    out: list[tuple[bytes, bytes]] = []
    for item in headers:
        try:
            name, value = item
        except (TypeError, ValueError) as exc:
            raise TypeError(f"header must be a 2-tuple, got {item!r}") from exc
        if isinstance(name, bytes):
            name = name.decode("latin-1")
        if isinstance(value, bytes):
            value = value.decode("latin-1")
        if not isinstance(name, str) or not isinstance(value, str):
            raise TypeError(f"header name/value must be str, got {item!r}")
        if name.lower() == "status":
            # Old CGI habit; the status line is authoritative.
            continue
        if "\r" in value or "\n" in value or "\x00" in value:
            raise ValueError(f"header value for {name!r} contains a control character")
        encoded = (name.encode("latin-1"), value.encode("latin-1"))
        if encoded[0].lower() in _HOP_BY_HOP:
            log.debug("dropping hop-by-hop header %r from the application", name)
            continue
        out.append(encoded)
    return out


def _as_bytes(data) -> bytes:
    if isinstance(data, bytes):
        return data
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    if isinstance(data, str):
        # PEP 3333 says bytes only; Latin-1 keeps the wire representation the
        # application asked for instead of silently re-encoding UTF-8.
        log.warning("application yielded str; encoding it as latin-1 (PEP 3333 wants bytes)")
        return data.encode("latin-1")
    raise TypeError(f"application yielded {type(data).__name__}, expected bytes")


def _infer_content_length(result) -> int | None:
    """Single-chunk fast path: ``[b"..."]`` needs no chunked encoding."""
    if isinstance(result, (list, tuple)) and len(result) == 1:
        only = result[0]
        if isinstance(only, (bytes, bytearray, memoryview)):
            return len(only)
    return None


class FileWrapper:
    """Minimal ``wsgi.file_wrapper``.

    Exists so ``send_file``/``FileResponse``-style applications stream from disk
    with ``read()`` instead of materialising the file; the block size is the
    application's, and the file is always closed.
    """

    __slots__ = ("filelike", "block_size")

    def __init__(self, filelike, block_size: int = 8192) -> None:
        self.filelike = filelike
        self.block_size = block_size or 8192

    def __iter__(self):
        return self

    def __next__(self) -> bytes:
        data = self.filelike.read(self.block_size)
        if not data:
            raise StopIteration
        return data

    def close(self) -> None:
        close = getattr(self.filelike, "close", None)
        if close is not None:
            close()


__all__ = [
    "ClientGone",
    "DEFAULT_CREDIT",
    "FileWrapper",
    "OutputBridge",
    "WSGIResponder",
]
