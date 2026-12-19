"""``wsgi.input``: the request body, handed from the loop to a worker thread.

The direction is the mirror image of the response bridge: the loop produces
bytes (it is the only side allowed to read the socket) and the thread consumes
them with plain blocking calls, which is exactly what a WSGI application
expects.

Two rules make this safe rather than merely working:

* the buffer is bounded, and the loop *awaits* room before feeding more, so a
  slow application cannot be turned into unbounded memory;
* the application can never read past the end of the body. The pipe is closed by
  the body's ``BodyComplete`` event, not by the application's curiosity, so a
  queued pipelined request is never eaten.
"""

from __future__ import annotations

import asyncio
import io
import threading
from typing import Callable

from keel.errors import ClientDisconnected

#: How long a blocking read waits before re-checking the abort flags. Only a
#: backstop: ``feed_abort`` wakes the thread immediately through the condition.
_POLL = 0.05
#: Default buffer ceiling. Large enough to absorb a normal POST body in one
#: round trip, small enough that a stalled application cannot pin megabytes.
DEFAULT_WINDOW = 256 * 1024


class BodyPipe:
    """Bounded byte buffer between an async producer and a blocking consumer."""

    __slots__ = (
        "_loop",
        "_cond",
        "_buf",
        "_window",
        "_eof",
        "_aborted",
        "_space",
        "_waiting",
        "_started",
        "_on_first_read",
        "_bytes_fed",
    )

    def __init__(
        self,
        loop,
        *,
        window: int = DEFAULT_WINDOW,
        on_first_read: Callable[[], None] | None = None,
    ) -> None:
        self._loop = loop
        self._cond = threading.Condition()
        self._buf = bytearray()
        self._window = max(1, window)
        self._eof = False
        self._aborted = False
        self._space = asyncio.Event()
        self._space.set()
        self._waiting = False
        self._started = False
        self._on_first_read = on_first_read
        self._bytes_fed = 0

    # ---- loop side -----------------------------------------------------
    @property
    def bytes_fed(self) -> int:
        return self._bytes_fed

    @property
    def bytes_read(self) -> int:
        with self._cond:
            return self._bytes_fed - len(self._buf)

    @property
    def aborted(self) -> bool:
        with self._cond:
            return self._aborted

    async def feed(self, chunk: bytes) -> None:
        """Append ``chunk``, awaiting if the consumer is behind."""
        if not chunk:
            return
        while True:
            with self._cond:
                if self._aborted:
                    return
                if not self._buf or len(self._buf) + len(chunk) <= self._window:
                    self._buf += chunk
                    self._bytes_fed += len(chunk)
                    self._cond.notify_all()
                    return
                # Wait for the reader to make room. Clearing the event and
                # setting the flag happen under the same lock the reader uses
                # to decide whether to signal, so the wakeup cannot be lost.
                self._space.clear()
                self._waiting = True
            await self._space.wait()

    def feed_eof(self) -> None:
        with self._cond:
            self._eof = True
            self._cond.notify_all()

    def set_on_first_read(self, callback: Callable[[], None]) -> None:
        """Install the callback that starts pulling the body from the socket."""
        self._on_first_read = callback

    def feed_abort(self) -> None:
        """The client is gone (or the request was abandoned): unblock everyone."""
        with self._cond:
            self._aborted = True
            self._buf.clear()
            self._cond.notify_all()

    def fully_consumed(self) -> bool:
        """True when the body ended and the application read all of it."""
        with self._cond:
            return self._eof and not self._buf and not self._aborted

    def at_eof(self) -> bool:
        with self._cond:
            return self._eof and not self._buf

    def discard(self, limit: int) -> int:
        """Drop buffered bytes without blocking (loop side, after the response)."""
        with self._cond:
            take = min(max(0, limit), len(self._buf))
            if not take:
                return 0
            del self._buf[:take]
            self._release_space_locked()
            return take

    # ---- thread side ---------------------------------------------------
    def _note_started(self) -> None:
        if self._started:
            return
        self._started = True
        if self._on_first_read is not None:
            try:
                self._on_first_read()
            except Exception:  # pragma: no cover - diagnostic only
                pass

    def _release_space_locked(self) -> None:
        if self._waiting:
            self._waiting = False
            try:
                self._loop.call_soon_threadsafe(self._space.set)
            except RuntimeError:  # pragma: no cover - loop already closed
                pass

    def read(self, size: int = -1) -> bytes:
        return self._read(size, line=False)

    def readline(self, limit: int = -1) -> bytes:
        return self._read(limit, line=True)

    def _read(self, size: int, *, line: bool) -> bytes:
        self._note_started()
        remaining = -1 if size is None else size
        chunks = []
        with self._cond:
            # Release space as we go. Waiting for the entire read to fit
            # would deadlock an upload larger than the pipe window.
            while remaining:
                while not self._buf and not self._eof and not self._aborted:
                    self._cond.wait(_POLL)
                if self._aborted:
                    raise ClientDisconnected("client disconnected while reading body")
                if not self._buf:
                    break
                take = len(self._buf) if remaining < 0 else min(remaining, len(self._buf))
                newline = self._buf.find(b"\n", 0, take) if line else -1
                if newline >= 0:
                    take = newline + 1
                chunks.append(bytes(self._buf[:take]))
                del self._buf[:take]
                self._release_space_locked()
                if newline >= 0:
                    break
                if remaining > 0:
                    remaining -= take
        return b"".join(chunks)

    def readall(self) -> bytes:
        return self.read(-1)


class WSGIInputStream(io.RawIOBase):
    """PEP 3333 ``wsgi.input``.

    Deliberately not a ``BufferedReader``: the body arrives asynchronously, so
    every read is a blocking wait on a condition variable. ``close()`` is a
    no-op - the pipe is owned by the connection, and a framework closing the
    input stream must not break the server's bookkeeping.
    """

    __slots__ = ("_pipe",)

    def __init__(self, pipe: BodyPipe) -> None:
        super().__init__()
        self._pipe = pipe

    # ---- io.RawIOBase --------------------------------------------------
    def readable(self) -> bool:
        return True

    def writable(self) -> bool:
        return False

    def seekable(self) -> bool:
        return False

    def fileno(self) -> int:  # pragma: no cover - frameworks rarely ask
        raise io.UnsupportedOperation("wsgi.input has no file descriptor")

    def close(self) -> None:
        # Deliberately a no-op. Django and Werkzeug both close the stream they
        # were handed, and the connection still owns the body: draining the rest
        # of it is what keeps the next pipelined request parseable.
        pass

    def read(self, size: int = -1) -> bytes:  # type: ignore[override]
        return self._pipe.read(size)

    def readall(self) -> bytes:
        return self._pipe.read(-1)

    def readinto(self, buffer) -> int:  # type: ignore[override]
        view = memoryview(buffer).cast("B")
        data = self._pipe.read(len(view))
        view[: len(data)] = data
        return len(data)

    def readline(self, size: int = -1) -> bytes:  # type: ignore[override]
        return self._pipe.readline(size)

    def readlines(self, hint: int = -1) -> list[bytes]:  # type: ignore[override]
        lines: list[bytes] = []
        total = 0
        while True:
            line = self.readline()
            if not line:
                break
            lines.append(line)
            total += len(line)
            if hint is not None and 0 < hint <= total:
                break
        return lines

    def __iter__(self):
        return self

    def __next__(self) -> bytes:
        line = self.readline()
        if not line:
            raise StopIteration
        return line


__all__ = ["BodyPipe", "DEFAULT_WINDOW", "WSGIInputStream"]
