"""Access log: one JSON object per request, written off the request path.

A request must never wait for a log line. The rules that make that true:

* ``record()`` appends to a bounded queue and returns; it never formats JSON,
  never touches the stream and never blocks. Formatting 10k lines per second
  inside the event loop would show up as latency on unrelated requests. The
  entry is built as a dict (cheap field copies) and only the *timestamp float*
  is sampled here, because that is the one value that must reflect request time
  rather than flush time; ``json.dumps`` and the ISO-8601 rendering happen in
  the flusher thread, in batches;
* a dedicated flusher thread batches (100 ms, or 1000 records) into one write;
* when the queue is full the *record* is dropped and counted
  (``keel_access_log_dropped_total``) - the alternative is unbounded memory or a
  stalled worker, and neither is acceptable for a log;
* successful requests are sampled, failures never are: losing 99% of 200s is a
  volume decision, losing the one 500 you needed is a debugging disaster;
* request headers are never logged at all, which is a stronger form of the
  redaction rule (``Authorization``/``Cookie``/``X-Api-Key`` cannot leak from a
  field that does not exist).

Output is either ``stderr`` (the default, so a container runtime or supervisor
picks the records up for free) or a file (``access_log_file``). A file sink:

* opens with ``O_APPEND`` and writes each batch with a **single** ``write``
  syscall. POSIX makes that "seek to end + write" atomic, so N workers interleave
  batches but never lines. Windows' CRT implements ``O_APPEND`` as two steps, so
  a batch can land inside another one - the sink therefore takes a named mutex
  around each write there. Both were verified with three writer processes over
  5000 records each; without the mutex Windows produced spliced lines;
* notices an external rotation (``logrotate`` rename mode) by comparing the
  file's inode on a timer, and reopens - no signal strictly required, although
  ``SIGUSR1`` forces one immediately;
* rotates by size itself when ``access_log_max_bytes`` is set, under a lock file
  so two workers cannot rotate at the same time;
* never raises from the flusher thread: a full disk costs records and bumps
  ``write_errors``, it does not stop the server.
"""

from __future__ import annotations

import hashlib
import json
import os
import random
import secrets
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable

from keel.log import get_logger

__all__ = ["AccessLogger", "new_request_id"]

log = get_logger("obs.access")

DEFAULT_CAPACITY = 10_000
DEFAULT_BATCH = 1_000
DEFAULT_INTERVAL = 0.1


#: A rotation lock older than this is treated as a crash and ignored.
_LOCK_STALE = 10.0
#: Windows: an OPEN_ALWAYS that races another creator can come back as
#: ACCESS_DENIED (5) or a sharing violation (32). Bounded retry, short backoff.
_WIN_OPEN_ATTEMPTS = 20
_WIN_OPEN_BACKOFF = 0.02
_WIN_OPEN_CONTENTION = frozenset({5, 32})


class _NamedMutex:
    """Cross-process mutex for the Windows append path.

    ``os.write`` with ``O_APPEND`` is atomic on POSIX but not on Windows, where
    the CRT seeks to the end and then writes. Two workers interleaving that pair
    splice their lines together, so writers take a mutex named after the file.

    Any failure here degrades to "no lock": logging must never be the reason a
    request path fails.
    """

    def __init__(self, name: str) -> None:
        self._handle = None
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
            kernel32.CreateMutexW.restype = wintypes.HANDLE
            kernel32.CreateMutexW.argtypes = (wintypes.LPVOID, wintypes.BOOL, wintypes.LPCWSTR)
            self._kernel32 = kernel32
            self._handle = kernel32.CreateMutexW(None, False, name)
        except Exception:  # pragma: no cover - defensive
            self._handle = None

    def __enter__(self) -> None:
        if self._handle:
            try:
                self._kernel32.WaitForSingleObject(self._handle, 0xFFFFFFFF)  # INFINITE
            except Exception:  # pragma: no cover
                pass

    def __exit__(self, *exc) -> None:
        if self._handle:
            try:
                self._kernel32.ReleaseMutex(self._handle)
            except Exception:  # pragma: no cover
                pass

    def close(self) -> None:
        if self._handle:
            try:
                self._kernel32.CloseHandle(self._handle)
            except Exception:  # pragma: no cover
                pass
            self._handle = None


def _open_append_fd(path: str) -> int:
    """Open ``path`` for appending, shared with every other writer.

    POSIX: ``O_APPEND`` is all that is needed. Windows: ``_wopen`` opens without
    ``FILE_SHARE_DELETE``, which makes ``os.replace`` fail while *any* worker
    still has the file open - i.e. rotation could never happen in a multi-worker
    deployment. ``CreateFileW`` with the full share mask fixes that, and
    ``FILE_APPEND_DATA`` makes the kernel place every write at EOF.
    """
    if os.name != "nt":
        return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)

    import ctypes
    import msvcrt
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # type: ignore[attr-defined]
    kernel32.CreateFileW.restype = wintypes.HANDLE
    kernel32.CreateFileW.argtypes = (
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.LPVOID,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    )
    handle = wintypes.HANDLE(-1).value
    # Several workers start at the same instant and open the same path, and
    # Windows answers one of the racing OPEN_ALWAYS calls with ACCESS_DENIED or
    # SHARING_VIOLATION. Those are transient - the winner releases nothing, it
    # merely finishes creating - so retry briefly before reporting a genuine
    # permission problem.
    for attempt in range(_WIN_OPEN_ATTEMPTS):
        handle = kernel32.CreateFileW(
            path,
            0x0004,  # FILE_APPEND_DATA
            0x00000001 | 0x00000002 | 0x00000004,  # SHARE_READ | WRITE | DELETE
            None,
            0x00000004,  # OPEN_ALWAYS
            0x00000080,  # FILE_ATTRIBUTE_NORMAL
            None,
        )
        if handle != wintypes.HANDLE(-1).value:
            break
        error = ctypes.get_last_error()
        if error not in _WIN_OPEN_CONTENTION or attempt == _WIN_OPEN_ATTEMPTS - 1:
            raise OSError(error, f"cannot open {path} for appending")
        time.sleep(_WIN_OPEN_BACKOFF)
    try:
        return msvcrt.open_osfhandle(handle, os.O_WRONLY | os.O_APPEND)
    except OSError:  # pragma: no cover - defensive
        kernel32.CloseHandle(handle)
        raise


def _mutex_name(path: str) -> str:
    digest = hashlib.sha256(path.lower().encode("utf-8")).hexdigest()[:32]
    return f"Local\\keel-access-{digest}"


class _StreamSink:
    """stderr (or any text stream): the pre-file behaviour, unchanged."""

    def __init__(self, stream) -> None:
        self._stream = stream

    def write(self, payload: str) -> None:
        self._stream.write(payload)
        self._stream.flush()

    def maintain(self) -> None:  # nothing to rotate or reopen
        return None

    def reopen(self) -> None:
        return None

    def close(self) -> None:
        return None


class FileSink:
    """Append-only file sink, shared by every worker of one deployment.

    Multi-process safety is the whole point: the file is opened ``O_APPEND`` and
    each batch goes out as one ``write()``, which POSIX treats as an atomic
    "seek to end + write" - so N workers interleave *batches*, never lines.
    """

    def __init__(
        self,
        path: str,
        *,
        max_bytes: int = 0,
        backups: int = 3,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.path = os.path.abspath(path)
        self.max_bytes = max(0, int(max_bytes))
        self.backups = max(1, int(backups))
        self._clock = clock
        self._fd = -1
        self._inode: int | None = None
        self._mutex = None
        self._rotate_failed = False
        self._open()  # raises OSError: an unwritable log is a startup failure

    # ---- lifecycle -----------------------------------------------------
    def _open(self) -> None:
        parent = os.path.dirname(self.path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        fd = _open_append_fd(self.path)
        try:
            st = os.fstat(fd)
        except OSError:  # pragma: no cover - defensive
            os.close(fd)
            raise
        self._fd = fd
        self._inode = st.st_ino
        if self._mutex is None and os.name == "nt":
            # Rotation closes the fd but must not lose the mutex: recreate it if
            # it was disposed.
            self._mutex = _NamedMutex(_mutex_name(self.path))

    def reopen(self) -> None:
        """Pick up a file that was renamed or replaced under us."""
        try:
            if self._fd >= 0:
                os.close(self._fd)
        finally:
            self._fd = -1
            self._open()

    def close(self) -> None:
        """Release the file handle, keeping the mutex (rotation reopens)."""
        if self._fd >= 0:
            try:
                os.close(self._fd)
            except OSError:  # pragma: no cover
                pass
            self._fd = -1

    def dispose(self) -> None:
        self.close()
        if self._mutex is not None:
            self._mutex.close()
            self._mutex = None

    # ---- writing -------------------------------------------------------
    def write(self, payload: str) -> None:
        if self._fd < 0:  # pragma: no cover - closed under our feet
            raise OSError("access log is closed")
        data = payload.encode("utf-8")
        if self._mutex is None:
            while data:
                written = os.write(self._fd, data)
                if written <= 0:  # pragma: no cover - defensive
                    raise OSError("short write to the access log")
                data = data[written:]
            return
        with self._mutex:
            while data:
                written = os.write(self._fd, data)
                if written <= 0:  # pragma: no cover - defensive
                    raise OSError("short write to the access log")
                data = data[written:]

    # ---- maintenance ---------------------------------------------------
    def maintain(self) -> None:
        """Reopen after an external rotation, or rotate before it fills further.

        Called before every batch: one ``stat`` per flush is cheaper than
        noticing a rotated file by losing records, and doing it first is what
        keeps the batch out of an already-rotated file. It must not be
        time-gated - a threshold crossed by the last batch before a quiet period
        would otherwise never be acted on.
        """
        try:
            st = os.stat(self.path)
        except OSError:
            # The file disappeared (logrotate rename without create): recreate.
            self.reopen()
            return
        if self._inode is not None and st.st_ino != self._inode:
            # Somebody else rotated; our fd points at the renamed inode.
            self.reopen()
            return
        if self.max_bytes and st.st_size >= self.max_bytes:
            self._rotate(st.st_size)

    def _rotate(self, size: int) -> None:
        lock = self.path + ".lock"
        try:
            lock_fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        except FileExistsError:
            # Another worker is rotating. A lock that has been sitting there for
            # longer than a rotation could possibly take means a crash; drop it
            # so the next interval can try.
            if _lock_is_stale(lock, time.time()):
                try:
                    os.unlink(lock)
                except OSError:  # pragma: no cover
                    pass
            return
        except OSError:  # pragma: no cover - unwritable directory
            return
        try:
            os.close(lock_fd)
            # Close before renaming: Windows refuses to move a file that any
            # handle still has open, and on POSIX this also shrinks the window
            # in which a late batch could land in the rotated file.
            self.close()
            for index in range(self.backups, 0, -1):
                source = self.path if index == 1 else f"{self.path}.{index - 1}"
                target = f"{self.path}.{index}"
                if os.path.exists(source):
                    os.replace(source, target)
            self._open()
        except OSError as exc:  # pragma: no cover - rename failed (permissions)
            if not self._rotate_failed:
                # A rotation that silently never happens is indistinguishable
                # from "rotation is not configured" - say it once.
                self._rotate_failed = True
                log.warning(
                    "cannot rotate the access log %s: %s; it keeps growing",
                    self.path,
                    exc,
                )
            try:
                if self._fd < 0:
                    self._open()
            except OSError:
                pass
        else:
            self._rotate_failed = False
        finally:
            try:
                os.unlink(lock)
            except OSError:  # pragma: no cover
                pass


def _lock_is_stale(path: str, now: float) -> bool:
    try:
        return now - os.stat(path).st_mtime > _LOCK_STALE
    except OSError:
        return True


def new_request_id() -> str:
    """A short, sortable, collision-safe id (timestamp + 64 random bits)."""
    return f"{int(time.time() * 1000):011x}{secrets.token_hex(8)}"


class AccessLogger:
    def __init__(
        self,
        *,
        stream=None,
        path: str | None = None,
        max_bytes: int = 0,
        backups: int = 3,
        worker: str | None = None,
        sample_rate: float = 1.0,
        capacity: int = DEFAULT_CAPACITY,
        batch: int = DEFAULT_BATCH,
        interval: float = DEFAULT_INTERVAL,
        clock: Callable[[], float] = time.time,
        rand: Callable[[], float] = random.random,
        on_drop: Callable[[int], None] | None = None,
        start: bool = True,
    ) -> None:
        # ``path`` wins over ``stream``: a configured file is explicit intent.
        self._sink = (
            FileSink(path, max_bytes=max_bytes, backups=backups)
            if path
            else _StreamSink(stream if stream is not None else sys.stderr)
        )
        self._path = os.path.abspath(path) if path else None
        self._max_bytes = max(0, int(max_bytes))
        self._backups = max(1, int(backups))
        self._worker = worker
        self._sample_rate = max(0.0, min(1.0, sample_rate))
        self._capacity = max(1, capacity)
        self._batch = max(1, batch)
        self._interval = max(0.001, interval)
        self._clock = clock
        self._rand = rand
        self._on_drop = on_drop
        #: Queued *entry dicts*, not formatted lines: serialising here would put
        #: json.dumps on the request path (see the module docstring).
        self._queue: deque[dict[str, Any]] = deque()
        self._cv = threading.Condition()
        # Serialize consumers from dequeue through write. Producers only
        # acquire _cv and never wait for disk I/O.
        self._io_lock = threading.RLock()
        self._closed = False
        self._thread: threading.Thread | None = None
        self.recorded = 0
        self.dropped = 0
        self.sampled_out = 0
        self.write_errors = 0
        #: One warning per failure streak, not per record: a full disk would
        #: otherwise produce a warning every 100ms and bury the first one.
        self._write_failed = False
        if start:
            self._thread = threading.Thread(
                target=self._run, name="keel-access-log", daemon=True
            )
            self._thread.start()

    # ---- producer (request path) ---------------------------------------
    def record(
        self,
        *,
        method: str,
        path: str,
        status: int,
        duration: float,
        bytes_sent: int = 0,
        client: str | None = None,
        proto: str = "HTTP/1.1",
        request_id: str | None = None,
        route: str = "__default__",
        app: str | None = None,
        force: bool = False,
    ) -> None:
        """Queue one record. Never blocks, never raises.

        Only field copies happen here plus one clock read: the timestamp must be
        sampled now (flush time would lie about the request), everything else -
        the ISO-8601 rendering and the JSON encoding - is the flusher's job.
        """
        if not force and status < 400 and self._sample_rate < 1.0:
            if self._rand() >= self._sample_rate:
                self.sampled_out += 1
                return
        entry: dict[str, Any] = {
            #: Placeholder: ``_render`` turns it into the ``ts`` field. Kept as a
            #: float so the expensive formatting stays off this call.
            "_t": self._clock(),
            "level": "info",
            "logger": "keel.access",
            "request_id": request_id or new_request_id(),
            "method": method,
            "path": path,
            "route": route,
            "status": status,
            "dur_ms": round(duration * 1000.0, 3),
            "bytes": bytes_sent,
            "proto": proto,
        }
        if client:
            entry["client"] = client
        if self._worker:
            entry["worker"] = self._worker
        if app:
            entry["app"] = app
        dropped = False
        with self._cv:
            if self._closed or len(self._queue) >= self._capacity:
                self.dropped += 1
                dropped = True
            else:
                self._queue.append(entry)
                self.recorded += 1
                if len(self._queue) >= self._batch:
                    self._cv.notify()
        if dropped:
            self._notify_drop(1)

    def _notify_drop(self, count: int) -> None:
        if self._on_drop is not None:
            # Outside the lock: the callback bumps a metric counter, and the
            # flusher thread must never wait behind it.
            try:
                self._on_drop(count)
            except Exception:  # pragma: no cover - metric registry is ours
                pass

    # ---- consumer (flusher thread) -------------------------------------
    def _run(self) -> None:
        while True:
            with self._cv:
                if not self._queue and not self._closed:
                    self._cv.wait(self._interval)
            with self._io_lock:
                with self._cv:
                    batch, closed = self._take_locked()
                if batch:
                    self._write(batch)
                elif closed:
                    return

    def _take_locked(self) -> tuple[list[dict[str, Any]], bool]:
        batch: list[dict[str, Any]] = []
        while self._queue and len(batch) < self._batch:
            batch.append(self._queue.popleft())
        return batch, self._closed

    def _render(self, entry: dict[str, Any]) -> str:
        """Serialise one queued entry. Runs on the flusher thread, by design."""
        if "_t" in entry:
            entry["ts"] = _timestamp(entry.pop("_t"))
        return json.dumps(entry, separators=(",", ":"), ensure_ascii=False)

    def _write(self, batch: list[dict[str, Any]]) -> None:
        payload = "\n".join(self._render(entry) for entry in batch) + "\n"
        # Maintain *before* writing, not after. A batch written to a file that
        # was rotated away a moment ago (logrotate renamed it, or the size limit
        # was crossed by the previous batch) belongs in the new file; checking
        # afterwards sends this batch to the old inode and only notices the
        # rotation on the next flush.
        try:
            self._sink.maintain()
        except Exception as exc:  # pragma: no cover - rotation must not kill the thread
            self.write_errors += 1
            self._report_write_error(exc, "maintenance")
        try:
            self._sink.write(payload)
        except (OSError, ValueError) as exc:
            # Full disk, revoked mount, closed fd. A dead flusher thread would
            # stop logging silently, so the failure is counted and the thread
            # keeps going; the next maintain() reopens if it can.
            self.write_errors += 1
            with self._cv:
                self.dropped += len(batch)
            self._notify_drop(len(batch))
            self._report_write_error(exc, "write")
            try:
                self._sink.reopen()
            except OSError:  # pragma: no cover - still broken
                pass
        else:
            self._write_failed = False

    def _report_write_error(self, exc: BaseException, phase: str) -> None:
        """Say it once per outage: silence here looks like "no traffic"."""
        if self._write_failed:
            return
        self._write_failed = True
        log.warning(
            "access log to %s failed during %s (%s); records are dropped until "
            "it recovers",
            self._path or "stderr",
            phase,
            exc,
        )

    def set_sample_rate(self, rate: float) -> None:
        self._sample_rate = max(0.0, min(1.0, rate))

    def reconfigure(
        self,
        *,
        path: str | None = None,
        max_bytes: int | None = None,
        backups: int | None = None,
        sample_rate: float | None = None,
    ) -> None:
        """Apply a HOT-W change; the queue and the thread survive."""
        with self._io_lock:
            destination = os.path.abspath(path) if path else None
            limit = self._max_bytes if max_bytes is None else max(0, int(max_bytes))
            keep = self._backups if backups is None else max(1, int(backups))
            if destination != self._path:
                # Open first. On failure both queued and future entries must
                # still have a usable destination.
                replacement = (
                    FileSink(destination, max_bytes=limit, backups=keep)
                    if destination else _StreamSink(sys.stderr)
                )
                self.flush()
                self._dispose_sink()
                self._sink = replacement
                self._path = destination
            elif isinstance(self._sink, FileSink):
                self._sink.max_bytes = limit
                self._sink.backups = keep
            self._max_bytes, self._backups = limit, keep
            if sample_rate is not None:
                self.set_sample_rate(sample_rate)

    def _dispose_sink(self) -> None:
        if isinstance(self._sink, FileSink):
            self._sink.dispose()
        else:
            self._sink.close()

    def reopen(self) -> None:
        """Reopen the file (logrotate). No-op for stderr."""
        try:
            with self._io_lock:
                self._sink.reopen()
        except OSError as exc:  # pragma: no cover - disk gone
            self.write_errors += 1
            log.warning("cannot reopen the access log: %s", exc)

    # ---- lifecycle -----------------------------------------------------
    def flush(self) -> None:
        """Drain the queue synchronously (shutdown path)."""
        with self._io_lock:
            while True:
                with self._cv:
                    batch, _closed = self._take_locked()
                if not batch:
                    return
                self._write(batch)

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        with self._io_lock:
            self.flush()
            self._dispose_sink()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=1.0)

    @property
    def path(self) -> str | None:
        return self._path

    @property
    def pending(self) -> int:
        with self._cv:
            return len(self._queue)


def _timestamp(now: float) -> str:
    return (
        datetime.fromtimestamp(now, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def process_tag(wid: int | None = None) -> str:
    """``w3/4512`` style tag, matching the log prefix used elsewhere."""
    pid = os.getpid()
    return f"w{wid}/{pid}" if wid is not None else f"pid={pid}"
