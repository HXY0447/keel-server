"""Config and source watching, without threads.

The master must stay single-threaded (fork safety and the "no hidden scheduler"
rule), so there is no inotify thread and no watchdog dependency here. On every
tick the watcher compares a small ``path -> (mtime, size)`` map; that is a
``stat`` per file, which is cheap at the interval this runs (1 s by default),
and it behaves identically on Linux, macOS and Windows.

The intended production trigger is ``SIGHUP`` - watching exists for development
convenience, which is why ``reload_dirs`` is empty by default: watching a source
tree is not something a production process should spend cycles on.

Two details make this usable rather than annoying:

* **debounce**: editors save by writing a temporary file and renaming it, which
  is two filesystem events for one save. Firing on the first one reloads a
  half-written file. The watcher waits ``debounce`` seconds of quiet.
* **filtering**: ``__pycache__``, ``*.pyc``, swap files and VCS metadata churn
  constantly and never change behaviour.
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Callable, Iterable

__all__ = ["ConfigWatcher"]

_IGNORED_DIRS = frozenset(
    {
        "__pycache__",
        ".git",
        ".hg",
        ".svn",
        ".venv",
        "venv",
        "node_modules",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".tox",
    }
)
_IGNORED_SUFFIXES = (".pyc", ".pyo", ".swp", ".swx", ".tmp", ".bak", "~")
#: Cap on how many files a directory watch will look at. A tree larger than this
#: is not a config directory, it is a mistake.
MAX_WATCHED_FILES = 2000


class ConfigWatcher:
    def __init__(
        self,
        path: str | os.PathLike | None,
        *,
        dirs: Iterable[str | os.PathLike] = (),
        certificates: Iterable[str | os.PathLike] = (),
        interval: float = 1.0,
        debounce: float = 0.3,
        clock: Callable[[], float] = time.monotonic,
        max_files: int = MAX_WATCHED_FILES,
    ) -> None:
        self._path = Path(path) if path else None
        self._dirs = [Path(d) for d in dirs]
        self._certificates = {str(Path(p)) for p in certificates}
        self._interval = max(0.0, interval)
        self._debounce = max(0.0, debounce)
        self._clock = clock
        self._max_files = max_files
        self._seen: dict[str, tuple[int, int]] = {}
        self._last_scan = -1e9
        self._pending_since: float | None = None
        self._primed = False
        #: Paths that changed in the scan that armed the current debounce.
        self.changed: tuple[str, ...] = ()
        self.scans = 0

    @property
    def enabled(self) -> bool:
        if self._interval <= 0:
            return False
        return self._path is not None or bool(self._dirs or self._certificates)

    @property
    def code_changed(self) -> bool:
        """Did the trigger come from a watched directory rather than the config?

        The distinction decides what a reload can do. A config edit is settled by
        diffing two snapshots; a ``.py`` edit has no representation in the config
        at all, so diffing finds nothing to do and the reload is a no-op - only
        new processes can pick it up. Without this flag the arbiter cannot tell
        the two apart and one of them silently does nothing.
        """
        return any(p != str(self._path) and p not in self._certificates for p in self.changed)

    @property
    def certificates_changed(self) -> bool:
        return bool(self._certificates.intersection(self.changed))

    def poll(self, now: float | None = None) -> bool:
        """Return True once, ``debounce`` seconds after something changed."""
        if not self.enabled:
            return False
        now = self._clock() if now is None else now

        if now - self._last_scan >= self._interval:
            self._last_scan = now
            self.scans += 1
            pending = self.changed if self._pending_since is not None else ()
            if self._scan():
                self.changed = tuple(sorted(set(self.changed).union(pending)))
                self._pending_since = now

        if self._pending_since is None:
            return False
        if now - self._pending_since < self._debounce:
            return False
        self._pending_since = None
        return True

    # ---- scanning ------------------------------------------------------
    def _scan(self) -> bool:
        current = self._snapshot()
        if not self._primed:
            # The first pass only establishes the baseline; otherwise every
            # start would immediately report "everything changed".
            self._seen = current
            self._primed = True
            return False
        changed = current != self._seen
        if changed:
            # Remember *what* changed, not just that something did: the arbiter
            # needs to know whether it can settle this by diffing the config.
            self.changed = tuple(
                sorted(
                    path
                    for path in current.keys() | self._seen.keys()
                    if current.get(path) != self._seen.get(path)
                )
            )
            self._seen = current
        return changed

    def _snapshot(self) -> dict[str, tuple[int, int]]:
        state: dict[str, tuple[int, int]] = {}
        if self._path is not None:
            self._add(state, self._path)
        for cert in self._certificates:
            self._add(state, Path(cert))
        budget = self._max_files
        for directory in self._dirs:
            for path in _walk(directory, budget):
                self._add(state, path)
                budget -= 1
                if budget <= 0:
                    break
            if budget <= 0:
                break
        return state

    def _add(self, state: dict[str, tuple[int, int]], path: Path) -> None:
        try:
            info = path.stat()
        except OSError:
            # A deleted file is a change: the next reload will fail to parse and
            # report it, which is the honest outcome.
            state[str(path)] = (-1, -1)
            return
        state[str(path)] = (info.st_mtime_ns, info.st_size)


def _walk(root: Path, budget: int):
    """Yield files under ``root``, skipping noise, bounded by ``budget``."""
    queued = 0
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in _IGNORED_DIRS]
        for name in filenames:
            if name.endswith(_IGNORED_SUFFIXES):
                continue
            if name.startswith(".") and name != ".env":
                continue
            yield Path(dirpath) / name
            queued += 1
            if queued >= budget:
                return
