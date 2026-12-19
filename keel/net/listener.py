"""Listening socket ownership.

The socket is created by the Master *before* any worker exists and inherited by
every worker. Three consequences drive this module:

1. Socket sharing options belong to the master. Windows requires exclusive
   ownership, while POSIX permits reusing a recently closed address.
2. The socket must never be closed by a worker on shutdown - only the Master
   owns the bind. A worker closing its descriptor removes it from the shared
   accept group, which is what we want, but the Master keeps accepting for the
   remaining workers.
3. ``--fd`` and ``--uds`` must produce the same object shape, so the arbiter
   never needs to branch on address family.
"""

from __future__ import annotations

import errno
import os
import socket
import stat
from pathlib import Path

from keel.errors import BindError

__all__ = ["create_listener", "create_listeners", "close_listener", "set_nonblocking"]


def set_nonblocking(sock: socket.socket) -> socket.socket:
    sock.setblocking(False)
    try:
        sock.set_inheritable(False)
    except (AttributeError, OSError):  # pragma: no cover - platform quirk
        pass
    return sock


def create_listeners(config) -> tuple[socket.socket, ...]:
    """Bind both loopback families when localhost resolves to both.

    Keep explicit addresses, inherited descriptors and Unix sockets singular.
    Never substitute a wildcard for loopback or silently ignore a busy port.
    """
    if config.fd is not None or config.uds or config.host.lower() != "localhost":
        return (create_listener(config),)
    sockets = []
    port = config.port
    try:
        hosts = dict.fromkeys(info[4][0] for info in _tcp_addresses(config))
        for host in hosts:
            try:
                sock = create_listener(config.merge(host=host, port=port))
            except BindError as exc:
                cause = exc.__cause__
                if isinstance(cause, OSError) and cause.errno in (
                    errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL
                ):
                    continue
                raise
            sockets.append(sock)
            port = sock.getsockname()[1]  # share the chosen ephemeral port
        if not sockets:
            raise BindError("no loopback address available for localhost")
        return tuple(sockets)
    except BaseException:
        for sock in sockets:
            sock.close()
        raise


def create_listener(config) -> socket.socket:
    """Create, bind and listen. Raises :class:`BindError` on any failure."""
    if config.fd is not None:
        return _from_fd(config)

    sock = None
    try:
        if config.uds:
            sock = _bind_uds(config)
        else:
            sock = _bind_tcp(config)
        sock.listen(config.backlog)
        return set_nonblocking(sock)
    except BindError:
        if sock is not None:
            sock.close()
        raise
    except OSError as exc:
        if sock is not None:
            sock.close()
        raise BindError(f"cannot listen on {config.address}: {exc}") from exc


def _from_fd(config) -> socket.socket:
    try:
        sock = socket.socket(fileno=config.fd)
    except OSError as exc:
        raise BindError(f"cannot adopt fd {config.fd}: {exc}") from exc
    sock.setblocking(False)
    # Duplicated into a Python object: closing it later must not close the
    # caller's descriptor, which is why we detach instead of closing.
    return sock


def _tcp_addresses(config):
    try:
        infos = socket.getaddrinfo(
            config.host, config.port, type=socket.SOCK_STREAM, flags=socket.AI_PASSIVE
        )
    except OSError as exc:
        raise BindError(f"cannot resolve listen address {config.host!r}: {exc}") from exc
    if not infos:
        raise BindError(f"cannot resolve listen address {config.host!r}")
    if config.host.lower() == "localhost":
        # The single-socket API prefers the same family as the default host.
        infos.sort(key=lambda info: info[0] != socket.AF_INET)
    return infos


def _bind_tcp(config) -> socket.socket:
    family, socktype, proto, _canon, sockaddr = _tcp_addresses(config)[0]
    sock = socket.socket(family, socktype, proto)
    try:
        if os.name == "nt":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if config.reuse_port and hasattr(socket, "SO_REUSEPORT"):
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        if family == socket.AF_INET6 and config.host in ("::", ""):
            # Dual-stack only when the user asked for the wildcard.
            try:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:  # pragma: no cover - not all stacks allow it
                pass
        sock.bind(sockaddr)
        return sock
    except BaseException:
        sock.close()
        raise


def _bind_uds(config) -> socket.socket:
    path = Path(config.uds)
    parent = path.parent
    if not parent.exists():
        raise BindError(f"socket directory does not exist: {parent}")
    if path.exists() or path.is_symlink():
        # A stale socket file is normal after a crash; anything else is a
        # configuration mistake we must not silently delete.
        try:
            mode = os.lstat(path).st_mode
        except OSError as exc:  # pragma: no cover - race
            raise BindError(f"cannot stat {path}: {exc}") from exc
        if not stat.S_ISSOCK(mode):
            raise BindError(f"refusing to remove non-socket path: {path}")
        try:
            os.unlink(path)
        except OSError as exc:
            raise BindError(f"cannot remove stale socket {path}: {exc}") from exc
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.bind(str(path))
    try:
        os.chmod(path, 0o666)
    except OSError as exc:  # pragma: no cover - unusual fs
        raise BindError(f"cannot chmod socket {path}: {exc}") from exc
    return sock


def close_listener(sock: socket.socket | None, config=None) -> None:
    """Close the Master's listener, removing a UDS path if we created it."""
    if sock is None:
        return
    try:
        sock.close()
    except OSError as exc:  # pragma: no cover
        if exc.errno not in (errno.EBADF, errno.ENOTSOCK):
            raise
    if config is not None and config.uds:
        try:
            os.unlink(config.uds)
        except FileNotFoundError:
            pass
        except OSError:  # pragma: no cover
            pass
