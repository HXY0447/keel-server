"""Test doubles.

``MemoryTransport`` lets the whole HTTP layer be exercised without sockets:
feed bytes in, inspect bytes out. Real-socket coverage lives in
``test_integration.py``.
"""

from __future__ import annotations

import asyncio

from keel.config.snapshot import Config
from keel.runtime.server import Server


class MemoryTransport(asyncio.Transport):
    def __init__(self) -> None:
        super().__init__()
        self.out = bytearray()
        self.closed = False
        self.aborted = False
        self.reading_paused = False
        self._protocol = None
        self._loop = None
        self._extra = {
            "peername": ("127.0.0.1", 54321),
            "sockname": ("127.0.0.1", 8000),
            "socket": None,
        }

    def bind(self, protocol) -> None:
        self._protocol = protocol
        self._loop = asyncio.get_running_loop()

    # ---- asyncio.Transport --------------------------------------------
    def write(self, data) -> None:  # type: ignore[override]
        if self.closed:
            raise ConnectionResetError("transport closed")
        self.out += data

    def writelines(self, chunks) -> None:
        for chunk in chunks:
            self.write(chunk)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        if self._protocol is not None and self._loop is not None:
            self._loop.call_soon(self._protocol.connection_lost, None)

    def abort(self) -> None:
        self.aborted = True
        self.close()

    def is_closing(self) -> bool:
        return self.closed

    def get_extra_info(self, name, default=None):
        return self._extra.get(name, default)

    def set_write_buffer_limits(self, high=None, low=None) -> None:
        pass

    def get_write_buffer_size(self) -> int:
        return 0

    def can_write_eof(self) -> bool:
        return False

    def pause_reading(self) -> None:
        self.reading_paused = True

    def resume_reading(self) -> None:
        self.reading_paused = False

    # ---- test helpers --------------------------------------------------
    @property
    def text(self) -> str:
        return self.out.decode("latin-1")

    def take(self) -> bytes:
        data = bytes(self.out)
        self.out.clear()
        return data


def available_parsers() -> list[str]:
    from keel.protocol.parser import cpp_available, httptools_available

    backends = ["h11"]
    if httptools_available():
        backends.append("httptools")
    if cpp_available():
        backends.append("cpp")
    return backends


def make_server(app, **config_kwargs) -> Server:
    config_kwargs.setdefault("lifespan", False)
    # Tests must not fight over a fixed port; the endpoint has its own tests.
    config_kwargs.setdefault("metrics_bind", "")
    config_kwargs.setdefault("access_log", False)
    return Server(Config(**config_kwargs), app)


async def open_connection(app, **config_kwargs):
    """Return (protocol, transport) wired together, without listening."""
    from keel.protocol.http1 import HTTP1Protocol

    server = make_server(app, **config_kwargs)
    protocol = HTTP1Protocol(server)
    transport = MemoryTransport()
    transport.bind(protocol)
    protocol.connection_made(transport)
    return protocol, transport


async def pump(protocol, data: bytes = b"", timeout: float = 2.0) -> None:
    """Feed data and wait until the connection pump goes idle."""
    if data:
        protocol.data_received(data)
    task = protocol._task
    if task is not None and not task.done():
        await asyncio.wait_for(asyncio.shield(task), timeout)


# ---------------------------------------------------------------------------
# TLS helpers (shared by the TLS tests and the supervised reload test)
# ---------------------------------------------------------------------------
import socket
import ssl
from pathlib import Path

CERTS = Path(__file__).resolve().parent / "certs"
CERT = str(CERTS / "server.crt")
KEY = str(CERTS / "server.key")
CERT2 = str(CERTS / "server2.crt")
KEY2 = str(CERTS / "server2.key")
CA = str(CERTS / "ca.crt")
CLIENT_CERT = str(CERTS / "client.crt")
CLIENT_KEY = str(CERTS / "client.key")


def cert_der(path: str) -> bytes:
    """DER of a PEM fixture, so "which certificate was presented" is exact."""
    return ssl.PEM_cert_to_DER_cert(Path(path).read_text(encoding="ascii"))


def client_context(
    *,
    alpn=None,
    verify: bool = True,
    client_cert: bool = False,
    max_version=None,
    min_version=None,
) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=CA if verify else None)
    if not verify:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    if client_cert:
        context.load_cert_chain(certfile=CLIENT_CERT, keyfile=CLIENT_KEY)
    if alpn:
        context.set_alpn_protocols(alpn)
    if max_version is not None:
        context.maximum_version = max_version
    if min_version is not None:
        context.minimum_version = min_version
    return context


def peer_cert_der(port: int, host: str = "localhost", timeout: float = 10.0) -> bytes:
    """DER of the certificate the server presents for ``host`` (SNI applied)."""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as raw:
        context = client_context(verify=False)
        with context.wrap_socket(raw, server_hostname=host) as tls:
            der = tls.getpeercert(binary_form=True)
            assert der
            return der


def tls_request(
    port: int,
    path: str = "/",
    *,
    context=None,
    host: str = "localhost",
    timeout: float = 10.0,
) -> bytes:
    """One blocking HTTPS request, read until the server closes."""
    context = context or client_context()
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as raw:
        with context.wrap_socket(raw, server_hostname=host) as tls:
            tls.sendall(
                f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode()
            )
            chunks = []
            while True:
                data = tls.recv(65536)
                if not data:
                    break
                chunks.append(data)
            return b"".join(chunks)
