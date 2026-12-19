"""Accepting from a socket that other processes also accept() on.

Windows makes this the dangerous path: when the kernel socket ends up in
blocking mode, a worker that was woken for a connection another worker won stays
parked inside ``accept()``. Because asyncio calls ``accept()`` on the loop
thread, that worker stops sending heartbeats, stops reading DRAIN, and can only
be killed - a graceful shutdown turns into a SIGTERM.

Start with a blocking listener as can happen after Windows socket duplication.
Check that the worker resets the mode and stays responsive when idle.
"""

from __future__ import annotations

import asyncio
import socket
import sys
import unittest
from unittest import mock

from keel.config.snapshot import Config
from keel.errors import BindError
from keel.net.listener import create_listener, create_listeners
from keel.runtime import server as server_mod
from keel.runtime.server import Server
from tests.support import CERT, KEY


async def hello_app(scope, receive, send):
    if scope["type"] != "http":  # pragma: no cover - lifespan
        return
    await receive()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [(b"content-length", b"2")],
        }
    )
    await send({"type": "http.response.body", "body": b"ok"})


def _listener(*, blocking: bool) -> tuple[socket.socket, int]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(64)
    sock.setblocking(blocking)
    return sock, sock.getsockname()[1]


class ThreadedAcceptTests(unittest.IsolatedAsyncioTestCase):
    async def test_localhost_serves_resolved_loopbacks_on_one_port(self):
        cfg = Config(host="localhost", port=0, lifespan=False, metrics_bind="", access_log=False)
        sockets = create_listeners(cfg)
        for sock in sockets:
            self.addCleanup(sock.close)
        port = sockets[0].getsockname()[1]
        server = Server(cfg, hello_app, listener=sockets)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 2)
        addresses = {info[4][0] for info in socket.getaddrinfo(
            "localhost", port, type=socket.SOCK_STREAM
        )}
        for host in addresses:
            with self.subTest(host=host):
                reader, writer = await asyncio.open_connection(host, port)
                try:
                    writer.write(b"GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    self.assertTrue((await asyncio.wait_for(reader.read(), 3)).endswith(b"ok"))
                finally:
                    writer.close()

    async def test_listener_rejects_duplicate_bind(self):
        cfg = Config(host="127.0.0.1", port=0, lifespan=False, metrics_bind="", access_log=False)
        with create_listener(cfg) as listener:
            busy = cfg.merge(port=listener.getsockname()[1])
            with self.assertRaises(BindError):
                with create_listener(busy):
                    pass
        server = Server(cfg, hello_app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 2)
        busy = cfg.merge(port=server._server.sockets[0].getsockname()[1])
        with self.assertRaises(BindError):
            await Server(busy, hello_app).start()

    @unittest.skipUnless(sys.platform == "win32", "Windows standalone IOCP")
    async def test_shutdown_cancels_incomplete_tls_adoption(self):
        server = Server(
            Config(
                port=0, lifespan=False, metrics_bind="", access_log=False,
                tls_certfile=CERT, tls_keyfile=KEY,
            ),
            hello_app,
        )
        await server.start()
        self.addAsyncCleanup(server.shutdown, 1)
        port = server._server.sockets[0].getsockname()[1]
        # Open TCP but never send a TLS ClientHello.
        _, writer = await asyncio.open_connection("127.0.0.1", port)
        self.addCleanup(writer.close)
        async with asyncio.timeout(2):
            while not server._adopting:
                await asyncio.sleep(0.01)
        self.assertFalse(await server.shutdown(timeout=0.05))
        self.assertFalse(server._adopting)

    async def test_blocking_listener_does_not_freeze_the_loop(self):
        listener, port = _listener(blocking=True)
        self.addCleanup(listener.close)
        server = Server(
            Config(workers=2, port=port, lifespan=False, metrics_bind="", access_log=False),
            hello_app,
            listener=listener,
        )

        ticks = 0

        async def ticker() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.005)
                ticks += 1

        beat = asyncio.create_task(ticker())
        self.addCleanup(beat.cancel)

        with mock.patch.object(server_mod, "_THREADED_ACCEPT", True):
            await server.start()

            # The listener is never handed to the loop in this mode: asyncio
            # would call accept() on the loop thread.
            self.assertIsNone(server._server)
            self.assertFalse(listener.getblocking())
            self.assertIsNotNone(server._acceptor)
            self.assertTrue(server._acceptor.is_alive())

            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
            await writer.drain()
            response = await asyncio.wait_for(reader.read(1024), timeout=5)
            writer.close()
            self.assertTrue(response.startswith(b"HTTP/1.1 200"), response)

            # Waiting for the next connection must not block the event loop.
            before = ticks
            await asyncio.sleep(0.2)
            self.assertGreater(ticks, before, "the event loop stopped turning")
            self.assertTrue(server._acceptor.is_alive())

            clean = await server.shutdown(timeout=2)
            self.assertTrue(clean)

        # The thread must observe the stop flag even without further clients.
        server._acceptor.join(3)
        self.assertFalse(server._acceptor.is_alive(), "acceptor thread did not exit")

    async def test_standalone_listener_still_uses_the_loop(self):
        """Without a shared descriptor the event loop can safely accept."""
        server = Server(Config(port=0, lifespan=False, metrics_bind="", access_log=False), hello_app)
        await server.start()
        try:
            self.assertIsNotNone(server._server)
            self.assertIsNone(server._acceptor)
            if sys.platform == "win32":
                sockets = list(server._accept_sockets)
                tasks = list(server._accept_tasks)
                self.assertTrue(sockets)
                self.assertEqual(len(tasks), len(sockets))
                await asyncio.sleep(0)
                self.assertTrue(all(not task.done() for task in tasks))
        finally:
            await server.shutdown(timeout=2)
        if sys.platform == "win32":
            self.assertTrue(all(task.done() for task in tasks))
            self.assertTrue(all(sock.fileno() == -1 for sock in sockets))


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
