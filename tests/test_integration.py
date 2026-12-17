"""Real-socket tests: the only place where the asyncio plumbing is exercised
end to end (listener, transport, drain, shutdown)."""

from __future__ import annotations

import asyncio
import logging
import unittest

from keel.config.snapshot import Config
from keel.runtime.server import Server

logging.getLogger("keel").setLevel(logging.CRITICAL)


async def hello_app(scope, receive, send):
    body = b"hello from keel"
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [
                (b"content-type", b"text/plain"),
                (b"content-length", str(len(body)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


async def start(app, **kwargs):
    kwargs.setdefault("metrics_bind", "")
    kwargs.setdefault("access_log", False)
    config = Config(host="127.0.0.1", port=0, lifespan=False, **kwargs)
    server = Server(config, app)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    return server, port


async def read_response(reader) -> bytes:
    return await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 2.0)


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_and_keep_alive(self):
        server, port = await start(hello_app)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            head = await read_response(reader)
            body = await asyncio.wait_for(reader.readexactly(15), 2.0)
            self.assertIn(b"200 OK", head)
            self.assertEqual(body, b"hello from keel")

            writer.write(b"GET /again HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            head = await read_response(reader)
            self.assertIn(b"200 OK", head)
            writer.close()
        finally:
            await server.shutdown()

    async def test_graceful_shutdown_finishes_inflight_request(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_app(scope, receive, send):
            started.set()
            await release.wait()
            body = b"finished"
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        server, port = await start(slow_app, graceful_timeout=5.0)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
        await writer.drain()
        await asyncio.wait_for(started.wait(), 2.0)

        shutdown = asyncio.create_task(server.shutdown())
        await asyncio.sleep(0.05)
        self.assertFalse(shutdown.done())

        release.set()
        data = await asyncio.wait_for(reader.read(), 5.0)
        await asyncio.wait_for(shutdown, 5.0)

        self.assertIn(b"200 OK", data)
        self.assertTrue(data.endswith(b"finished"))
        self.assertEqual(server.connections, 0)
        writer.close()

    async def test_drain_closes_idle_keepalive_connection(self):
        server, port = await start(hello_app, graceful_timeout=2.0)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
        await writer.drain()
        await read_response(reader)
        await asyncio.wait_for(reader.readexactly(15), 2.0)

        await asyncio.wait_for(server.shutdown(), 3.0)
        self.assertEqual(await asyncio.wait_for(reader.read(), 2.0), b"")
        writer.close()

    async def test_post_body_over_real_socket(self):
        async def echo(scope, receive, send):
            chunks = []
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                chunks.append(message.get("body", b""))
                if not message.get("more_body", False):
                    break
            body = b"".join(chunks)
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        server, port = await start(echo)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            payload = b"x" * 4096
            writer.write(
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: "
                + str(len(payload)).encode()
                + b"\r\n\r\n"
                + payload
            )
            await writer.drain()
            head = await read_response(reader)
            self.assertIn(b"200 OK", head)
            body = await asyncio.wait_for(reader.readexactly(len(payload)), 2.0)
            self.assertEqual(body, payload)
            writer.close()
        finally:
            await server.shutdown()

    async def test_metrics_after_requests(self):
        server, port = await start(hello_app)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            await read_response(reader)
            await asyncio.wait_for(reader.readexactly(15), 2.0)
            writer.close()
            await asyncio.sleep(0.05)

            snapshot = server.metrics_snapshot()
            self.assertEqual(snapshot["keel_requests_total"][("GET", "__default__", "2xx")], 1.0)
            self.assertIn("keel_request_duration_seconds", snapshot)
        finally:
            await server.shutdown()


if __name__ == "__main__":
    unittest.main()
