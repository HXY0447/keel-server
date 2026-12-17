"""Admission limits and I/O timeouts.

``max_connections``, ``max_inflight``, ``body_timeout`` and ``send_timeout``
were advertised in ``Config`` (documented, validated, classified for HOT-W) but
nothing read them: a connection flood, a request flood and a stalled upload all
had exactly one outcome - the process grew until it died. These tests pin the
behaviour each knob now has.
"""

from __future__ import annotations

import asyncio
import unittest

from keel.config.snapshot import Config
from keel.errors import ClientDisconnected
from keel.runtime.server import Server
from tests.support import open_connection, pump


async def _ok_app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"ok"})


def _config(**kwargs) -> Config:
    kwargs.setdefault("host", "127.0.0.1")
    kwargs.setdefault("port", 0)
    kwargs.setdefault("lifespan", False)
    kwargs.setdefault("metrics_bind", "")
    kwargs.setdefault("access_log", False)
    return Config(**kwargs)


async def _serve(app=_ok_app, **kwargs):
    server = Server(_config(**kwargs), app)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    return server, port


async def _one_request(port: int, *, keep_alive: bool = False, head: bytes | None = None):
    """Open a connection, send one request, return (status, headers, body, writer)."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    request = head or (
        b"GET / HTTP/1.1\r\nHost: t\r\n"
        + (b"Connection: keep-alive\r\n" if keep_alive else b"Connection: close\r\n")
        + b"\r\n"
    )
    writer.write(request)
    await writer.drain()
    head_bytes = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
    lines = head_bytes.split(b"\r\n")
    status = int(lines[0].split(b" ")[1])
    headers = {}
    length = 0
    for line in lines[1:]:
        if not line:
            continue
        name, _, value = line.partition(b":")
        headers[name.strip().lower()] = value.strip()
        if name.strip().lower() == b"content-length":
            length = int(value)
    body = b""
    if length:
        body = await asyncio.wait_for(reader.readexactly(length), 5)
    elif headers.get(b"transfer-encoding", b"").lower() == b"chunked":
        while True:
            size_line = await asyncio.wait_for(reader.readline(), 5)
            size = int(size_line.split(b";")[0], 16)
            if size == 0:
                await asyncio.wait_for(reader.readline(), 5)
                break
            body += await asyncio.wait_for(reader.readexactly(size), 5)
            await asyncio.wait_for(reader.readexactly(2), 5)
    else:
        body = await asyncio.wait_for(reader.read(), 5)
    return status, headers, body, writer


class MaxConnectionsTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_connection_over_the_limit_is_refused_with_503(self):
        server, port = await _serve(max_connections=1)
        first = None
        try:
            status, _, _, first = await _one_request(port, keep_alive=True)
            self.assertEqual(status, 200)

            status, headers, body, writer = await _one_request(port)
            self.assertEqual(status, 503)
            self.assertEqual(headers.get(b"retry-after"), b"1")
            self.assertEqual(headers.get(b"connection"), b"close")
            self.assertIn(b"capacity", body)
            writer.close()

            # Only the first connection is counted, and the refusal is counted
            # separately: a scrape must be able to tell the two apart.
            self.assertEqual(server.connections, 1)
            self.assertEqual(
                server.metrics.snapshot()["keel_connections_rejected_total"],
                {("max_connections",): 1.0},
            )
            # The refused connection must not have decremented the active gauge
            # a second time on its way out.
            self.assertEqual(
                server.metrics.snapshot()["keel_connections_active"][()], 1.0
            )
        finally:
            if first is not None:
                first.close()
            await server.shutdown(timeout=5)

    async def test_zero_means_unlimited(self):
        server, port = await _serve(max_connections=0)
        writers = []
        try:
            for _ in range(4):
                status, _, _, writer = await _one_request(port, keep_alive=True)
                self.assertEqual(status, 200)
                writers.append(writer)
            self.assertEqual(server.connections, 4)
        finally:
            for writer in writers:
                writer.close()
            await server.shutdown(timeout=5)


class MaxInflightTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_request_over_the_inflight_limit_is_shed_with_503(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_app(scope, receive, send):
            started.set()
            await release.wait()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"slow"})

        server, port = await _serve(slow_app, max_inflight=1)
        held = None
        try:
            held = asyncio.create_task(_one_request(port))
            await asyncio.wait_for(started.wait(), 5)

            status, headers, body, writer = await _one_request(port)
            self.assertEqual(status, 503)
            self.assertEqual(headers.get(b"retry-after"), b"1")
            self.assertIn(b"in flight", body)
            writer.close()

            release.set()
            status, _, body, writer = await asyncio.wait_for(held, 5)
            held = None
            self.assertEqual(status, 200)
            self.assertEqual(body, b"slow")
            writer.close()
            self.assertEqual(server.metrics.snapshot()["keel_requests_total"], {
                ("GET", "__default__", "5xx"): 1, ("GET", "__default__", "2xx"): 1,
            })
        finally:
            release.set()
            if held is not None:
                held.cancel()
            await server.shutdown(timeout=5)


class BodyTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_stalled_upload_is_answered_with_408(self):
        async def echo_app(scope, receive, send):
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                if not message.get("more_body", False):
                    break
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"done"})

        protocol, transport = await open_connection(echo_app, body_timeout=0.05)
        # Two of the five promised bytes, then silence.
        protocol.data_received(
            b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\r\nab"
        )
        await pump(protocol, timeout=5)

        self.assertIn(b"HTTP/1.1 408", transport.out)
        self.assertEqual(protocol.server.metrics.snapshot()["keel_requests_total"],
                         {("POST", "__default__", "4xx"): 1})
        self.assertEqual(
            protocol.server.metrics.snapshot()["keel_http_errors_total"],
            {("408", "body"): 1.0},
        )

    async def test_a_slow_but_steady_upload_is_not_punished(self):
        """The timeout bounds the gap between chunks, not the whole upload."""

        async def echo_app(scope, receive, send):
            chunks = []
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return
                chunks.append(message.get("body", b""))
                if not message.get("more_body", False):
                    break
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send(
                {
                    "type": "http.response.body",
                    "body": b"".join(chunks),
                    "more_body": False,
                }
            )

        protocol, transport = await open_connection(echo_app, body_timeout=0.15)
        protocol.data_received(
            b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 4\r\n\r\n"
        )
        for chunk in (b"a", b"b", b"c", b"d"):
            await asyncio.sleep(0.05)
            protocol.data_received(chunk)
        await pump(protocol, timeout=5)

        self.assertIn(b"HTTP/1.1 200", transport.out)
        self.assertIn(b"abcd", transport.out)


class SendTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_write_that_never_drains_aborts_the_connection(self):
        protocol, transport = await open_connection(_ok_app, send_timeout=0.05)
        protocol.pause_writing()  # the peer stopped reading
        with self.assertRaises(ClientDisconnected):
            await asyncio.wait_for(protocol.drain(), 2)
        self.assertTrue(transport.aborted)
        self.assertEqual(
            protocol.server.metrics.snapshot()["keel_send_timeout_total"],
            {(): 1.0},
        )

    async def test_a_resumed_write_returns_without_aborting(self):
        protocol, transport = await open_connection(_ok_app, send_timeout=0.5)
        protocol.pause_writing()
        protocol.resume_writing()
        await asyncio.wait_for(protocol.drain(), 2)
        self.assertFalse(transport.aborted)


class LiveConfigTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_hot_worker_change_reaches_an_established_connection(self):
        """HOT-W promises new limits for *new* requests, including ones that
        arrive on a connection opened before the reload."""
        protocol, transport = await open_connection(_ok_app, body_timeout=30.0)
        self.assertEqual(protocol.config.body_timeout, 30.0)

        protocol.server.apply_config(
            protocol.server.config.merge(body_timeout=0.05)
        )
        self.assertEqual(protocol.config.body_timeout, 0.05)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
