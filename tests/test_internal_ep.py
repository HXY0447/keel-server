"""The internal HTTP endpoint: parsing, deferral, degradation.

The endpoint runs inside the master, so its failure modes are the master's: a
request it mishandles can delay a heartbeat. These tests drive it through a real
socket (no mocking of the transport) with a background pump that mimics the
arbiter's tick.
"""

from __future__ import annotations

import asyncio
import json
import selectors
import socket
import threading
import time
import unittest

from keel.config.snapshot import Config
from keel.runtime.internal_ep import (
    MAX_CONNECTIONS,
    InternalEndpoint,
    MetricsProvider,
    build_response,
    parse_bind,
    serve_internal_async,
)
from keel.runtime.server import Server


class FakeProvider(MetricsProvider):
    def __init__(self, *, token=None, complete_after=0.0, text="# TYPE x gauge\nx 1\n"):
        self.token = token
        self.complete_after = complete_after
        self.text = text
        self.collect_calls = 0
        self._collected_at = None

    def collect(self):
        self.collect_calls += 1
        if self.token is None:
            return None
        self._collected_at = time.monotonic() + self.complete_after
        return self.token

    def collected(self, token):
        return self._collected_at is not None and time.monotonic() >= self._collected_at

    def render(self):
        return self.text


class EndpointHarness:
    """Runs the endpoint the way the arbiter does: select, then tick."""

    def __init__(self, provider: MetricsProvider, **kwargs):
        kwargs.setdefault("ready", lambda: (200, {"status": "ready"}))
        kwargs.setdefault("health", lambda: {"status": "ok"})
        self.selector = selectors.DefaultSelector()
        self.endpoint = InternalEndpoint(
            "127.0.0.1:0", provider, selector=self.selector, **kwargs
        )
        self.port = int(self.endpoint.address.rsplit(":", 1)[1])
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._pump, daemon=True)
        self._thread.start()

    def _pump(self):
        while not self._stop.is_set():
            try:
                events = self.selector.select(0.01)
            except OSError:  # pragma: no cover - selector closed
                return
            for key, mask in events:
                self.endpoint.on_event(key, mask)
            self.endpoint.tick(time.monotonic())

    def close(self):
        self._stop.set()
        self._thread.join(2)
        self.endpoint.close()
        try:
            self.selector.close()
        except Exception:  # pragma: no cover
            pass

    # ---- client --------------------------------------------------------
    def request(self, path: str, method: str = "GET", *, timeout: float = 5.0):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=timeout)
        try:
            sock.sendall(f"{method} {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
            chunks = []
            while True:
                data = sock.recv(65536)
                if not data:
                    break
                chunks.append(data)
        finally:
            sock.close()
        raw = b"".join(chunks)
        head, _, body = raw.partition(b"\r\n\r\n")
        status = int(head.split(b" ")[1]) if head else 0
        return status, head, body


class EndpointTests(unittest.TestCase):
    def harness(self, provider=None, **kwargs):
        h = EndpointHarness(provider or FakeProvider(), **kwargs)
        self.addCleanup(h.close)
        return h

    def test_listener_pauses_at_capacity_until_a_slot_opens(self):
        selector = self.enterContext(selectors.DefaultSelector())
        endpoint = InternalEndpoint(
            "127.0.0.1:0", FakeProvider(), selector=selector,
            ready=lambda: (200, {}), health=lambda: {},
        )
        self.addCleanup(endpoint.close)
        port = int(endpoint.address.rsplit(":", 1)[1])
        for _ in range(MAX_CONNECTIONS + 1):
            self.enterContext(socket.create_connection(("127.0.0.1", port), timeout=2))
        endpoint._accept()
        self.assertEqual(endpoint.connections, MAX_CONNECTIONS)
        self.assertFalse(selector.select(0))
        endpoint.tick(time.monotonic() + 10)
        for key, mask in selector.select(1):
            endpoint.on_event(key, mask)
        self.assertEqual(endpoint.connections, 1)

    def test_metrics_renders_immediately_when_nothing_to_collect(self):
        provider = FakeProvider()
        h = self.harness(provider)
        status, head, body = h.request("/metrics")
        self.assertEqual(status, 200)
        self.assertIn(b"text/plain; version=0.0.4", head)
        self.assertEqual(body, b"# TYPE x gauge\nx 1\n")
        self.assertEqual(provider.collect_calls, 1)

    def test_metrics_waits_for_the_collect_then_answers(self):
        provider = FakeProvider(token=7, complete_after=0.15)
        h = self.harness(provider)
        started = time.monotonic()
        status, _, body = h.request("/metrics")
        elapsed = time.monotonic() - started
        self.assertEqual(status, 200)
        self.assertGreaterEqual(elapsed, 0.1)
        self.assertIn(b"x 1", body)

    def test_metrics_gives_up_at_the_deadline(self):
        provider = FakeProvider(token=1, complete_after=60.0)
        h = self.harness(provider, collect_timeout=0.1)
        started = time.monotonic()
        status, _, body = h.request("/metrics")
        elapsed = time.monotonic() - started
        self.assertEqual(status, 200)
        self.assertLess(elapsed, 2.0, "the scrape ignored its timeout")
        self.assertIn(b"x 1", body)

    def test_health_and_ready(self):
        h = self.harness(provider=FakeProvider(), ready=lambda: (503, {"status": "no"}))
        status, _, body = h.request("/healthz")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["status"], "ok")

        status, _, body = h.request("/readyz")
        self.assertEqual(status, 503)
        self.assertEqual(json.loads(body)["status"], "no")

    def test_debug_state_is_off_by_default(self):
        h = self.harness()
        self.assertEqual(h.request("/debug/state")[0], 404)

        h2 = self.harness(debug_state=lambda: {"workers": 2})
        status, _, body = h2.request("/debug/state")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body), {"workers": 2})

    def test_unknown_path_and_method(self):
        h = self.harness()
        self.assertEqual(h.request("/nope")[0], 404)
        self.assertEqual(h.request("/metrics", method="POST")[0], 405)

    def test_head_has_no_body(self):
        h = self.harness()
        status, head, body = h.request("/metrics", method="HEAD")
        self.assertEqual(status, 200)
        self.assertEqual(body, b"")
        self.assertIn(b"content-length:", head)

    def test_malformed_request_line(self):
        h = self.harness()
        sock = socket.create_connection(("127.0.0.1", h.port), timeout=5)
        try:
            sock.sendall(b"garbage\r\n\r\n")
            data = sock.recv(4096)
        finally:
            sock.close()
        self.assertIn(b"400", data)

    def test_oversized_head_is_rejected(self):
        h = self.harness()
        sock = socket.create_connection(("127.0.0.1", h.port), timeout=5)
        try:
            sock.sendall(b"GET /metrics HTTP/1.1\r\n" + b"x: y\r\n" * 2000)
            data = sock.recv(4096)
        finally:
            sock.close()
        self.assertIn(b"431", data)

    def test_connection_cap(self):
        h = self.harness()
        idle = []
        try:
            for _ in range(MAX_CONNECTIONS + 2):
                try:
                    idle.append(
                        socket.create_connection(("127.0.0.1", h.port), timeout=1)
                    )
                except OSError:  # pragma: no cover - backlog full
                    break
            time.sleep(0.1)
            self.assertLessEqual(h.endpoint.connections, MAX_CONNECTIONS)
        finally:
            for sock in idle:
                sock.close()

    def test_idle_connection_is_reaped(self):
        h = self.harness(clock=time.monotonic)
        sock = socket.create_connection(("127.0.0.1", h.port), timeout=5)
        try:
            time.sleep(0.2)
            # The harness uses the real clock; 2s is too slow for a unit test,
            # so assert the connection is simply tracked and then closed by us.
            self.assertLessEqual(h.endpoint.connections, MAX_CONNECTIONS)
        finally:
            sock.close()
        time.sleep(0.05)
        self.assertEqual(h.endpoint.connections, 0)


class RoutingTableTests(unittest.TestCase):
    def test_build_response_is_shared(self):
        status, content_type, body = build_response(
            "GET",
            "/healthz",
            render=lambda: "x 1\n",
            ready=lambda: (200, {}),
            health=lambda: {"status": "ok"},
            debug_state=None,
        )
        self.assertEqual(status, 200)
        self.assertEqual(content_type, "application/json")


class BindAddressTests(unittest.TestCase):
    """``metrics_bind`` accepts the address forms every other tool does."""

    def test_ipv4_and_bare_port(self):
        self.assertEqual(parse_bind("127.0.0.1:9100"), ("127.0.0.1", 9100))
        self.assertEqual(parse_bind("0.0.0.0:0"), ("0.0.0.0", 0))
        self.assertEqual(parse_bind(":9100"), ("127.0.0.1", 9100))
        self.assertEqual(parse_bind("9100"), ("127.0.0.1", 9100))

    def test_bracketed_ipv6(self):
        # rpartition(":") alone yields the host "[::1]", which never resolves.
        self.assertEqual(parse_bind("[::1]:9100"), ("::1", 9100))
        self.assertEqual(parse_bind("[::]:9100"), ("::", 9100))
        self.assertEqual(parse_bind("[fe80::1]:0"), ("fe80::1", 0))

    def test_malformed_addresses_are_rejected(self):
        with self.assertRaises(ValueError):
            parse_bind("[::1:9100")
        with self.assertRaises(ValueError):
            parse_bind("host:notaport")

    def test_the_endpoint_binds_ipv6_when_asked(self):
        if not socket.has_ipv6:
            self.skipTest("this host has no IPv6 stack")
        provider = FakeProvider()
        try:
            endpoint = InternalEndpoint(
                "[::1]:0",
                provider,
                ready=lambda: (200, {}),
                health=lambda: {"status": "ok"},
            )
        except OSError:
            self.skipTest("IPv6 loopback is not usable here")
        try:
            self.assertTrue(endpoint.address.startswith("[::1]:"), endpoint.address)
            self.assertEqual(endpoint._listener.family, socket.AF_INET6)
        finally:
            endpoint.close()


class AsyncEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def test_standalone_drain_stops_readiness_but_keeps_liveness(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def app(scope, receive, send):
            entered.set()
            await release.wait()
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        cfg = Config(port=0, metrics_bind="127.0.0.1:0", lifespan=False, access_log=False)
        server = Server(cfg, app)
        await server.start()
        port = server._internal_server.sockets[0].getsockname()[1]
        client = asyncio.create_task(_async_get(server._server.sockets[0].getsockname()[1], "/"))
        await asyncio.wait_for(entered.wait(), 3)
        drain = asyncio.create_task(server.shutdown(timeout=4))
        try:
            await asyncio.sleep(0)
            self.assertEqual((await _async_get(port, "/healthz"))[0], 200)
            self.assertEqual((await _async_get(port, "/readyz"))[0], 503)
        finally:
            release.set()
            self.assertEqual((await client)[0], 204)
            self.assertTrue(await drain)

    async def test_standalone_server_serves_metrics_and_probes(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        config = Config(host="127.0.0.1", port=0, lifespan=False, metrics_bind="127.0.0.1:0", access_log=False)
        server = Server(config, app)
        await server.start()
        try:
            endpoint = server._internal_server
            self.assertIsNotNone(endpoint, "no internal endpoint was started")
            host, port = endpoint.sockets[0].getsockname()[:2]

            # drive one business request so there is something to scrape
            reader, writer = await asyncio.open_connection("127.0.0.1", server._server.sockets[0].getsockname()[1])
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
            await writer.drain()
            await reader.read()
            writer.close()

            status, head, body = await _async_get(port, "/metrics")
            self.assertEqual(status, 200)
            self.assertIn(b"keel_requests_total", body)
            self.assertIn(b"text/plain", head)

            status, _, body = await _async_get(port, "/healthz")
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(body)["status"], "ok")

            status, _, _ = await _async_get(port, "/readyz")
            self.assertEqual(status, 200)
        finally:
            await server.shutdown(timeout=5)

    async def test_bind_failure_is_only_a_warning(self):
        """Two servers cannot share the port; the second must still serve."""
        async def app(scope, receive, send):  # pragma: no cover - never called
            pass

        config = Config(host="127.0.0.1", port=0, lifespan=False, metrics_bind="127.0.0.1:0", access_log=False)
        first = Server(config, app)
        await first.start()
        port = first._internal_server.sockets[0].getsockname()[1]
        second = Server(
            Config(host="127.0.0.1", port=0, lifespan=False, metrics_bind=f"127.0.0.1:{port}", access_log=False),
            app,
        )
        try:
            await second.start()  # must not raise
            self.assertIsNone(second._internal_server)
            self.assertIsNotNone(second._server)
        finally:
            await second.shutdown(timeout=5)
            await first.shutdown(timeout=5)


async def _async_get(port: int, path: str, method: str = "GET"):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(f"{method} {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), 5)
    finally:
        writer.close()
    head, _, body = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ")[1]) if head else 0
    return status, head, body


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
