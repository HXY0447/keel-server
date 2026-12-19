"""WSGI adapter: environ, streaming, backpressure, failure modes.

These tests use a real listening socket because almost everything interesting
about the WSGI path happens *between* the loop and a worker thread - a mocked
transport would hide exactly the bugs this file is meant to catch (a blocked
producer, a lost body byte, a connection that should have been closed).
"""

from __future__ import annotations

import asyncio
import io
import tempfile
import threading
import unittest
from pathlib import Path

from keel.apps.pool import BoundedExecutor, PoolSaturated
from keel.apps.wsgi import WSGIAdapter
from keel.config.snapshot import Config
from keel.runtime.server import Server

try:  # optional: the acceptance test for M2, skipped when Flask is absent
    import flask
except Exception:  # pragma: no cover - optional dependency
    flask = None


# ----------------------------------------------------------------------------
# helpers
# ----------------------------------------------------------------------------
async def start_wsgi(app, **kwargs):
    kwargs.setdefault("lifespan", False)
    kwargs.setdefault("threads", 2)
    kwargs.setdefault("metrics_bind", "")
    kwargs.setdefault("access_log", False)
    config = Config(host="127.0.0.1", port=0, **kwargs)
    server = Server(config, app)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    return server, port


async def read_response(reader, timeout: float = 5.0):
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
    headers: dict[bytes, bytes] = {}
    for line in head.split(b"\r\n")[1:]:
        if not line:
            continue
        name, _, value = line.partition(b":")
        headers[name.strip().lower()] = value.strip()
    body = b""
    if b"content-length" in headers:
        length = int(headers[b"content-length"])
        if length:
            body = await asyncio.wait_for(reader.readexactly(length), timeout)
    elif headers.get(b"transfer-encoding", b"").lower() == b"chunked":
        chunks = []
        while True:
            line = await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout)
            size = int(line.split(b";")[0], 16)
            if size == 0:
                await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout)
                break
            chunks.append(await asyncio.wait_for(reader.readexactly(size), timeout))
            await asyncio.wait_for(reader.readexactly(2), timeout)
        body = b"".join(chunks)
    return head, headers, body


async def call(port: int, raw: bytes, timeout: float = 5.0):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        writer.write(raw)
        await writer.drain()
        return await read_response(reader, timeout)
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionResetError, OSError):
            pass


def simple_app(body: bytes = b"ok", status: str = "200 OK", headers=()):
    def app(environ, start_response):
        start_response(status, list(headers))
        return [body]

    return app


# ----------------------------------------------------------------------------
# environ
# ----------------------------------------------------------------------------
class EnvironTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.seen: dict = {}

        def app(environ, start_response):
            self.seen = environ
            start_response("200 OK", [("content-length", "0")])
            return [b""]

        self.server, self.port = await start_wsgi(app)

    async def asyncTearDown(self):
        await self.server.shutdown(timeout=5)

    async def test_pep3333_fields(self):
        await call(
            self.port,
            b"GET /a%20b/c?x=1&y=%20 HTTP/1.1\r\n"
            b"Host: example.org\r\n"
            b"X-Custom-Thing: one\r\n"
            b"X-Custom-Thing: two\r\n"
            b"Connection: close\r\n\r\n",
        )
        env = self.seen
        self.assertEqual(env["REQUEST_METHOD"], "GET")
        # Percent-decoded, then round-tripped through latin-1 (PEP 3333).
        self.assertEqual(env["PATH_INFO"], "/a b/c")
        self.assertEqual(env["QUERY_STRING"], "x=1&y=%20")
        self.assertEqual(env["RAW_URI"], "/a%20b/c?x=1&y=%20")
        self.assertEqual(env["SERVER_PROTOCOL"], "HTTP/1.1")
        self.assertEqual(env["HTTP_HOST"], "example.org")
        self.assertEqual(env["HTTP_X_CUSTOM_THING"], "one, two")
        self.assertEqual(env["wsgi.version"], (1, 0))
        self.assertEqual(env["wsgi.url_scheme"], "http")
        self.assertFalse(env["wsgi.run_once"])
        self.assertFalse(env["wsgi.multiprocess"])
        self.assertTrue(env["wsgi.multithread"])
        self.assertTrue(hasattr(env["wsgi.input"], "read"))
        self.assertTrue(callable(env["wsgi.errors"].write))
        self.assertTrue(callable(env["wsgi.file_wrapper"]))
        self.assertEqual(env["SERVER_PORT"], str(self.port))
        self.assertEqual(env["REMOTE_ADDR"], "127.0.0.1")
        # A request without a body must not advertise framing headers.
        self.assertNotIn("CONTENT_LENGTH", env)
        self.assertNotIn("CONTENT_TYPE", env)

    async def test_script_name_strips_root_path(self):
        await self.server.shutdown(timeout=5)
        self.server, self.port = await start_wsgi(
            lambda environ, start_response: (
                self.seen.update(environ),
                start_response("204 No Content", []),
                [],
            )[-1],
            root_path="/api",
        )
        await call(self.port, b"GET /api/users HTTP/1.1\r\nHost: t\r\n\r\n")
        self.assertEqual(self.seen["SCRIPT_NAME"], "/api")
        self.assertEqual(self.seen["PATH_INFO"], "/users")


# ----------------------------------------------------------------------------
# request body
# ----------------------------------------------------------------------------
class RequestBodyTests(unittest.IsolatedAsyncioTestCase):
    async def test_body_timeout_and_limit_return_a_single_http_error(self):
        def app(environ, start_response):
            environ["wsgi.input"].read()
            start_response("200 OK", [])
            return [b"unexpected"]

        server, port = await start_wsgi(app, body_timeout=0.1, max_body_size=4)
        self.addAsyncCleanup(server.shutdown, timeout=5)
        for body, status in (
            (b"Content-Length: 4\r\n\r\na", 408),
            (b"Transfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n", 413),
        ):
            head, headers, _ = await call(port, b"POST / HTTP/1.1\r\nHost: x\r\n" + body)
            self.assertTrue(head.startswith(f"HTTP/1.1 {status} ".encode()), head)
            self.assertEqual(headers[b"connection"], b"close")
        self.assertEqual(server.metrics.snapshot()["keel_http_errors_total"],
                         {("408", "body"): 1, ("413", "body"): 1})

    async def test_wsgi_stream_timeout_aborts_a_partial_response(self):
        from tests.support import open_connection, pump

        release = threading.Event()

        def app(environ, start_response):
            start_response("200 OK", [])
            yield b"first"
            release.wait(3)
            yield b"last"

        proto, transport = await open_connection(app, request_timeout=0.2)
        await proto.server.adapter.startup()
        try:
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" * 2)
            self.assertTrue(transport.aborted)
            self.assertIn("first", transport.text)
            self.assertEqual(transport.text.count("HTTP/1.1"), 1)
        finally:
            release.set()
            await proto.server.adapter.shutdown()

    async def test_reloaded_drain_budget_reaches_the_wsgi_adapter(self):
        server, port = await start_wsgi(simple_app(), max_drain_bytes=100)
        self.addAsyncCleanup(server.shutdown, timeout=5)
        server.apply_config(server.config.merge(max_drain_bytes=1))
        _, headers, _ = await call(port, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nhi")
        self.assertEqual(headers[b"connection"], b"close")

    async def test_read_by_size_and_to_eof(self):
        def app(environ, start_response):
            stream = environ["wsgi.input"]
            first = stream.read(5)
            second = stream.read(5)
            rest = stream.read()
            body = b"|".join([first, second, rest])
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        server, port = await start_wsgi(app)
        try:
            _, _, body = await call(
                port,
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 13\r\n\r\nhello world!!",
            )
            self.assertEqual(body, b"hello| worl|d!!")
        finally:
            await server.shutdown(timeout=5)

    async def test_readline_and_iteration(self):
        def app(environ, start_response):
            lines = list(environ["wsgi.input"])
            body = b"".join(b"<%s>" % line.strip() for line in lines)
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        server, port = await start_wsgi(app)
        try:
            payload = b"a\nbb\nccc\ndd"
            _, _, body = await call(
                port,
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: %d\r\n\r\n" % len(payload)
                + payload,
            )
            self.assertEqual(body, b"<a><bb><ccc><dd>")
        finally:
            await server.shutdown(timeout=5)

    async def test_chunked_request_body(self):
        chunks = [b"alpha", b"bravo", b"charlie"]

        def app(environ, start_response):
            body = environ["wsgi.input"].read()
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        server, port = await start_wsgi(app)
        try:
            raw = (
                b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
                + b"".join(b"%x\r\n%s\r\n" % (len(c), c) for c in chunks)
                + b"0\r\n\r\n"
            )
            _, _, body = await call(port, raw)
            self.assertEqual(body, b"".join(chunks))
        finally:
            await server.shutdown(timeout=5)

    async def test_chunked_body_advertises_wsgi_input_terminated(self):
        """A length-less body must say "read to EOF" (the Gunicorn extension).

        Werkzeug and Django both honour ``wsgi.input_terminated``; without it a
        chunked request body reads as empty even though the bytes arrived.
        """
        seen = {}

        def app(environ, start_response):
            seen["terminated"] = environ.get("wsgi.input_terminated")
            seen["length"] = environ.get("CONTENT_LENGTH")
            body = environ["wsgi.input"].read() if seen["terminated"] else b""
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        server, port = await start_wsgi(app)
        try:
            raw = (
                b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
                b"5\r\nalpha\r\n0\r\n\r\n"
            )
            _, _, body = await call(port, raw)
            self.assertTrue(seen["terminated"], "chunked request must set wsgi.input_terminated")
            self.assertIsNone(seen["length"])
            self.assertEqual(body, b"alpha")
        finally:
            await server.shutdown(timeout=5)

        # ... and it must not appear when the length is known.
        server, port = await start_wsgi(app)
        try:
            raw = (
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\r\nalpha"
            )
            await call(port, raw)
            self.assertIsNone(seen["terminated"])
            self.assertEqual(seen["length"], "5")
        finally:
            await server.shutdown(timeout=5)

    async def test_unread_body_is_drained_so_keep_alive_survives(self):
        def app(environ, start_response):
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_wsgi(app)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            try:
                writer.write(
                    b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 100\r\n\r\n"
                    + b"x" * 100
                )
                await writer.drain()
                _, _, body = await read_response(reader)
                self.assertEqual(body, b"ok")

                # The unread body was discarded, so the next request parses.
                writer.write(b"GET /second HTTP/1.1\r\nHost: t\r\n\r\n")
                await writer.drain()
                head, _, body = await read_response(reader)
                self.assertIn(b"200 OK", head)
                self.assertEqual(body, b"ok")
            finally:
                writer.close()
        finally:
            await server.shutdown(timeout=5)

    async def test_drain_budget_applies_only_to_unread_tail(self):
        size = 1024 * 1024 + 16

        def app(environ, start_response):
            start_response("200 OK", [])
            if environ["REQUEST_METHOD"] == "POST":
                unread = int(environ["PATH_INFO"][1:])
                data = environ["wsgi.input"].read(size - unread)
                return [str(len(data)).encode()]
            return [b"ok"]

        server, port = await start_wsgi(app, max_drain_bytes=16)
        self.addAsyncCleanup(server.shutdown, timeout=5)
        for unread in (0, 16, 17):
            with self.subTest(unread=unread):
                reader, writer = await asyncio.open_connection("127.0.0.1", port)
                try:
                    writer.write(
                        f"POST /{unread} HTTP/1.1\r\nHost: t\r\nContent-Length: {size}\r\n\r\n".encode()
                        + b"x" * size
                    )
                    await writer.drain()
                    _, headers, body = await read_response(reader)
                    self.assertEqual(body, str(size - unread).encode())
                    if unread > 16:
                        self.assertEqual(headers.get(b"connection"), b"close")
                        continue
                    self.assertNotEqual(headers.get(b"connection"), b"close")
                    writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
                    await writer.drain()
                    self.assertEqual((await read_response(reader))[2], b"ok")
                finally:
                    writer.close()

    async def test_body_too_large_to_drain_announces_close(self):
        def app(environ, start_response):
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_wsgi(app, max_drain_bytes=16)
        try:
            head, _, body = await call(
                port,
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 1024\r\n\r\n"
                + b"x" * 1024,
            )
            self.assertEqual(body, b"ok")
            self.assertIn(b"connection: close", head.lower())
        finally:
            await server.shutdown(timeout=5)


# ----------------------------------------------------------------------------
# response construction
# ----------------------------------------------------------------------------
class ResponseTests(unittest.IsolatedAsyncioTestCase):
    async def test_delayed_single_chunk_infers_length_before_sending_headers(self):
        loop = asyncio.get_running_loop()
        release = threading.Event()

        def app(environ, start_response):
            start_response("200 OK", [])
            loop.call_soon_threadsafe(loop.call_soon, release.set)
            if not release.wait(2):
                raise TimeoutError
            return [b"hello"]

        server, port = await start_wsgi(app)
        self.addAsyncCleanup(server.shutdown, timeout=5)
        _, headers, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
        self.assertEqual(headers[b"content-length"], b"5")
        self.assertEqual(body, b"hello")

    async def test_write_callable_is_interleaved_in_order(self):
        def app(environ, start_response):
            write = start_response("200 OK", [("content-type", "text/plain")])
            write(b"one")
            return [b"two", b"three"]

        server, port = await start_wsgi(app)
        try:
            head, headers, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"200 OK", head)
            self.assertEqual(body, b"onetwothree")
            # No content-length was declared, so the framing must be chunked.
            self.assertEqual(headers.get(b"transfer-encoding"), b"chunked")
        finally:
            await server.shutdown(timeout=5)

    async def test_empty_iterable_still_sends_headers(self):
        def app(environ, start_response):
            start_response("204 No Content", [("x-test", "1")])
            return []

        server, port = await start_wsgi(app)
        try:
            head, headers, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"204 No Content", head)
            self.assertEqual(headers[b"x-test"], b"1")
            self.assertEqual(body, b"")
        finally:
            await server.shutdown(timeout=5)

    async def test_single_chunk_infers_content_length(self):
        server, port = await start_wsgi(simple_app(b"hello"))
        try:
            _, headers, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertEqual(headers[b"content-length"], b"5")
            self.assertEqual(body, b"hello")
        finally:
            await server.shutdown(timeout=5)

    async def test_str_chunks_are_encoded_latin1(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return ["caf\u00e9"]

        server, port = await start_wsgi(app)
        try:
            _, _, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertEqual(body, "café".encode("latin-1"))
        finally:
            await server.shutdown(timeout=5)

    async def test_hop_by_hop_headers_are_dropped(self):
        server, port = await start_wsgi(
            simple_app(
                b"x",
                headers=[
                    ("content-length", "1"),
                    ("Transfer-Encoding", "chunked"),
                    ("Connection", "keep-alive"),
                ],
            )
        )
        try:
            head, headers, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertEqual(body, b"x")
            self.assertEqual(headers[b"content-length"], b"1")
            self.assertNotIn(b"transfer-encoding", headers)
        finally:
            await server.shutdown(timeout=5)

    async def test_head_request_suppresses_the_body(self):
        server, port = await start_wsgi(simple_app(b"abcdef"))
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"HEAD / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 5)
            writer.close()
            head, _, _ = raw.partition(b"\r\n\r\n")
            # The declared length survives, the bytes do not.
            self.assertIn(b"content-length: 6", head.lower())
            self.assertEqual(raw.split(b"\r\n\r\n", 1)[1], b"")
        finally:
            await server.shutdown(timeout=5)

    async def test_iterable_close_is_called(self):
        closed = threading.Event()

        class Body:
            def __iter__(self):
                return iter([b"payload"])

            def close(self):
                closed.set()

        def app(environ, start_response):
            start_response("200 OK", [])
            return Body()

        server, port = await start_wsgi(app)
        try:
            await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertTrue(closed.wait(2), "the iterable was not closed")
        finally:
            await server.shutdown(timeout=5)

    async def test_file_wrapper_streams(self):
        payload = b"0123456789" * 1000
        with tempfile.NamedTemporaryFile(suffix=".bin", delete=False) as handle:
            handle.write(payload)
            path = Path(handle.name)

        def app(environ, start_response):
            wrapper = environ["wsgi.file_wrapper"]
            start_response("200 OK", [("content-length", str(len(payload)))])
            return wrapper(open(path, "rb"), 4096)

        server, port = await start_wsgi(app)
        try:
            _, _, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n", timeout=10)
            self.assertEqual(len(body), len(payload))
            self.assertEqual(body, payload)
        finally:
            path.unlink(missing_ok=True)
            await server.shutdown(timeout=5)


# ----------------------------------------------------------------------------
# failures
# ----------------------------------------------------------------------------
class FailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_exception_before_start_returns_500(self):
        def app(environ, start_response):
            raise RuntimeError("boom")

        server, port = await start_wsgi(app)
        try:
            head, _, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"500 Internal Server Error", head)
            self.assertEqual(body, b"Internal Server Error")
        finally:
            await server.shutdown(timeout=5)

    async def test_exception_after_start_aborts_the_connection(self):
        def app(environ, start_response):
            start_response("200 OK", [])
            return _explode()

        def _explode():
            yield b"partial"
            raise RuntimeError("late failure")

        server, port = await start_wsgi(app)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            try:
                data = await asyncio.wait_for(reader.read(), 5)
            except (ConnectionResetError, asyncio.IncompleteReadError):
                data = b""  # aborted hard: also acceptable
            writer.close()
            # A response that already started cannot be repaired, so the only
            # honest outcome is a truncated message: no terminating chunk, and
            # the connection closed. The buffered bytes may or may not have
            # reached the client before the abort - that is the point.
            self.assertNotIn(b"0\r\n\r\n", data)
        finally:
            await server.shutdown(timeout=5)

    async def test_missing_start_response_returns_500(self):
        def app(environ, start_response):
            return [b"ignored"]

        server, port = await start_wsgi(app)
        try:
            head, _, body = await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"500", head)
        finally:
            await server.shutdown(timeout=5)

    async def test_pool_saturation_returns_503(self):
        release = threading.Event()
        started = threading.Event()

        def app(environ, start_response):
            started.set()
            release.wait(10)
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_wsgi(app, threads=1, wsgi_queue_limit=0)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /slow HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            for _ in range(100):
                if started.is_set():
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(started.is_set())

            head, headers, _ = await call(port, b"GET /fast HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"503", head)
            self.assertEqual(headers[b"retry-after"], b"1")

            release.set()
            _, _, body = await read_response(reader)
            self.assertEqual(body, b"ok")
            writer.close()
        finally:
            release.set()
            await server.shutdown(timeout=5)

    async def test_the_pool_reports_saturation_while_a_request_runs(self):
        """The heartbeat flag needs a real definition of "saturated".

        With one thread and one queued slot, a single running request leaves no
        spare thread: that is exactly the state an operator wants to see as
        ``keel_worker_threadpool_saturated`` rather than as a mystery latency
        spike.
        """
        release = threading.Event()
        started = threading.Event()

        def app(environ, start_response):
            started.set()
            release.wait(10)
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_wsgi(app, threads=1, wsgi_queue_limit=0)
        try:
            self.assertFalse(server.threadpool_saturated)
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /slow HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            for _ in range(100):
                if started.is_set():
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(started.is_set())
            self.assertTrue(server.threadpool_saturated)

            release.set()
            await read_response(reader)
            writer.close()

            for _ in range(100):
                if not server.threadpool_saturated:
                    break
                await asyncio.sleep(0.02)
            self.assertFalse(server.threadpool_saturated, "the thread was returned")
        finally:
            release.set()
            await server.shutdown(timeout=5)


# ----------------------------------------------------------------------------
# backpressure and cancellation
# ----------------------------------------------------------------------------
class StreamingTests(unittest.IsolatedAsyncioTestCase):
    async def test_producer_is_bounded_by_the_credit_window(self):
        produced = 0
        chunks = 400
        chunk = b"x" * (64 * 1024)

        def app(environ, start_response):
            nonlocal produced
            start_response("200 OK", [("content-length", str(chunks * len(chunk)))])

            def generate():
                nonlocal produced
                for _ in range(chunks):
                    produced += 1
                    yield chunk

            return generate()

        server, port = await start_wsgi(app, threads=1)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /big HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            # Read a little, then stall: the producer must not run to the end.
            await asyncio.wait_for(reader.readexactly(16 * 1024), 5)
            await asyncio.sleep(0.3)
            self.assertLess(
                produced,
                chunks // 2,
                f"the producer ran {produced}/{chunks} chunks ahead of the client",
            )
            writer.close()
        finally:
            await server.shutdown(timeout=5)

    async def test_client_disconnect_stops_the_application(self):
        stopped = threading.Event()

        def app(environ, start_response):
            start_response("200 OK", [])

            def generate():
                try:
                    while True:
                        yield b"y" * 65536
                finally:
                    stopped.set()

            return generate()

        server, port = await start_wsgi(app, threads=1)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /endless HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            await asyncio.wait_for(reader.readexactly(1024), 5)
            writer.close()
            for _ in range(200):
                if stopped.is_set():
                    break
                await asyncio.sleep(0.02)
            self.assertTrue(stopped.is_set(), "the application kept producing")
        finally:
            await server.shutdown(timeout=5)


class AbandonmentTests(unittest.IsolatedAsyncioTestCase):
    async def test_timed_out_request_abandons_its_thread(self):
        """A thread cannot be cancelled, so it is counted and waited out."""
        release = threading.Event()

        def app(environ, start_response):
            release.wait(10)  # stand-in for a blocking call in application code
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_wsgi(app, threads=1, request_timeout=0.2)
        adapter = server.adapter
        try:
            head, _, _ = await call(port, b"GET /slow HTTP/1.1\r\nHost: t\r\n\r\n")
            self.assertIn(b"500", head)

            for _ in range(100):
                if adapter._pool.abandoned:
                    break
                await asyncio.sleep(0.02)
            self.assertEqual(adapter._pool.abandoned, 1)
            gauge = server.metrics.gauge(
                "keel_wsgi_threads_abandoned", "WSGI threads abandoned by their request"
            )
            self.assertEqual(gauge.samples()[()], 1)
        finally:
            release.set()
            for _ in range(100):
                if adapter._pool.abandoned == 0:
                    break
                await asyncio.sleep(0.02)
            self.assertEqual(adapter._pool.abandoned, 0)
            await server.shutdown(timeout=5)


class AdapterUnitTests(unittest.IsolatedAsyncioTestCase):
    async def test_running_task_releases_its_slot_after_shutdown(self):
        pool = BoundedExecutor(1, 0)
        started = threading.Event()
        release = threading.Event()

        def work():
            started.set()
            return release.wait(3)

        future = pool.submit(work)
        try:
            self.assertTrue(started.wait(2))
            pool.shutdown(wait=False)
        finally:
            release.set()
        self.assertTrue(future.result(timeout=2))

    async def test_bounded_executor_rejects_beyond_capacity(self):
        pool = BoundedExecutor(1, 1, name="test")
        gate = threading.Event()
        started = threading.Event()

        def block():
            started.set()
            gate.wait(5)

        try:
            pool.submit(block)
            self.assertTrue(started.wait(2))
            # One running + one queued fills a capacity of 2.
            pool.submit(lambda: None)
            with self.assertRaises(PoolSaturated):
                pool.submit(lambda: None)
            self.assertGreaterEqual(pool.saturated_total, 1)
        finally:
            gate.set()
            await asyncio.sleep(0.05)
            pool.shutdown(wait=True)

    async def test_abandoned_accounting(self):
        pool = BoundedExecutor(2, 0, name="test")
        try:
            pool.note_abandoned()
            self.assertEqual(pool.abandoned, 1)
            pool.thread_finished_after_abandon()
            self.assertEqual(pool.abandoned, 0)
            pool.thread_finished_after_abandon()  # never goes negative
            self.assertEqual(pool.abandoned, 0)
        finally:
            pool.shutdown(wait=True)

    async def test_metrics_are_registered(self):
        server, port = await start_wsgi(simple_app(b"ok"))
        try:
            await call(port, b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            names = {m.name for m in server.metrics.metrics()}
            self.assertIn("keel_wsgi_threads_active", names)
            self.assertIn("keel_wsgi_threads_abandoned", names)
        finally:
            await server.shutdown(timeout=5)


# ----------------------------------------------------------------------------
# the acceptance case: a real framework
# ----------------------------------------------------------------------------
@unittest.skipUnless(flask is not None, "flask is not installed")
class FlaskIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = flask.Flask("keel-test")

        @app.get("/hello/<name>")
        def hello(name):
            return {"hello": name, "unicode": "héllo"}

        @app.post("/echo")
        def echo():
            payload = flask.request.get_data()
            return flask.Response(payload, mimetype="application/octet-stream")

        @app.post("/form")
        def form():
            return {
                "name": flask.request.form.get("name"),
                "fields": sorted(flask.request.form.keys()),
            }

        @app.get("/stream")
        def stream():
            def generate():
                for index in range(5):
                    yield f"chunk-{index}\n"

            return flask.Response(generate(), mimetype="text/plain")

        @app.errorhandler(404)
        def missing(_error):
            return {"error": "not found"}, 404

        self.server, self.port = await start_wsgi(app, threads=4)

    async def asyncTearDown(self):
        await self.server.shutdown(timeout=5)

    async def test_json_route(self):
        head, headers, body = await call(self.port, b"GET /hello/ada HTTP/1.1\r\nHost: t\r\n\r\n")
        self.assertIn(b"200 OK", head)
        self.assertIn(b"application/json", headers[b"content-type"])
        self.assertIn(b'"hello":"ada"', body)

    async def test_post_body(self):
        payload = b"\x00\x01binary\xff" * 100
        _, _, body = await call(
            self.port,
            b"POST /echo HTTP/1.1\r\nHost: t\r\nContent-Type: application/octet-stream\r\n"
            b"Content-Length: %d\r\n\r\n" % len(payload) + payload,
        )
        self.assertEqual(body, payload)

    async def test_form_parsing_uses_wsgi_input(self):
        """Werkzeug parses form data through ``readline`` and ``read``."""
        payload = b"name=ada&other=1"
        _, _, body = await call(
            self.port,
            b"POST /form HTTP/1.1\r\nHost: t\r\n"
            b"Content-Type: application/x-www-form-urlencoded\r\n"
            b"Content-Length: %d\r\n\r\n" % len(payload) + payload,
        )
        self.assertIn(b'"name":"ada"', body)

    async def test_streamed_response(self):
        _, _, body = await call(self.port, b"GET /stream HTTP/1.1\r\nHost: t\r\n\r\n")
        self.assertEqual(body, b"chunk-0\nchunk-1\nchunk-2\nchunk-3\nchunk-4\n")

    async def test_keep_alive_between_requests(self):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        try:
            for path in (b"/hello/one", b"/hello/two"):
                writer.write(b"GET " + path + b" HTTP/1.1\r\nHost: t\r\n\r\n")
                await writer.drain()
                _, _, body = await read_response(reader)
                self.assertIn(b'"hello":"' + path.split(b"/")[-1] + b'"', body)
        finally:
            writer.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
