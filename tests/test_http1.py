from __future__ import annotations

import asyncio
import logging
import sys
import unittest
from unittest import mock

from tests.support import open_connection, pump

logging.getLogger("keel").setLevel(logging.CRITICAL)


async def ok_app(scope, receive, send):
    body = b"hello"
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


async def echo_app(scope, receive, send):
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


class HTTP1Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncTearDown(self):
        await asyncio.sleep(0)

    async def test_304_length_is_metadata_and_connection_can_be_reused(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 304,
                        "headers": [(b"content-length", b"123")]})
            await send({"type": "http.response.body", "body": b""})

        for parser in ("h11", "auto"):
            with self.subTest(parser=parser):
                proto, transport = await open_connection(app, parser=parser)
                await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" * 2)
                self.assertFalse(transport.aborted)
                self.assertEqual(transport.text.count("HTTP/1.1 304"), 2)
                self.assertEqual(transport.text.lower().count("content-length: 123"), 2)

    async def test_simple_get(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        raw = transport.text
        self.assertTrue(raw.startswith("HTTP/1.1 200 OK\r\n"))
        self.assertIn("content-length: 5", raw)
        self.assertIn("date: ", raw)
        self.assertIn("server: keel/", raw)
        self.assertTrue(raw.endswith("\r\n\r\nhello"))

    @unittest.skipUnless(sys.platform == "win32", "Windows IOCP write path")
    async def test_small_response_uses_one_write(self):
        proto, transport = await open_connection(ok_app)
        with mock.patch.object(transport, "write", wraps=transport.write) as write:
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            write.assert_called_once()
            self.assertTrue(transport.text.endswith("\r\n\r\nhello"))

    async def test_headers_flush_while_waiting_for_body(self):
        ready = asyncio.Event()
        release = asyncio.Event()

        async def delayed(scope, receive, send):
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", b"2")],
                }
            )
            ready.set()
            await release.wait()
            await send({"type": "http.response.body", "body": b"ok"})

        proto, transport = await open_connection(delayed)
        proto.data_received(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        try:
            await asyncio.wait_for(ready.wait(), 2)
            self.assertTrue(transport.text.endswith("\r\n\r\n"))
        finally:
            release.set()
            await pump(proto)
        self.assertTrue(transport.text.endswith("\r\n\r\nok"))
        self.assertEqual(transport.text.count("HTTP/1.1"), 1)

    async def test_idle_eof_releases_capacity_without_a_timer(self):
        for request in (b"", b"GET / HTTP/1.1\r\nHost: x\r\n\r\n"):
            proto, transport = await open_connection(
                ok_app, max_connections=1, idle_timeout=0, header_timeout=0
            )
            await pump(proto, request)
            self.assertTrue(proto.server.at_capacity)
            proto.eof_received()
            await pump(proto)
            await asyncio.sleep(0)
            self.assertTrue(transport.closed)
            self.assertFalse(proto.server.at_capacity)

    async def test_half_close_preserves_a_pending_response(self):
        proto, transport = await open_connection(ok_app)
        proto.data_received(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        proto.eof_received()
        await pump(proto)
        self.assertTrue(transport.text.endswith("\r\n\r\nhello"))
        self.assertTrue(transport.closed)

    async def test_disconnect_before_first_write_skips_response_cleanup(self):
        async def app(scope, receive, send):
            # TLS can be closing before connection_lost runs.
            transport.close()
            await ok_app(scope, receive, send)

        proto, transport = await open_connection(app, request_timeout=0)
        with self.assertNoLogs("keel.protocol", level="ERROR"):
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" * 2)
        self.assertEqual(transport.out, b"")
        self.assertEqual(proto.server.inflight, 0)
        self.assertEqual(
            proto.server.metrics.snapshot()["keel_client_disconnect_total"],
            {("app",): 1},
        )

    async def test_disconnect_during_fixed_length_stream(self):
        async def app(scope, receive, send):
            await send({
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-length", b"5")],
            })
            await send({"type": "http.response.body", "body": b"he", "more_body": True})
            transport.close()
            await asyncio.sleep(0)  # Deliver connection_lost before the next write.
            await send({"type": "http.response.body", "body": b"llo"})

        proto, transport = await open_connection(app)
        with self.assertNoLogs("keel.protocol", level="ERROR"):
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertTrue(transport.text.endswith("\r\n\r\nhe"))
        self.assertEqual(proto.server.inflight, 0)

    async def test_short_response_on_live_connection_still_aborts(self):
        async def app(scope, receive, send):
            await send({
                "type": "http.response.start", "status": 200,
                "headers": [(b"content-length", b"5")],
            })
            await send({"type": "http.response.body", "body": b"he", "more_body": True})

        proto, transport = await open_connection(app)
        with self.assertLogs("keel.protocol.writer", level="ERROR") as logs:
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertIn("response body length mismatch: declared 5, sent 2", logs.output[0])
        self.assertTrue(transport.aborted)

    async def test_keep_alive_serves_two_requests(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"GET /1 HTTP/1.1\r\nHost: x\r\n\r\n")
        await pump(proto, b"GET /2 HTTP/1.1\r\nHost: x\r\n\r\n")
        raw = transport.text
        self.assertEqual(raw.count("HTTP/1.1 200 OK"), 2)
        self.assertFalse(transport.closed)

    async def test_connection_close_is_honoured(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        self.assertIn("connection: close", transport.text.lower())
        self.assertTrue(transport.closed)

    async def test_post_body_is_delivered(self):
        proto, transport = await open_connection(echo_app)
        await pump(
            proto,
            b"POST /echo HTTP/1.1\r\nHost: x\r\nContent-Length: 11\r\n\r\nhello world",
        )
        self.assertIn("content-length: 11", transport.text)
        self.assertTrue(transport.text.endswith("hello world"))

    async def test_chunked_request_body(self):
        proto, transport = await open_connection(echo_app)
        await pump(
            proto,
            b"POST /echo HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
        )
        self.assertTrue(transport.text.endswith("hello world"))

    async def test_head_has_headers_but_no_body(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"HEAD / HTTP/1.1\r\nHost: x\r\n\r\n")
        raw = transport.text
        self.assertIn("content-length: 5", raw)
        self.assertTrue(raw.endswith("\r\n\r\n"))
        self.assertNotIn("hello", raw)

    async def test_chunked_response_when_no_content_length(self):
        async def streaming_app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send(
                {"type": "http.response.body", "body": b"part1", "more_body": True}
            )
            await send({"type": "http.response.body", "body": b"part2"})

        proto, transport = await open_connection(streaming_app)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        raw = transport.text.lower()
        self.assertIn("transfer-encoding: chunked", raw)
        self.assertIn("5\r\npart1\r\n5\r\npart2\r\n0\r\n\r\n", transport.text)

    async def test_app_exception_becomes_500(self):
        async def boom(scope, receive, send):
            raise RuntimeError("boom")

        proto, transport = await open_connection(boom)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertIn("500 Internal Server Error", transport.text)

    async def test_app_without_response_start_becomes_500(self):
        async def silent(scope, receive, send):
            return

        proto, transport = await open_connection(silent)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertIn("500 Internal Server Error", transport.text)

    async def test_smuggling_attempt_rejected(self):
        proto, transport = await open_connection(ok_app)
        await pump(
            proto,
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        )
        self.assertIn("400 Bad Request", transport.text)
        self.assertTrue(transport.closed)

    async def test_malformed_request_line(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"GARBAGE\r\n\r\n")
        self.assertTrue(transport.text.startswith("HTTP/1.1 400"))

    async def test_request_timeout(self):
        async def slow(scope, receive, send):
            await asyncio.sleep(5)

        proto, transport = await open_connection(slow, request_timeout=0.05)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n", timeout=2.0)
        self.assertIn("500 Internal Server Error", transport.text)

    async def test_app_timeout_is_an_application_error(self):
        async def app(scope, receive, send):
            raise TimeoutError("upstream timeout")

        for timeout in (0, 30):
            proto, transport = await open_connection(app, request_timeout=timeout)
            with self.assertLogs("keel.protocol.http1", "ERROR") as logs:
                await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
            self.assertIn("upstream timeout", logs.output[0])
            self.assertIn("500 Internal Server Error", transport.text)
            self.assertNotIn("Request Timeout", transport.text)

    async def test_partial_response_deadline_never_reuses_the_connection(self):
        for headers in ([], [(b"content-length", b"10")]):
            async def app(scope, receive, send):
                await send({"type": "http.response.start", "status": 200, "headers": headers})
                await send({"type": "http.response.body", "body": b"first", "more_body": True})
                await asyncio.Event().wait()

            proto, transport = await open_connection(app, request_timeout=0.05)
            await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" * 2)
            self.assertTrue(transport.aborted)
            self.assertEqual(transport.text.count("HTTP/1.1"), 1)
            self.assertIn("first", transport.text)

    async def test_absolute_form_sets_path_query_and_authority(self):
        async def app(scope, receive, send):
            seen.append((scope["path"], scope["query_string"], dict(scope["headers"])[b"host"]))
            await ok_app(scope, receive, send)

        seen = []
        proto, transport = await open_connection(app)
        await pump(proto, b"GET http://example.test/api?q=x HTTP/1.1\r\nHost: other\r\n\r\n")
        self.assertEqual(seen, [("/api", b"q=x", b"example.test")])

    async def test_body_errors_have_status_and_close(self):
        from importlib.util import find_spec

        for parser in ("h11", "httptools"):
            if parser == "httptools" and find_spec(parser) is None:
                continue
            for body, status in (
                (b"Content-Length: 5\r\nExpect: 100-continue\r\n\r\n", 413),
                (b"Transfer-Encoding: chunked\r\n\r\n4\r\ntest\r\n0\r\n\r\n", 413),
                (b"Transfer-Encoding: chunked\r\n\r\nZZ\r\n", 400),
            ):
                with self.subTest(parser=parser, status=status):
                    proto, transport = await open_connection(echo_app, parser=parser, max_body_size=3)
                    await pump(proto, b"POST / HTTP/1.1\r\nHost: x\r\n" + body)
                    self.assertTrue(transport.text.startswith(f"HTTP/1.1 {status} "), transport.text)
                    self.assertEqual(transport.text.count("HTTP/1.1"), 1)
                    self.assertTrue(transport.closed)
                    metrics = proto.server.metrics.snapshot()
                    self.assertNotIn("keel_client_disconnect_total", metrics)
                    self.assertIn(str(status), [key[0] for key in metrics["keel_http_errors_total"]])

    async def test_invalid_body_after_response_start_cannot_send_a_second_status(self):
        async def streaming(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"first", "more_body": True})
            await receive()

        proto, transport = await open_connection(streaming, max_body_size=2)
        await pump(proto, b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
                          b"3\r\nabc\r\n0\r\n\r\n")
        self.assertTrue(transport.aborted)
        self.assertEqual(transport.text.count("HTTP/1.1"), 1)
        self.assertIn("200 OK", transport.text)

    async def test_parser_limit_change_retires_idle_keep_alive(self):
        proto, transport = await open_connection(ok_app)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        proto.server.apply_config(proto.config.merge(max_header_count=2))
        self.assertTrue(transport.closed)

    async def test_body_queue_and_disconnect(self):
        seen = {}

        async def reader(scope, receive, send):
            message = await receive()
            seen["first"] = message
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        proto, transport = await open_connection(reader)
        await pump(proto, b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n")
        self.assertEqual(seen["first"]["type"], "http.request")
        self.assertFalse(seen["first"]["more_body"])

    async def test_scope_contents(self):
        captured = {}

        async def capture(scope, receive, send):
            captured.update(scope)
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        proto, transport = await open_connection(capture, root_path="/root")
        await pump(proto, b"GET /a%20b/c?x=1&y=2 HTTP/1.1\r\nHost: example\r\n\r\n")
        self.assertEqual(captured["method"], "GET")
        self.assertEqual(captured["path"], "/a b/c")
        self.assertEqual(captured["raw_path"], b"/a%20b/c")
        self.assertEqual(captured["query_string"], b"x=1&y=2")
        self.assertEqual(captured["http_version"], "1.1")
        self.assertEqual(captured["root_path"], "/root")
        self.assertEqual(captured["client"], ("127.0.0.1", 54321))
        self.assertIn((b"host", b"example"), captured["headers"])
        self.assertEqual(captured["asgi"]["version"], "3.0")

    async def test_pipelined_requests_are_serialized(self):
        proto, transport = await open_connection(ok_app)
        await pump(
            proto,
            b"GET /1 HTTP/1.1\r\nHost: x\r\n\r\nGET /2 HTTP/1.1\r\nHost: x\r\n\r\n",
        )
        self.assertEqual(transport.text.count("HTTP/1.1 200 OK"), 2)

    async def test_unread_body_is_drained_before_reuse(self):
        proto, transport = await open_connection(ok_app)
        # The app never calls receive(), so the 5-byte body stays in the parser
        # and must be discarded before the second request is honoured.
        await pump(
            proto,
            b"POST /a HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello"
            b"GET /b HTTP/1.1\r\nHost: x\r\n\r\n",
        )
        self.assertEqual(transport.text.count("HTTP/1.1 200 OK"), 2)
        self.assertFalse(transport.closed)

    async def test_started_response_is_not_restarted(self):
        async def double_start(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            try:
                await send({"type": "http.response.start", "status": 201, "headers": []})
            except RuntimeError:
                pass
            await send({"type": "http.response.body", "body": b""})

        proto, transport = await open_connection(double_start)
        await pump(proto, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        self.assertEqual(transport.text.count("HTTP/1.1 200"), 1)


if __name__ == "__main__":
    unittest.main()
