"""The httptools backend must be interchangeable with h11.

Two parsers, one contract. The only way to believe that is to *differentially*
test them: feed identical bytes and compare the normalized event streams, then
compare the exact response bytes for a matrix of responses.

Everything here is skipped when httptools is not installed - the package is an
optional accelerator, and the suite must stay green without it.
"""

from __future__ import annotations

import unittest

from keel.config.snapshot import Config
from keel.protocol.events import (
    NEED_DATA,
    PAUSED,
    BodyChunk,
    BodyComplete,
    ConnectionClosed,
    Header,
    HeadersComplete,
    ParseError,
    RequestStart,
)
from keel.protocol.parser import create_parser, httptools_available

try:
    import httptools  # noqa: F401
except Exception:  # pragma: no cover - optional dependency
    HAS_HTTPTOOLS = False
else:
    HAS_HTTPTOOLS = True

requires_httptools = unittest.skipUnless(
    HAS_HTTPTOOLS, "httptools is not installed"
)


def drain(parser, *, limit: int = 200) -> list:
    """Collect events the way the connection does, including the response.

    h11 refuses to start the next cycle until the current response has been
    sent, so a parser-only driver would stop after the first pipelined request.
    Answering with an empty 200 mirrors what ``HTTP1Protocol._process`` does.
    """
    events = []
    for _ in range(limit):
        event = parser.next_event()
        if event is NEED_DATA:
            break
        if event is PAUSED:
            if parser.can_recycle():
                parser.start_next_cycle()
                continue
            try:
                parser.set_response_context(
                    keep_alive=True, head_request=False, http_version="1.1"
                )
                parser.encode_response(200, [(b"content-length", b"0")])
                parser.encode_body(b"")
                parser.encode_end()
            except Exception:  # pragma: no cover - both backends allow this
                pass
            continue
        events.append(event)
        if isinstance(event, (ParseError, ConnectionClosed)):
            break
    return events


def normalize(events: list) -> list:
    """Collapse the shapes the two parsers are allowed to disagree on.

    h11 reports the body as whatever chunks the socket produced; httptools
    reports llhttp's chunks. Both are correct, so bodies are concatenated.
    """
    out = []
    body = bytearray()
    for event in events:
        if isinstance(event, BodyChunk):
            body += event.data
            continue
        if body:
            out.append(("body", bytes(body)))
            body.clear()
        if isinstance(event, RequestStart):
            out.append(("start", event.method, event.target, event.http_version))
        elif isinstance(event, Header):
            out.append(("header", event.name, event.value))
        elif isinstance(event, HeadersComplete):
            out.append(("headers_done", event.keep_alive, event.expect_continue))
        elif isinstance(event, BodyComplete):
            out.append(("complete",))
        elif isinstance(event, ParseError):
            out.append(("error", event.status, event.kind))
        elif isinstance(event, ConnectionClosed):
            out.append(("closed",))
        else:  # pragma: no cover - new event type
            out.append(("?", repr(event)))
    if body:
        out.append(("body", bytes(body)))
    return out


def run(choice: str, raw: bytes, **config) -> list:
    parser = create_parser(Config(parser=choice, **config))
    parser.feed_data(raw)
    return normalize(drain(parser))


REQUESTS = {
    "simple get": b"GET /hello HTTP/1.1\r\nHost: example\r\n\r\n",
    "query and percent": b"GET /a%20b/c?x=1&y=%20 HTTP/1.1\r\nHost: t\r\n\r\n",
    "post with length": (
        b"POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n\r\nhello"
    ),
    "post with duplicates headers": (
        b"POST / HTTP/1.1\r\nHost: t\r\nX-A: 1\r\nX-A: 2\r\nContent-Length: 0\r\n\r\n"
    ),
    "chunked body": (
        b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
        b"5\r\nhello\r\n3\r\nabc\r\n0\r\n\r\n"
    ),
    "expect continue": (
        b"POST / HTTP/1.1\r\nHost: t\r\nExpect: 100-continue\r\n"
        b"Content-Length: 2\r\n\r\nhi"
    ),
    "connection close": b"GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n",
    "http 1.0 default": b"GET / HTTP/1.0\r\nHost: t\r\n\r\n",
    "http 1.0 keep-alive": (
        b"GET / HTTP/1.0\r\nHost: t\r\nConnection: keep-alive\r\n\r\n"
    ),
    "head": b"HEAD /x HTTP/1.1\r\nHost: t\r\n\r\n",
    "no body on get with length 0": (
        b"GET / HTTP/1.1\r\nHost: t\r\nContent-Length: 0\r\n\r\n"
    ),
    "empty header block": b"GET / HTTP/1.1\r\n\r\n",
}


@requires_httptools
class EventEquivalenceTests(unittest.TestCase):
    def test_same_events_for_the_same_bytes(self):
        for name, raw in REQUESTS.items():
            with self.subTest(name):
                reference = run("h11", raw)
                actual = run("httptools", raw)
                self.assertEqual(reference, actual)

    def test_pipelined_requests(self):
        raw = (
            b"GET /one HTTP/1.1\r\nHost: t\r\n\r\n"
            b"GET /two HTTP/1.1\r\nHost: t\r\nContent-Length: 3\r\n\r\nabc"
        )
        self.assertEqual(run("h11", raw), run("httptools", raw))

    def test_split_across_feeds(self):
        raw = (
            b"POST /up HTTP/1.1\r\nHost: t\r\nContent-Length: 6\r\n\r\nabcdef"
        )
        for cut in (5, 20, len(raw) - 3):
            with self.subTest(cut=cut):
                events = []
                parsers = {
                    choice: create_parser(Config(parser=choice))
                    for choice in ("h11", "httptools")
                }
                for parser in parsers.values():
                    parser.feed_data(raw[:cut])
                    parser.feed_data(raw[cut:])
                for choice, parser in parsers.items():
                    events.append((choice, normalize(drain(parser))))
                self.assertEqual(events[0][1], events[1][1])


@requires_httptools
class ErrorEquivalenceTests(unittest.TestCase):
    def test_rejected_framing_is_rejected_by_both(self):
        cases = {
            "cl and te": (
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
            ),
            "conflicting cl": (
                b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 5\r\n"
                b"Content-Length: 6\r\n\r\nhello"
            ),
            "te not chunked": (
                b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: gzip\r\n\r\nx"
            ),
            "te on 1.0": (
                b"POST / HTTP/1.0\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
            ),
        }
        for name, raw in cases.items():
            with self.subTest(name):
                reference = run("h11", raw)
                actual = run("httptools", raw)
                kinds = [e[1] for e in actual if e[0] == "error"]
                self.assertTrue(kinds, f"httptools accepted {name}: {actual}")
                self.assertIn("error", [e[0] for e in reference])

    def test_bad_version_is_400(self):
        events = run("httptools", b"GET / HTTP/9.9\r\nHost: t\r\n\r\n")
        error = next(e for e in events if e[0] == "error")
        self.assertEqual(error[1], 400)

    def test_eof_mid_message_is_400(self):
        parser = create_parser(Config(parser="httptools"))
        parser.feed_data(b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\nabc")
        drain(parser)
        parser.feed_data(b"")  # peer closed
        events = normalize(drain(parser))
        self.assertIn(("error", 400, "incomplete"), events)


@requires_httptools
class LimitTests(unittest.TestCase):
    def test_uri_too_long_is_414(self):
        parser = create_parser(Config(parser="httptools", max_request_line=64))
        parser.feed_data(b"GET /" + b"a" * 200 + b" HTTP/1.1\r\nHost: t\r\n\r\n")
        events = normalize(drain(parser))
        self.assertIn(("error", 414, "uri_too_long"), events)

    def test_too_many_headers_is_431(self):
        parser = create_parser(Config(parser="httptools", max_header_count=3))
        raw = b"GET / HTTP/1.1\r\n" + b"".join(b"X-%d: v\r\n" % i for i in range(10)) + b"\r\n"
        parser.feed_data(raw)
        events = normalize(drain(parser))
        self.assertIn(("error", 431, "too_many_headers"), events)

    def test_header_block_too_large_is_431(self):
        parser = create_parser(Config(parser="httptools", max_header_size=128))
        raw = b"GET / HTTP/1.1\r\nX-Big: " + b"v" * 300 + b"\r\n\r\n"
        parser.feed_data(raw)
        events = normalize(drain(parser))
        self.assertIn(("error", 431, "headers_too_large"), events)

    def test_body_too_large_is_413(self):
        parser = create_parser(Config(parser="httptools", max_body_size=4))
        parser.feed_data(b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 10\r\n\r\n0123456789")
        events = normalize(drain(parser))
        self.assertIn(("error", 413, "body_too_large"), events)

    def test_limit_failure_keeps_earlier_pipelined_events(self):
        """A bad second request must not erase the first one's events."""
        parser = create_parser(Config(parser="httptools", max_header_count=2))
        parser.feed_data(
            b"GET /one HTTP/1.1\r\nHost: t\r\n\r\n"
            b"GET /two HTTP/1.1\r\nA: 1\r\nB: 2\r\nC: 3\r\n\r\n"
        )
        events = normalize(drain(parser))
        self.assertEqual(events[0], ("start", b"GET", b"/one", "1.1"))
        self.assertIn(("error", 431, "too_many_headers"), events)


@requires_httptools
class FramingEquivalenceTests(unittest.TestCase):
    """The write path must produce identical bytes on both backends."""

    CASES = [
        # (label, method, request version, status, headers, body)
        ("200 with length", b"GET", b"1.1", 200, [(b"content-length", b"5")], b"hello"),
        ("200 chunked", b"GET", b"1.1", 200, [], b"hello"),
        ("200 on http/1.0", b"GET", b"1.0", 200, [], b"hello"),
        ("200 on 1.0 with length", b"GET", b"1.0", 200, [(b"content-length", b"5")], b"hello"),
        ("head with length", b"HEAD", b"1.1", 200, [(b"content-length", b"5")], None),
        ("head chunked", b"HEAD", b"1.1", 200, [], None),
        ("204", b"GET", b"1.1", 204, [], b""),
        ("304", b"GET", b"1.1", 304, [], b""),
        ("empty chunked body", b"GET", b"1.1", 200, [], b""),
        (
            "custom headers",
            b"GET",
            b"1.1",
            201,
            [(b"content-type", b"text/plain"), (b"content-length", b"2")],
            b"ok",
        ),
        (
            "connection close header already present",
            b"GET",
            b"1.1",
            200,
            [(b"content-length", b"2"), (b"connection", b"close")],
            b"ok",
        ),
    ]

    def reference_bytes(self, method, version, status, headers, body) -> bytes:
        """What h11 emits for the same response (the reference behaviour)."""
        import h11

        conn = h11.Connection(h11.SERVER)
        conn.receive_data(method + b" / HTTP/" + version + b"\r\nHost: t\r\n\r\n")
        conn.next_event()
        out = conn.send(
            h11.Response(
                status_code=status,
                headers=list(headers),
                reason=__import__(
                    "keel.protocol.errors", fromlist=["reason_phrase"]
                ).reason_phrase(status),
                http_version="1.1",
            )
        )
        if body:
            out += conn.send(h11.Data(data=body))
        out += conn.send(h11.EndOfMessage())
        return out

    def test_framer_matches_h11(self):
        from keel.protocol.framer import ResponseFramer

        for label, method, version, status, headers, body in self.CASES:
            with self.subTest(label):
                expected = self.reference_bytes(method, version, status, headers, body)
                framer = ResponseFramer()
                head = framer.encode_response(
                    status,
                    list(headers),
                    keep_alive=self._keep_alive(version, headers),
                    head_request=method == b"HEAD",
                    http_version=version.decode(),
                )
                actual = head
                if body:
                    actual += framer.encode_body(body)
                actual += framer.encode_end()
                self.assertEqual(expected, actual)

    @staticmethod
    def _keep_alive(version: bytes, headers) -> bool:
        tokens = set()
        for name, value in headers:
            if name.lower() == b"connection":
                tokens.update(t.strip().lower() for t in value.split(b","))
        if version == b"1.0":
            return b"keep-alive" in tokens
        return b"close" not in tokens


class PolicyTests(unittest.TestCase):
    def test_explicit_h11_is_always_available(self):
        self.assertEqual(type(create_parser(Config(parser="h11"))).__name__, "H11Parser")

    @requires_httptools
    def test_explicit_httptools(self):
        parser = create_parser(Config(parser="httptools"))
        self.assertEqual(type(parser).__name__, "HttptoolsParser")

    @requires_httptools
    def test_auto_prefers_httptools_when_installed(self):
        self.assertEqual(type(create_parser(Config(parser="auto"))).__name__, "HttptoolsParser")

    def test_availability_matches_the_import(self):
        self.assertEqual(httptools_available(), HAS_HTTPTOOLS)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()


# ---------------------------------------------------------------------------
# the backend inside a real server
# ---------------------------------------------------------------------------
@requires_httptools
class ServerTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, app, **config):
        from keel.config.snapshot import Config
        from keel.runtime.server import Server

        config.setdefault("parser", "httptools")
        config.setdefault("lifespan", False)
        config.setdefault("metrics_bind", "")
        config.setdefault("access_log", False)
        cfg = Config(host="127.0.0.1", port=0, **config)
        server = Server(cfg, app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 5)
        return server, server._server.sockets[0].getsockname()[1]

    async def exchange(self, port: int, raw: bytes, *, requests: int = 1) -> bytes:
        import asyncio

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(raw)
            await writer.drain()
            return await asyncio.wait_for(reader.read(), 5)
        finally:
            writer.close()

    async def test_asgi_request_over_httptools(self):
        async def app(scope, receive, send):
            body = scope["path"].encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        server, port = await self.start(app)
        self.assertEqual(type(server._server).__name__, "Server")
        raw = await self.exchange(port, b"GET /parsed HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        self.assertIn(b"200 OK", raw)
        self.assertTrue(raw.endswith(b"/parsed"), raw)

    async def test_http10_stream_ends_by_closing_even_with_keep_alive(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": b"stream"})

        _, port = await self.start(app, idle_timeout=30)
        raw = await self.exchange(port, b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n")
        self.assertIn(b"connection: close", raw.lower())
        self.assertNotIn(b"transfer-encoding", raw.lower())
        self.assertTrue(raw.endswith(b"\r\n\r\nstream"))

    async def test_keep_alive_recycles_the_parser(self):
        async def app(scope, receive, send):
            await send(
                {"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]}
            )
            await send({"type": "http.response.body", "body": b"ok"})

        _, port = await self.start(app)
        raw = await self.exchange(
            port,
            b"GET /1 HTTP/1.1\r\nHost: t\r\n\r\nGET /2 HTTP/1.1\r\nHost: t\r\n\r\n"
            b"GET /3 HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n",
        )
        self.assertEqual(raw.count(b"HTTP/1.1 200 OK"), 3, raw)

    async def test_head_and_post_body(self):
        async def app(scope, receive, send):
            chunks = []
            while True:
                message = await receive()
                if message["type"] != "http.request":
                    break
                chunks.append(message.get("body", b""))
                if not message.get("more_body"):
                    break
            body = b"".join(chunks) or b"empty"
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        _, port = await self.start(app)
        posted = await self.exchange(
            port,
            b"POST /echo HTTP/1.1\r\nHost: t\r\nContent-Length: 11\r\nConnection: close\r\n\r\nhello world",
        )
        self.assertTrue(posted.endswith(b"hello world"), posted)

        head = await self.exchange(
            port, b"HEAD /x HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
        )
        self.assertIn(b"content-length: 5", head.lower())
        self.assertTrue(head.endswith(b"\r\n\r\n"), head)

    async def test_chunked_request_body(self):
        async def app(scope, receive, send):
            chunks = []
            while True:
                message = await receive()
                if message["type"] != "http.request":
                    break
                chunks.append(message.get("body", b""))
                if not message.get("more_body"):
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

        _, port = await self.start(app)
        raw = await self.exchange(
            port,
            b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n"
            b"Connection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n",
        )
        self.assertTrue(raw.endswith(b"abcdef"), raw)

    async def test_wsgi_app_over_httptools(self):
        def app(environ, start_response):
            body = f"{environ['REQUEST_METHOD']} {environ['PATH_INFO']} ok".encode()
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        _, port = await self.start(app, interface="wsgi", threads=2)
        raw = await self.exchange(
            port, b"GET /wsgi HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n"
        )
        self.assertIn(b"200 OK", raw)
        self.assertTrue(raw.endswith(b"GET /wsgi ok"), raw)
