"""The C++ binding and its Keel connection adapter."""

import sys
import unittest
from unittest.mock import patch

from keel.cli import build_parser
from keel.config.snapshot import Config
from keel.errors import ConfigValidationError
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
from keel.protocol.parser import cpp_available, create_parser
from tests.test_httptools_parser import REQUESTS, drain, normalize, run

try:
    from keel.protocol.cpp import Error, Field, Framing, Limits, Mode, Parser, Result, State
except ModuleNotFoundError as exc:
    if exc.name != "keel.protocol.cpp._native":
        raise
    Parser = None

requires_cpp = unittest.skipIf(Parser is None, "optional C++ extension not built")


class PolicyTests(unittest.TestCase):
    def test_selection(self):
        args = build_parser().parse_args(["run", "app:app", "--parser", "cpp"])
        self.assertEqual(args.parser, "cpp")
        self.assertEqual(cpp_available(), Parser is not None)

    def test_unavailable_backend_fails_at_validation(self):
        with patch.dict(sys.modules, {"keel.protocol.cpp": None, "keel.protocol.cpp_impl": None}):
            self.assertFalse(cpp_available())
            with self.assertRaisesRegex(ConfigValidationError, r"C\+\+20"):
                Config(parser="cpp").validate()
            self.assertIsNotNone(create_parser(Config()))


@requires_cpp
class BindingTests(unittest.TestCase):
    def test_one_event_at_a_time(self):
        p = Parser()
        self.assertEqual(p.limits, Limits())
        self.assertIs(p.mode, Mode.REQUEST)
        head = b"POST /a%20b HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
        self.assertEqual(p.feed(head + b"3\r\nabc"), Result(State.HEAD_COMPLETE, len(head)))
        self.assertEqual(p.head.url, b"/a%20b")
        self.assertEqual(p.head.authority, b"x")
        self.assertIs(p.head.framing, Framing.CHUNKED)
        self.assertEqual(p.header("HOST"), b"x")
        self.assertEqual(p.headers[0], Field(b"Host", b"x"))

        data = bytearray(b"3\r\nabc\r\n0\r\nX-End: ok\r\n\r\nnext")
        self.assertEqual(p.feed(data), Result(State.BODY_CHUNK, 6))
        view = p.body
        self.assertTrue(view.readonly)
        self.assertEqual(p.body_bytes, 3)
        self.assertEqual(p.feed(data[6:]), Result(State.TRAILERS, len(data) - 10))
        self.assertEqual(p.trailer(b"x-end"), b"ok")
        self.assertIsNone(p.header(b"x-end"))
        self.assertEqual(p.feed(b"next"), Result(State.COMPLETE, 0))
        p.reset_and_release()
        self.assertIsNone(p.head)
        self.assertEqual(bytes(view), b"abc")

    def test_response_modes_and_eof(self):
        p = Parser(Mode.RESPONSE)
        self.assertIs(p.feed(b"HTTP/1.1 200 OK\r\n\r\n").state, State.HEAD_COMPLETE)
        self.assertEqual((p.head.status, p.head.reason), (200, b"OK"))
        self.assertIs(p.head.framing, Framing.UNTIL_EOF)
        self.assertIs(p.feed(b"abc").state, State.BODY_CHUNK)
        self.assertIs(p.finish().state, State.COMPLETE)
        for mode, framing in ((Mode.RESPONSE_TO_HEAD, Framing.NONE),
                              (Mode.RESPONSE_TO_CONNECT, Framing.TUNNEL)):
            p.reset(mode)
            p.feed(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n")
            self.assertIs(p.head.framing, framing)
            self.assertEqual(p.feed(b"extra"), Result(State.COMPLETE, 0))

    def test_limits_and_errors(self):
        with self.assertRaises(TypeError):
            Parser(0)
        with self.assertRaises(OverflowError):
            Parser(limits=Limits(max_headers=-1))
        p = Parser(limits=Limits(max_url_bytes=1))
        self.assertIs(p.feed(b"GET /a HTTP/1.1\r\n").state, State.ERROR)
        self.assertIs(p.error, Error.URL_TOO_LONG)
        p.reset()
        self.assertIs(p.error, Error.NONE)


@requires_cpp
class AdapterTests(unittest.TestCase):
    def test_http11_matches_h11(self):
        Config(parser="cpp").validate()
        for name, raw in REQUESTS.items():
            if b"HTTP/1.0" not in raw:
                with self.subTest(name):
                    self.assertEqual(run("cpp", raw), run("h11", raw))

    def test_bytewise_chunked_then_pipelined_request(self):
        p = create_parser(Config(parser="cpp"))
        raw = (b"POST / HTTP/1.1\r\nHost: t\r\nTransfer-Encoding: chunked\r\n\r\n"
               b"3;key=v\r\nabc\r\n0\r\nX-End: ok\r\n\r\n" + REQUESTS["simple get"])
        events = []
        for byte in raw:
            p.feed_data(bytes([byte]))
            events.extend(drain(p))
        self.assertEqual(normalize(events), run("h11", raw))

    def test_paused_preserves_pipeline_and_eof(self):
        p = create_parser(Config(parser="cpp"))
        p.feed_data(REQUESTS["simple get"] * 2)
        p.feed_data(b"")
        for _ in range(2):
            self.assertEqual(p.next_event(), RequestStart(b"GET", b"/hello", "1.1"))
            self.assertEqual(p.next_event(), Header(b"host", b"example"))
            self.assertEqual(p.next_event(), HeadersComplete())
            self.assertEqual(p.next_event(), BodyComplete())
            self.assertIs(p.next_event(), PAUSED)
            self.assertTrue(p.can_recycle())
            p.start_next_cycle()
        self.assertEqual(p.next_event(), ConnectionClosed())
        self.assertIs(p.next_event(), NEED_DATA)

    def test_incomplete_eof(self):
        p = create_parser(Config(parser="cpp"))
        p.feed_data(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\na")
        p.feed_data(b"")
        events = drain(p)
        self.assertEqual(events[-2], BodyChunk(b"a"))
        self.assertEqual(events[-1].kind, "incomplete")
        self.assertIs(p.next_event(), NEED_DATA)

    def test_close_and_head_response(self):
        p = create_parser(Config(parser="cpp"))
        p.feed_data(b"HEAD / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        events = [p.next_event() for _ in range(5)]
        self.assertEqual(events[-2:], [HeadersComplete(keep_alive=False), BodyComplete()])
        self.assertFalse(p.can_recycle())
        p.set_response_context(keep_alive=False, head_request=True, http_version="1.1")
        self.assertIn(b"Connection: close", p.encode_response(200, []))
        self.assertEqual(p.encode_body(b"hidden") + p.encode_end(), b"")

    def test_no_default_body_cap_in_server(self):
        p = create_parser(Config(parser="cpp"))
        p.feed_data(b"POST / HTTP/1.1\r\nHost: t\r\nContent-Length: 67108865\r\n\r\n")
        self.assertIsInstance(p.next_event(), RequestStart)

    def test_error_mapping(self):
        for config, request, status in (
            ({"max_request_line": 2}, "simple get", 414),
            ({"max_header_count": 1}, "expect continue", 431),
            ({"max_header_size": 10}, "simple get", 431),
            ({"max_body_size": 0}, "post with length", 413),
            ({"max_body_size": 6}, "chunked body", 413),
            ({}, "http 1.0 default", 400),
            ({}, "empty header block", 400),
        ):
            with self.subTest(request=request):
                p = create_parser(Config(parser="cpp", **config))
                p.feed_data(REQUESTS[request])
                error = drain(p)[-1]
                self.assertIsInstance(error, ParseError)
                self.assertEqual(error.status, status)
                self.assertIs(p.next_event(), NEED_DATA)
                self.assertFalse(p.can_recycle())

    def test_upgrade_keeps_only_unconsumed_input(self):
        p = create_parser(Config(parser="cpp"))
        p.feed_data(b"GET / HTTP/1.1\r\nHost: t\r\nConnection: Upgrade\r\n"
                    b"Upgrade: websocket\r\n\r\n\x81")
        p.feed_data(b"\x00")
        self.assertIsInstance(p.next_event(), RequestStart)
        p.switch_protocol()
        self.assertEqual(p.take_trailing(), b"\x81\x00")
        self.assertEqual(p.take_trailing(), b"")
        self.assertIs(p.next_event(), NEED_DATA)
