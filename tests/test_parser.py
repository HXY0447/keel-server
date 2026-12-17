from __future__ import annotations

import unittest

from keel.protocol.events import (
    NEED_DATA,
    BodyChunk,
    BodyComplete,
    Header,
    HeadersComplete,
    ParseError,
    RequestStart,
)
from keel.protocol.h11_impl import H11Parser


def drain(parser: H11Parser) -> list:
    events = []
    while True:
        event = parser.next_event()
        if event is NEED_DATA:
            return events
        events.append(event)


class H11ParserTests(unittest.TestCase):
    def test_simple_get(self):
        parser = H11Parser()
        parser.feed_data(b"GET /a?b=1 HTTP/1.1\r\nHost: x\r\n\r\n")
        events = drain(parser)

        self.assertIsInstance(events[0], RequestStart)
        self.assertEqual(events[0].method, b"GET")
        self.assertEqual(events[0].target, b"/a?b=1")
        self.assertEqual(events[0].http_version, "1.1")
        self.assertTrue(any(isinstance(e, Header) and e.name == b"host" for e in events))
        complete = next(e for e in events if isinstance(e, HeadersComplete))
        self.assertTrue(complete.keep_alive)
        self.assertFalse(complete.expect_continue)
        self.assertTrue(any(isinstance(e, BodyComplete) for e in events))

    def test_content_length_body(self):
        parser = H11Parser()
        parser.feed_data(
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello"
        )
        events = drain(parser)
        chunks = [e.data for e in events if isinstance(e, BodyChunk)]
        self.assertEqual(chunks, [b"hello"])
        self.assertTrue(any(isinstance(e, BodyComplete) for e in events))

    def test_chunked_body(self):
        parser = H11Parser()
        parser.feed_data(
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n"
            b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n"
        )
        events = drain(parser)
        chunks = [e.data for e in events if isinstance(e, BodyChunk)]
        self.assertEqual(b"".join(chunks), b"hello world")

    def test_connection_close(self):
        parser = H11Parser()
        parser.feed_data(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        complete = next(
            e for e in drain(parser) if isinstance(e, HeadersComplete)
        )
        self.assertFalse(complete.keep_alive)

    def test_http10_needs_keep_alive(self):
        parser = H11Parser()
        parser.feed_data(b"GET / HTTP/1.0\r\nHost: x\r\n\r\n")
        complete = next(e for e in drain(parser) if isinstance(e, HeadersComplete))
        self.assertFalse(complete.keep_alive)

    def test_expect_continue(self):
        parser = H11Parser()
        parser.feed_data(
            b"POST / HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\n"
            b"Content-Length: 1\r\n\r\n"
        )
        complete = next(e for e in drain(parser) if isinstance(e, HeadersComplete))
        self.assertTrue(complete.expect_continue)

    def test_smuggling_is_rejected(self):
        parser = H11Parser()
        parser.feed_data(
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n"
            b"Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n"
        )
        events = drain(parser)
        self.assertTrue(any(isinstance(e, ParseError) for e in events))
        error = next(e for e in events if isinstance(e, ParseError))
        self.assertIn(error.status, (400, 501))

    def test_header_count_limit(self):
        parser = H11Parser(max_header_count=3)
        parser.feed_data(
            b"GET / HTTP/1.1\r\nHost: x\r\na: 1\r\nb: 2\r\nc: 3\r\n\r\n"
        )
        error = next(e for e in drain(parser) if isinstance(e, ParseError))
        self.assertEqual(error.status, 431)

    def test_request_line_limit(self):
        parser = H11Parser(max_request_line=16)
        parser.feed_data(b"GET /" + b"a" * 40 + b" HTTP/1.1\r\nHost: x\r\n\r\n")
        error = next(e for e in drain(parser) if isinstance(e, ParseError))
        self.assertEqual(error.status, 414)

    def test_body_size_limit(self):
        parser = H11Parser(max_body_size=4)
        parser.feed_data(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n")
        drain(parser)
        parser.feed_data(b"0123456789")
        error = next(e for e in drain(parser) if isinstance(e, ParseError))
        self.assertEqual(error.status, 413)

    def test_incomplete_data_is_need_data(self):
        parser = H11Parser()
        parser.feed_data(b"GET / HTTP/1.1\r\nHost: x\r\n")
        events = []
        while True:
            event = parser.next_event()
            if event is NEED_DATA:
                break
            events.append(event)
        self.assertFalse(any(isinstance(e, RequestStart) for e in events))

    def test_recycling(self):
        parser = H11Parser()
        parser.feed_data(b"GET /1 HTTP/1.1\r\nHost: x\r\n\r\n")
        drain(parser)
        parser.encode_response(200, [(b"content-length", b"0")])
        parser.encode_end()
        self.assertTrue(parser.can_recycle())
        parser.start_next_cycle()
        parser.feed_data(b"GET /2 HTTP/1.1\r\nHost: x\r\n\r\n")
        events = drain(parser)
        start = next(e for e in events if isinstance(e, RequestStart))
        self.assertEqual(start.target, b"/2")


if __name__ == "__main__":
    unittest.main()
