"""WebSocket: framing, handshake, and the ASGI session over a real socket.

The frame codec is tested on bytes, the handshake on headers, and the session
through a real listening server with a hand-rolled client - the three layers
fail in completely different ways, and a mocked transport would hide the one
that matters (bytes arriving in the wrong order).
"""

from __future__ import annotations

import asyncio
import base64
import struct
import unittest

from keel.config.snapshot import Config
from keel.errors import ConfigValidationError
from keel.protocol.wsframe import (
    CLOSE_INVALID_DATA,
    CLOSE_NO_STATUS,
    CLOSE_PROTOCOL_ERROR,
    CLOSE_TOO_BIG,
    OP_BINARY,
    OP_CONT,
    OP_PING,
    OP_PONG,
    OP_TEXT,
    Frame,
    FrameError,
    FrameReader,
    MessageAssembler,
    decode_close,
    encode,
    encode_close,
    valid_close_code,
)
from keel.protocol.websocket import (
    HandshakeError,
    accept_key,
    is_websocket_upgrade,
    parse_handshake,
)
from keel.runtime.server import Server
from tests import wsclient
from tests.wsclient import WSClient

try:  # optional: the framework acceptance test skips when FastAPI is absent
    from fastapi import FastAPI, WebSocket, WebSocketDisconnect
except Exception:  # pragma: no cover - optional dependency
    FastAPI = WebSocket = WebSocketDisconnect = None

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


async def start_ws_server(app, **kwargs) -> tuple[Server, int]:
    kwargs.setdefault("lifespan", False)
    kwargs.setdefault("metrics_bind", "")
    kwargs.setdefault("access_log", False)
    kwargs.setdefault("ws_close_timeout", 0.5)
    config = Config(host="127.0.0.1", port=0, **kwargs)
    server = Server(config, app)
    await server.start()
    port = server._server.sockets[0].getsockname()[1]
    return server, port


async def echo_app(scope, receive, send):
    message = await receive()
    assert message["type"] == "websocket.connect", message
    await send({"type": "websocket.accept"})
    while True:
        message = await receive()
        if message["type"] == "websocket.disconnect":
            return
        if message.get("text") is not None:
            await send({"type": "websocket.send", "text": message["text"]})
        else:
            await send({"type": "websocket.send", "bytes": message["bytes"]})


def masked(payload: bytes, mask: bytes = b"\x01\x02\x03\x04") -> bytes:
    return bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))


def client_frame(opcode: int, payload: bytes = b"", *, fin: bool = True, mask: bytes = b"\x01\x02\x03\x04") -> bytes:
    header = bytearray([(0x80 if fin else 0) | opcode])
    length = len(payload)
    if length < 126:
        header.append(0x80 | length)
    elif length < 1 << 16:
        header.append(0x80 | 126)
        header += struct.pack("!H", length)
    else:
        header.append(0x80 | 127)
        header += struct.pack("!Q", length)
    header += mask
    return bytes(header) + masked(payload, mask)


# ---------------------------------------------------------------------------
# frame codec
# ---------------------------------------------------------------------------
class FrameEncodeTests(unittest.TestCase):
    def test_small_payload_is_not_extended(self):
        self.assertEqual(encode(OP_TEXT, b"hi"), b"\x81\x02hi")

    def test_126_switches_to_16_bit_length(self):
        data = b"x" * 126
        encoded = encode(OP_BINARY, data)
        self.assertEqual(encoded[:4], b"\x82\x7e\x00\x7e")
        self.assertEqual(encoded[4:], data)

    def test_65536_switches_to_64_bit_length(self):
        data = b"y" * 65536
        encoded = encode(OP_BINARY, data)
        self.assertEqual(encoded[:2], b"\x82\x7f")
        self.assertEqual(struct.unpack("!Q", encoded[2:10])[0], 65536)

    def test_server_frames_are_never_masked(self):
        for opcode in (OP_TEXT, OP_BINARY, OP_PING):
            with self.subTest(opcode=opcode):
                self.assertEqual(encode(opcode, b"a")[1] & 0x80, 0)

    def test_close_frame_carries_code_and_reason(self):
        payload = encode_close(1000, "bye")[2:]
        self.assertEqual(payload[:2], struct.pack("!H", 1000))
        self.assertEqual(payload[2:], b"bye")

    def test_close_reason_truncates_at_utf8_boundary(self):
        for size in (119, 120, 121, 122):
            prefix = "x" * size
            payload = encode_close(1000, prefix + "\U0001f600more")[2:]
            self.assertLessEqual(len(payload), 125)
            expected = prefix + ("\U0001f600" if size == 119 else "")
            self.assertEqual(decode_close(payload), (1000, expected))

    def test_a_reserved_close_code_cannot_be_sent(self):
        for code in (1005, 1006, 1015, 999, 500):
            with self.subTest(code=code), self.assertRaises(ValueError):
                encode_close(code)


class FrameReaderTests(unittest.TestCase):
    def reader(self, max_payload: int = 1024) -> FrameReader:
        return FrameReader(max_payload=max_payload)

    def test_one_masked_frame(self):
        data = client_frame(OP_TEXT, b"hello")
        frames = self.reader().feed(data)
        self.assertEqual(frames, [Frame(True, OP_TEXT, b"hello")])

    def test_two_frames_in_one_feed(self):
        data = client_frame(OP_TEXT, b"a") + client_frame(OP_BINARY, b"b")
        frames = self.reader().feed(data)
        self.assertEqual([f.payload for f in frames], [b"a", b"b"])

    def test_byte_by_byte_delivery(self):
        data = client_frame(OP_TEXT, b"chunked")
        reader = self.reader()
        out = []
        for index in range(len(data)):
            out.extend(reader.feed(data[index : index + 1]))
        self.assertEqual([f.payload for f in out], [b"chunked"])

    def test_masking_is_actually_applied(self):
        # Same payload, different masks: if the reader ignored the mask the two
        # frames would decode identically (or not at all).
        one = self.reader().feed(client_frame(OP_TEXT, b"secret", mask=b"\x00\x00\x00\x00"))
        two = self.reader().feed(client_frame(OP_TEXT, b"secret", mask=b"\xff\xff\xff\xff"))
        self.assertEqual(one[0].payload, two[0].payload)

    def test_unmasked_client_frame_is_a_protocol_error(self):
        data = wsclient.frame(OP_TEXT, b"x", masked=False)
        with self.assertRaises(FrameError) as raised:
            self.reader().feed(data)
        self.assertEqual(raised.exception.code, CLOSE_PROTOCOL_ERROR)

    def test_reserved_bits_are_rejected(self):
        data = bytearray(client_frame(OP_TEXT, b"x"))
        data[0] |= 0x40
        with self.assertRaises(FrameError):
            self.reader().feed(bytes(data))

    def test_unknown_opcode_is_rejected(self):
        with self.assertRaises(FrameError):
            self.reader().feed(client_frame(0x5, b"x"))

    def test_fragmented_control_frame_is_rejected(self):
        with self.assertRaises(FrameError):
            self.reader().feed(client_frame(OP_PING, b"x", fin=False))

    def test_oversized_control_frame_is_rejected(self):
        with self.assertRaises(FrameError):
            self.reader().feed(client_frame(OP_PING, b"x" * 126))

    def test_announced_oversize_fails_before_buffering_it(self):
        # Only the header is fed: a 10 MiB announcement must fail now, not after
        # the peer has made us buffer 10 MiB.
        header = bytes([0x82, 0x80 | 127]) + struct.pack("!Q", 10 * 1024 * 1024)
        with self.assertRaises(FrameError) as raised:
            self.reader(max_payload=1024).feed(header)
        self.assertEqual(raised.exception.code, CLOSE_TOO_BIG)

    def test_64_bit_length_with_the_high_bit_set_is_rejected(self):
        header = bytes([0x82, 0x80 | 127]) + struct.pack("!Q", 1 << 63)
        with self.assertRaises(FrameError):
            self.reader().feed(header)


class MessageAssemblerTests(unittest.TestCase):
    def asm(self, max_size: int = 1024) -> MessageAssembler:
        return MessageAssembler(max_size=max_size)

    def test_fragments_are_joined(self):
        asm = self.asm()
        self.assertIsNone(asm.add(Frame(False, OP_TEXT, b"he")))
        self.assertIsNone(asm.add(Frame(False, OP_CONT, b"ll")))
        self.assertEqual(asm.add(Frame(True, OP_CONT, b"o")), (OP_TEXT, b"hello"))

    def test_a_continuation_needs_a_message(self):
        with self.assertRaises(FrameError):
            self.asm().add(Frame(True, OP_CONT, b"o"))

    def test_a_new_message_cannot_start_inside_a_fragment(self):
        asm = self.asm()
        asm.add(Frame(False, OP_TEXT, b"a"))
        with self.assertRaises(FrameError):
            asm.add(Frame(True, OP_TEXT, b"b"))

    def test_the_total_size_is_capped_across_fragments(self):
        asm = self.asm(max_size=8)
        self.assertIsNone(asm.add(Frame(False, OP_TEXT, b"aaaa")))
        with self.assertRaises(FrameError) as raised:
            asm.add(Frame(False, OP_CONT, b"bbbbb"))
        self.assertEqual(raised.exception.code, CLOSE_TOO_BIG)


class ClosePayloadTests(unittest.TestCase):
    def test_empty_payload_means_no_status(self):
        self.assertEqual(decode_close(b""), (CLOSE_NO_STATUS, ""))

    def test_code_and_reason(self):
        self.assertEqual(decode_close(struct.pack("!H", 1001) + b"away"), (1001, "away"))

    def test_one_byte_payload_is_invalid(self):
        with self.assertRaises(FrameError):
            decode_close(b"\x03")

    def test_reserved_codes_are_rejected(self):
        for code in (1005, 1006, 1015, 999):
            with self.subTest(code=code), self.assertRaises(FrameError):
                decode_close(struct.pack("!H", code))

    def test_invalid_utf8_reason(self):
        with self.assertRaises(FrameError) as raised:
            decode_close(struct.pack("!H", 1000) + b"\xff\xfe")
        self.assertEqual(raised.exception.code, CLOSE_INVALID_DATA)

    def test_valid_close_code_ranges(self):
        for code in (1000, 1001, 1002, 1003, 1007, 1011, 3000, 4999):
            self.assertTrue(valid_close_code(code), code)
        for code in (0, 999, 1004, 1005, 1006, 1015, 5000):
            self.assertFalse(valid_close_code(code), code)


# ---------------------------------------------------------------------------
# handshake
# ---------------------------------------------------------------------------
class HandshakeTests(unittest.TestCase):
    RFC_KEY = b"dGhlIHNhbXBsZSBub25jZQ=="

    def headers(self, overrides: dict | None = None) -> list[tuple[bytes, bytes]]:
        base = {
            b"host": b"t",
            b"upgrade": b"websocket",
            b"connection": b"Upgrade",
            b"sec-websocket-key": self.RFC_KEY,
            b"sec-websocket-version": b"13",
        }
        if overrides:
            base.update(overrides)
        # None drops a header, which is how the "missing key" cases are written.
        return [(name, value) for name, value in base.items() if value is not None]

    def test_the_rfc_accept_vector(self):
        self.assertEqual(accept_key(self.RFC_KEY), b"s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")

    def test_a_valid_handshake(self):
        handshake = parse_handshake(b"GET", "1.1", self.headers())
        self.assertEqual(handshake.key, self.RFC_KEY)
        self.assertEqual(handshake.subprotocols, ())

    def test_subprotocols_keep_the_client_order(self):
        headers = self.headers({b"sec-websocket-protocol": b"chat, superchat"})
        self.assertEqual(
            parse_handshake(b"GET", "1.1", headers).subprotocols, ("chat", "superchat")
        )

    def test_upgrade_detection_needs_both_headers(self):
        self.assertTrue(is_websocket_upgrade(self.headers()))
        self.assertFalse(
            is_websocket_upgrade([(b"upgrade", b"websocket")]),
            "Connection: Upgrade is what makes it an upgrade",
        )
        self.assertFalse(
            is_websocket_upgrade([(b"connection", b"Upgrade")]),
            "an upgrade without a protocol is not a WebSocket",
        )
        self.assertFalse(is_websocket_upgrade([(b"connection", b"keep-alive")]))
        self.assertTrue(
            is_websocket_upgrade(
                [(b"upgrade", b"WEBSOCKET"), (b"connection", b"keep-alive, Upgrade")]
            )
        )

    def test_a_missing_key_is_400(self):
        with self.assertRaises(HandshakeError) as raised:
            parse_handshake(b"GET", "1.1", self.headers({b"sec-websocket-key": None}))
        self.assertEqual(raised.exception.status, 400)

    def test_a_key_of_the_wrong_length_is_400(self):
        bad = base64.b64encode(b"short")
        with self.assertRaises(HandshakeError):
            parse_handshake(b"GET", "1.1", self.headers({b"sec-websocket-key": bad}))

    def test_a_non_base64_key_is_400(self):
        with self.assertRaises(HandshakeError):
            parse_handshake(b"GET", "1.1", self.headers({b"sec-websocket-key": b"!!!!"}))

    def test_an_old_version_gets_426_with_the_supported_one(self):
        with self.assertRaises(HandshakeError) as raised:
            parse_handshake(b"GET", "1.1", self.headers({b"sec-websocket-version": b"8"}))
        self.assertEqual(raised.exception.status, 426)
        self.assertEqual(raised.exception.headers, [(b"sec-websocket-version", b"13")])

    def test_post_is_405(self):
        with self.assertRaises(HandshakeError) as raised:
            parse_handshake(b"POST", "1.1", self.headers())
        self.assertEqual(raised.exception.status, 405)

    def test_http10_is_refused(self):
        with self.assertRaises(HandshakeError):
            parse_handshake(b"GET", "1.0", self.headers())


# ---------------------------------------------------------------------------
# the session, over a real socket
# ---------------------------------------------------------------------------
class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def test_text_echo(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_text("hello")
            self.assertEqual(await client.recv(), ("text", "hello"))
            await client.send_text("again")
            self.assertEqual(await client.recv(), ("text", "again"))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_binary_echo(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_bytes(b"\x00\x01\xff")
            self.assertEqual(await client.recv(), ("bytes", b"\x00\x01\xff"))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_the_accept_response_carries_the_right_key(self):
        server, port = await start_ws_server(echo_app)
        key = base64.b64encode(b"0123456789abcdef")
        client = await WSClient.connect(port, key=key)
        try:
            _, headers = wsclient.read_head(client.head)
            self.assertEqual(headers[b"sec-websocket-accept"], accept_key(key))
            self.assertEqual(headers[b"upgrade"], b"websocket")
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_fragmented_client_message_is_one_message(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_fragment(b"he", first=True, last=False)
            await client.send_fragment(b"ll", first=False, last=False)
            await client.send_fragment(b"o", first=False, last=True)
            self.assertEqual(await client.recv(), ("text", "hello"))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_a_ping_is_answered_with_a_pong(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.ping(b"are you there")
            self.assertEqual(await client.recv(), ("pong", b"are you there"))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_the_client_close_is_echoed(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_close(1000, "bye")
            self.assertEqual(await client.recv(), ("close", (1000, "")))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_an_unmasked_frame_closes_with_1002(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_raw(wsclient.frame(OP_TEXT, b"x", masked=False))
            kind, payload = await client.recv()
            self.assertEqual(kind, "close")
            self.assertEqual(payload[0], CLOSE_PROTOCOL_ERROR)
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_invalid_utf8_text_closes_with_1007(self):
        server, port = await start_ws_server(echo_app)
        client = await WSClient.connect(port)
        try:
            await client.send_raw(client_frame(OP_TEXT, b"\xff\xfe"))
            kind, payload = await client.recv()
            self.assertEqual(kind, "close")
            self.assertEqual(payload[0], CLOSE_INVALID_DATA)
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_an_oversized_message_closes_with_1009(self):
        server, port = await start_ws_server(echo_app, ws_max_message_size=16)
        client = await WSClient.connect(port)
        try:
            await client.send_text("x" * 32)
            kind, payload = await client.recv()
            self.assertEqual(kind, "close")
            self.assertEqual(payload[0], CLOSE_TOO_BIG)
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_a_silent_peer_fails_the_ping_keepalive(self):
        server, port = await start_ws_server(
            echo_app, ws_ping_interval=0.05, ws_ping_timeout=0.05
        )
        client = await WSClient.connect(port)
        try:
            self.assertEqual(await client.recv(), ("ping", b""))
            # The test client never answers, so the session must give up.
            kind, payload = await client.recv()
            self.assertEqual(kind, "close")
            self.assertEqual(payload[0], 1011)
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_a_pong_keeps_the_session_alive(self):
        server, port = await start_ws_server(
            echo_app, ws_ping_interval=0.05, ws_ping_timeout=0.5
        )
        client = await WSClient.connect(port)
        try:
            for _ in range(3):
                self.assertEqual(await client.recv(), ("ping", b""))
                await client.send_raw(client_frame(OP_PONG, b""))
            await client.send_text("still here")
            self.assertEqual(await client.recv(), ("text", "still here"))
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_frames_pipelined_with_the_handshake_are_not_lost(self):
        from importlib.util import find_spec

        for parser in ("h11", "httptools"):
            if parser == "httptools" and find_spec(parser) is None:
                continue
            with self.subTest(parser=parser):
                await self._check_early_frame(parser)

    async def _check_early_frame(self, parser):
        server, port = await start_ws_server(echo_app, parser=parser)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(wsclient.handshake_request("/ws") + client_frame(OP_TEXT, b"early"))
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            self.assertEqual(wsclient.read_head(head)[0], 101)
            # Read the echoed frame the server produced from the pipelined one.
            client = WSClient(reader, writer, head)
            self.assertEqual(await client.recv(), ("text", "early"))
        finally:
            writer.close()
            await server.shutdown(timeout=5)


class RejectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_wsgi_application_gets_400(self):
        def wsgi_app(environ, start_response):
            start_response("200 OK", [("content-length", "2")])
            return [b"ok"]

        server, port = await start_ws_server(wsgi_app)
        try:
            status, headers, body = await WSClient.refuse(port)
            self.assertEqual(status, 400)
            self.assertIn(b"not supported", body)
            self.assertEqual(
                server.metrics.snapshot()["keel_websocket_rejected_total"],
                {("wsgi",): 1.0},
            )
        finally:
            await server.shutdown(timeout=5)

    async def test_an_application_that_closes_before_accepting_is_403(self):
        async def reject_app(scope, receive, send):
            await receive()
            await send({"type": "websocket.close", "code": 4003})

        server, port = await start_ws_server(reject_app)
        try:
            status, _, _ = await WSClient.refuse(port)
            self.assertEqual(status, 403)
        finally:
            await server.shutdown(timeout=5)

    async def test_a_raising_application_is_500(self):
        async def broken_app(scope, receive, send):
            await receive()
            raise RuntimeError("boom")

        server, port = await start_ws_server(broken_app)
        try:
            status, _, _ = await WSClient.refuse(port)
            self.assertEqual(status, 500)
        finally:
            await server.shutdown(timeout=5)

    async def test_websocket_can_be_disabled(self):
        server, port = await start_ws_server(echo_app, websocket=False)
        try:
            status, _, body = await WSClient.refuse(port)
            self.assertEqual(status, 400)
            self.assertIn(b"disabled", body)
        finally:
            await server.shutdown(timeout=5)

    async def test_an_unsupported_version_is_426(self):
        server, port = await start_ws_server(echo_app)
        try:
            status, headers, _ = await WSClient.refuse(port, version=b"8")
            self.assertEqual(status, 426)
            self.assertEqual(headers[b"sec-websocket-version"], b"13")
        finally:
            await server.shutdown(timeout=5)

    async def test_a_plain_http_request_to_the_same_path_still_works(self):
        async def app(scope, receive, send):
            if scope["type"] == "websocket":
                await receive()
                await send({"type": "websocket.accept"})
                await send({"type": "websocket.close"})
                return
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"http"})

        server, port = await start_ws_server(app)
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /ws HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 5)
            self.assertIn(b"200", raw.split(b"\r\n")[0])
            self.assertIn(b"http", raw)
            writer.close()
        finally:
            await server.shutdown(timeout=5)


class PreAcceptTests(unittest.IsolatedAsyncioTestCase):
    """Nothing may be written before the 101 — not even a pong."""

    async def test_a_frame_sent_before_accept_is_not_written_into_the_handshake(self):
        release = asyncio.Event()

        async def app(scope, receive, send):
            await receive()
            await release.wait()          # the application accepts late
            await send({"type": "websocket.accept"})
            await send({"type": "websocket.send", "text": "after"})

        server, port = await start_ws_server(app)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(wsclient.handshake_request("/ws"))
            await writer.drain()
            await asyncio.sleep(0.05)     # the session exists, accept has not run
            writer.write(client_frame(OP_PING, b"early"))
            await writer.drain()
            await asyncio.sleep(0.05)

            release.set()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            self.assertEqual(wsclient.read_head(head)[0], 101)
            self.assertNotIn(
                b"\x89", head, "a pong frame leaked into the handshake response"
            )

            client = WSClient(reader, writer, head)
            # The buffered ping is answered once the connection is a frame
            # stream, in order, before the application's own message.
            self.assertEqual(await client.recv(), ("pong", b"early"))
            self.assertEqual(await client.recv(), ("text", "after"))
        finally:
            writer.close()
            await server.shutdown(timeout=5)

    async def test_no_ping_is_sent_before_the_application_accepts(self):
        async def app(scope, receive, send):
            await receive()
            await asyncio.sleep(0.2)
            await send({"type": "websocket.close", "code": 4000})

        server, port = await start_ws_server(app, ws_ping_interval=0.01, ws_ping_timeout=0.05)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(wsclient.handshake_request("/ws"))
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 5)
        finally:
            writer.close()
            await server.shutdown(timeout=5)
        # A 403 and nothing else: no frame bytes before the response.
        self.assertTrue(raw.startswith(b"HTTP/1.1 403"), raw[:60])
        self.assertNotIn(b"\x89", raw)


class RoutingAndLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_subprotocol_negotiation(self):
        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept", "subprotocol": scope["subprotocols"][1]})

        server, port = await start_ws_server(app)
        try:
            client = await WSClient.connect(port, subprotocols=("chat", "superchat"))
            _, headers = wsclient.read_head(client.head)
            self.assertEqual(headers[b"sec-websocket-protocol"], b"superchat")
            client.abort()
        finally:
            await server.shutdown(timeout=5)

    async def test_accepting_an_unoffered_subprotocol_is_refused(self):
        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept", "subprotocol": "nope"})

        server, port = await start_ws_server(app)
        try:
            status, _, _ = await WSClient.refuse(port, subprotocols=("chat",))
            self.assertEqual(status, 500, "an invalid accept must not reach the wire")
        finally:
            await server.shutdown(timeout=5)

    async def test_extra_accept_headers_reach_the_client(self):
        async def app(scope, receive, send):
            await receive()
            await send(
                {
                    "type": "websocket.accept",
                    "headers": [(b"x-session", b"abc123")],
                }
            )

        server, port = await start_ws_server(app)
        try:
            client = await WSClient.connect(port)
            _, headers = wsclient.read_head(client.head)
            self.assertEqual(headers[b"x-session"], b"abc123")
            client.abort()
        finally:
            await server.shutdown(timeout=5)

    async def test_a_router_serves_websockets_only_from_the_asgi_mount(self):
        """One process, two mounts: /api upgrades, / refuses with 400.

        This is the WSGI+ASGI mix the project exists for, and the reason the
        check has to happen per mount rather than once per server.
        """
        server, port = await start_ws_server(
            None,
            apps=(
                {"name": "api", "module": "tests.fake_apps:asgi_app", "mount": "/api"},
                {"name": "web", "module": "tests.fake_apps:wsgi_app", "mount": "/"},
            ),
        )
        try:
            client = await WSClient.connect(port, path="/api/ws")
            self.assertEqual(await client.recv(), ("text", "ws '/ws'"))
            client.abort()

            status, _, body = await WSClient.refuse(port, path="/legacy/ws")
            self.assertEqual(status, 400)
            self.assertIn(b"not supported", body)
        finally:
            await server.shutdown(timeout=5)

    async def test_peer_close_follows_already_queued_messages(self):
        events = []
        release = asyncio.Event()
        done = asyncio.Event()

        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            await release.wait()
            for _ in range(4):
                events.append(await receive())
            done.set()

        server, port = await start_ws_server(app)
        self.addAsyncCleanup(server.shutdown, timeout=5)
        client = await WSClient.connect(port)
        self.addCleanup(client.abort)
        await client.send_text("one")
        await client.send_text("two")
        await client.send_close(1000, "bye")
        self.assertEqual((await client.recv())[0], "close")
        release.set()
        await asyncio.wait_for(done.wait(), 2)
        self.assertEqual([event.get("text") for event in events[:2]], ["one", "two"])
        self.assertEqual(events[2], {"type": "websocket.disconnect", "code": 1000, "reason": "bye"})
        self.assertEqual(events[3], events[2])

    async def test_drain_closes_sessions_with_1001(self):
        closed = asyncio.Event()

        async def app(scope, receive, send):
            await receive()
            await send({"type": "websocket.accept"})
            while True:
                message = await receive()
                if message["type"] == "websocket.disconnect":
                    closed.set()
                    return

        server, port = await start_ws_server(app)
        client = await WSClient.connect(port)
        try:
            await server.shutdown(timeout=5)
            kind, payload = await client.recv()
            self.assertEqual(kind, "close")
            self.assertEqual(payload[0], 1001)
            self.assertTrue(closed.is_set(), "the application saw the disconnect")
        finally:
            client.abort()
            await server.shutdown(timeout=5)

    async def test_metrics_and_access_log_describe_the_session(self):
        import io
        import json

        stream = io.StringIO()
        from keel.obs.access import AccessLogger

        access = AccessLogger(stream=stream, start=False)
        config = Config(
            host="127.0.0.1",
            port=0,
            lifespan=False,
            metrics_bind="",
            access_log=True,
            ws_close_timeout=0.5,
        )
        server = Server(config, echo_app, access=access)
        await server.start()
        port = server._server.sockets[0].getsockname()[1]
        try:
            client = await WSClient.connect(port)
            await client.send_text("hi")
            await client.recv()
            client.abort()
            await asyncio.sleep(0.1)

            access.flush()
            (line,) = [json.loads(item) for item in stream.getvalue().splitlines() if item]
            self.assertEqual(line["status"], 101)
            self.assertGreaterEqual(line["dur_ms"], 0)

            snapshot = server.metrics.snapshot()
            self.assertEqual(snapshot["keel_websocket_connections_total"][()], 1.0)
            self.assertIn("keel_websocket_closed_total", snapshot)
        finally:
            access.close()
            await server.shutdown(timeout=5)


class TlsTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_secure_session_reports_wss_and_echoes(self):
        from tests.support import CERT, KEY, client_context

        seen = {}

        async def app(scope, receive, send):
            seen["scheme"] = scope["scheme"]
            await receive()
            await send({"type": "websocket.accept"})
            message = await receive()
            await send({"type": "websocket.send", "text": message["text"]})

        server, port = await start_ws_server(
            app, tls_certfile=CERT, tls_keyfile=KEY
        )
        client = await WSClient.connect(port, ssl=client_context())
        try:
            await client.send_text("over tls")
            self.assertEqual(await client.recv(), ("text", "over tls"))
            self.assertEqual(seen["scheme"], "wss")
        finally:
            client.abort()
            await server.shutdown(timeout=5)


class FrameworkTests(unittest.IsolatedAsyncioTestCase):
    """A real framework is the only honest test of the ASGI websocket scope."""

    async def test_starlette_websocket_round_trip(self):
        if FastAPI is None:  # pragma: no cover - optional dependency
            self.skipTest("fastapi is not installed")

        # The route must be declared with a *module-level* WebSocket name: this
        # module postpones annotations (``from __future__ import annotations``),
        # and FastAPI resolves them with ``get_type_hints`` against the module
        # globals - a name imported inside this method is invisible to it, and
        # the parameter silently becomes a required query argument.
        app = FastAPI()

        @app.websocket("/ws/{name}")
        async def endpoint(websocket: WebSocket, name: str) -> None:
            await websocket.accept()
            await websocket.send_text(f"welcome {name}")
            try:
                while True:
                    await websocket.send_text(f"{name}: {await websocket.receive_text()}")
            except WebSocketDisconnect:
                return

        server, port = await start_ws_server(app, lifespan=True)
        client = await WSClient.connect(port, path="/ws/bob")
        try:
            self.assertEqual(await client.recv(), ("text", "welcome bob"))
            await client.send_text("hi")
            self.assertEqual(await client.recv(), ("text", "bob: hi"))
            await client.send_close(1000)
            self.assertEqual(await client.recv(), ("close", (1000, "")))
        finally:
            client.abort()
            await server.shutdown(timeout=5)


class ConfigTests(unittest.TestCase):
    def test_defaults(self):
        config = Config()
        self.assertTrue(config.websocket)
        self.assertEqual(config.ws_max_message_size, 1 << 20)
        self.assertGreater(config.ws_ping_interval, 0)
        config.validate()

    def test_validation(self):
        with self.assertRaises(ConfigValidationError):
            Config(ws_max_message_size=0).validate()
        for field in ("ws_ping_interval", "ws_ping_timeout", "ws_close_timeout"):
            with self.subTest(field=field), self.assertRaises(ConfigValidationError):
                Config(**{field: -1}).validate()

    def test_the_knobs_are_hot_worker_settings(self):
        from keel.config.classify import HOT_W, class_of

        for name in (
            "websocket",
            "ws_max_message_size",
            "ws_ping_interval",
            "ws_ping_timeout",
            "ws_close_timeout",
        ):
            self.assertEqual(class_of(name), HOT_W, name)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
