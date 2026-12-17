"""Framing, heartbeat encoding and non-blocking channel behaviour."""

from __future__ import annotations

import socket
import struct
import time
import unittest

from keel.supervisor.control import (
    FLAG_MORE,
    HEADER,
    MAGIC,
    ChannelError,
    ChannelFull,
    FrameDecoder,
    Heartbeat,
    Message,
    Peer,
    decode_heartbeat,
    encode,
    encode_heartbeat,
    encode_json,
    heartbeat_payload,
    make_pair,
)


class FrameCodecTests(unittest.TestCase):
    def test_roundtrip(self):
        raw = encode_json(Message.READY, {"wid": 3, "boot_ms": 12})
        frames = FrameDecoder().feed(raw)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].kind, Message.READY)
        self.assertEqual(frames[0].json(), {"wid": 3, "boot_ms": 12})

    def test_header_layout(self):
        raw = encode(Message.DRAIN, b"{}")
        magic, kind, flags, length = HEADER.unpack_from(raw, 0)
        self.assertEqual(magic, MAGIC)
        self.assertEqual(kind, Message.DRAIN)
        self.assertEqual(flags, 0)
        self.assertEqual(length, len(b"{}"))
        self.assertEqual(len(raw), HEADER.size + 2)

    def test_byte_by_byte_delivery(self):
        """A frame split across TCP segments must be reassembled."""
        raw = encode_json(Message.HELLO, {"wid": 1, "proto": 1})
        decoder = FrameDecoder()
        frames = []
        for i in range(len(raw)):
            frames.extend(decoder.feed(raw[i : i + 1]))
            if i < len(raw) - 1:
                self.assertEqual(frames, [])
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].json()["wid"], 1)

    def test_multiple_frames_in_one_feed(self):
        raw = (
            encode_json(Message.HEARTBEAT, {})
            + encode_json(Message.STATS, {"inflight": 2})
            + encode(Message.DRAIN, b"{}")
        )
        frames = FrameDecoder().feed(raw)
        self.assertEqual([f.kind for f in frames], [Message.HEARTBEAT, Message.STATS, Message.DRAIN])

    def test_bad_magic_is_rejected(self):
        raw = bytearray(encode(Message.READY, b"{}"))
        raw[0] = 0x00
        with self.assertRaises(ChannelError):
            FrameDecoder().feed(bytes(raw))

    def test_oversized_length_is_rejected(self):
        raw = struct.pack("<BBBI", MAGIC, Message.READY, 0, 10_000_000)
        with self.assertRaises(ChannelError):
            FrameDecoder().feed(raw)

    def test_declared_length_longer_than_payload_waits(self):
        raw = struct.pack("<BBBI", MAGIC, Message.READY, 0, 10) + b"12345"
        decoder = FrameDecoder()
        self.assertEqual(decoder.feed(raw), [])
        self.assertEqual(decoder.buffered, HEADER.size + 5)

    def test_fragmented_message_is_assembled(self):
        decoder = FrameDecoder()
        first = encode(Message.STATS, b'{"a":', FLAG_MORE)
        second = encode(Message.STATS, b"1}")
        self.assertEqual(decoder.feed(first), [])
        frames = decoder.feed(second)
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0].payload, b'{"a":1}')

    def test_non_json_payload_raises(self):
        frame = FrameDecoder().feed(encode(Message.READY, b"\xff\xfe"))[0]
        with self.assertRaises(ChannelError):
            frame.json()

    def test_payload_limit_enforced_on_encode(self):
        with self.assertRaises(ChannelError):
            encode(Message.STATS, b"x" * (64 * 1024 + 1))


class HeartbeatTests(unittest.TestCase):
    def test_heartbeat_is_sixteen_bytes(self):
        hb = Heartbeat(seq=7, state=1, flags=3, inflight=42, loop_lag_ms=99, rss_kb=1024)
        payload = heartbeat_payload(hb)
        self.assertEqual(len(payload), 16)

    def test_heartbeat_roundtrip(self):
        hb = Heartbeat(seq=2**32 - 1, state=2, flags=1, inflight=65535, loop_lag_ms=5, rss_kb=8)
        frame = FrameDecoder().feed(encode_heartbeat(hb))[0]
        self.assertEqual(frame.kind, Message.HEARTBEAT)
        self.assertEqual(decode_heartbeat(frame), hb)

    def test_inflight_is_saturated(self):
        hb = Heartbeat(seq=0, state=1, flags=0, inflight=70000, loop_lag_ms=0, rss_kb=0)
        decoded = decode_heartbeat(FrameDecoder().feed(encode_heartbeat(hb))[0])
        self.assertEqual(decoded.inflight, 65535)

    def test_flag_accessors(self):
        hb = Heartbeat(seq=0, state=1, flags=0b111, inflight=0, loop_lag_ms=0, rss_kb=0)
        self.assertTrue(hb.lagging)
        self.assertTrue(hb.threadpool_saturated)
        self.assertTrue(hb.accept_paused)

    def test_wrong_payload_size(self):
        frame = FrameDecoder().feed(encode(Message.HEARTBEAT, b"\x00" * 12))[0]
        with self.assertRaises(ChannelError):
            decode_heartbeat(frame)


class PeerTests(unittest.TestCase):
    def test_send_receive(self):
        a, b = make_pair("t")
        try:
            self.assertTrue(a.send_json(Message.READY, {"x": 1}))
            frames, eof = b.recv()
            self.assertFalse(eof)
            self.assertEqual(frames[0].json(), {"x": 1})
        finally:
            a.close()
            b.close()

    def test_eof_is_reported(self):
        a, b = make_pair("t")
        a.close()
        frames, eof = b.recv()
        self.assertEqual(frames, [])
        self.assertTrue(eof)
        b.close()

    def test_recv_returns_eof_once(self):
        a, b = make_pair("t")
        a.close()
        b.recv()
        frames, eof = b.recv()
        self.assertTrue(eof)
        b.close()

    def test_droppable_frame_is_discarded_when_full(self):
        a, b = make_pair("t")
        try:
            a.queue_limit = 20  # smaller than one heartbeat frame + header
            ok = a.send(Message.HEARTBEAT, b"\x00" * 16, droppable=True)
            self.assertFalse(ok)
            self.assertEqual(a.dropped, 1)
        finally:
            a.close()
            b.close()

    def test_non_droppable_frame_raises_when_full(self):
        a, b = make_pair("t")
        try:
            a.queue_limit = 32
            with self.assertRaises(ChannelFull):
                a.send(Message.READY, b"{}" * 20)
        finally:
            a.close()
            b.close()

    def test_send_after_close_is_false(self):
        a, b = make_pair("t")
        a.close()
        b.close()
        self.assertFalse(a.send(Message.READY, b"{}"))

    def test_partial_write_is_buffered(self):
        """A frame larger than the socket buffer must not be lost."""
        left, right = socket.socketpair()
        left.setblocking(False)
        right.setblocking(False)
        peer = Peer(left, name="big", queue_limit=1 << 20)
        try:
            blob = b"x" * 60000
            self.assertTrue(peer.send(Message.STATS, blob))
            expected = HEADER.size + len(blob)
            received = 0
            decoder = FrameDecoder()
            frames = []
            while received < expected:
                try:
                    data = right.recv(65536)
                except BlockingIOError:
                    # The remainder is still queued in the peer: a partial write
                    # is exactly the case under test, so flush and retry instead
                    # of assuming the whole frame fit in the socket buffer.
                    peer.flush()
                    time.sleep(0.001)
                    continue
                if not data:
                    break
                received += len(data)
                frames.extend(decoder.feed(data))
            self.assertEqual(len(frames), 1)
            self.assertEqual(len(frames[0].payload), len(blob))
        finally:
            peer.close()
            right.close()


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
