"""A minimal RFC 6455 client, for tests.

Deliberately hand-rolled instead of pulling in a client library: the point of
the server-side tests is byte-level behaviour (a masked frame, an unmasked one,
a fragmented message, a ping), and a library would hide exactly those.

Client frames *must* be masked and server frames *must not* be, so the two
directions get separate helpers - if the server ever started masking, these
tests would fail instead of quietly working.
"""

from __future__ import annotations

import asyncio
import base64
import os
import struct

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

DEFAULT_MASK = b"\x37\xfa\x21\x3d"


def frame(opcode: int, payload: bytes = b"", *, fin: bool = True, masked: bool = True) -> bytes:
    """Encode a client frame. ``masked=False`` is only for violation tests."""
    header = bytearray()
    header.append((0x80 if fin else 0x00) | (opcode & 0x0F))
    length = len(payload)
    mask_bit = 0x80 if masked else 0x00
    if length < 126:
        header.append(mask_bit | length)
    elif length < 1 << 16:
        header.append(mask_bit | 126)
        header += struct.pack("!H", length)
    else:
        header.append(mask_bit | 127)
        header += struct.pack("!Q", length)
    if not masked:
        return bytes(header) + payload
    header += DEFAULT_MASK
    body = bytes(byte ^ DEFAULT_MASK[index % 4] for index, byte in enumerate(payload))
    return bytes(header) + body


def handshake_request(
    path: str = "/ws",
    *,
    host: str = "t",
    key: bytes | None = None,
    version: bytes = b"13",
    subprotocols: tuple[str, ...] = (),
    method: bytes = b"GET",
    extra: tuple[tuple[bytes, bytes], ...] = (),
) -> bytes:
    key = key if key is not None else base64.b64encode(os.urandom(16))
    head = (
        method
        + b" "
        + path.encode()
        + b" HTTP/1.1\r\nhost: "
        + host.encode()
        + b"\r\nupgrade: websocket\r\nconnection: Upgrade\r\nsec-websocket-key: "
        + key
        + b"\r\nsec-websocket-version: "
        + version
        + b"\r\n"
    )
    if subprotocols:
        head += b"sec-websocket-protocol: " + b", ".join(p.encode() for p in subprotocols) + b"\r\n"
    for name, value in extra:
        head += name + b": " + value + b"\r\n"
    return head + b"\r\n"


def read_head(raw: bytes) -> tuple[int, dict[bytes, bytes]]:
    head, _, _ = raw.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = int(lines[0].split(b" ")[1])
    headers: dict[bytes, bytes] = {}
    for line in lines[1:]:
        name, _, value = line.partition(b":")
        headers[name.strip().lower()] = value.strip()
    return status, headers


class WSClient:
    """Client half of one connection."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, head: bytes) -> None:
        self.reader = reader
        self.writer = writer
        self.head = head

    # ---- construction ---------------------------------------------------
    @classmethod
    async def connect(
        cls, port: int, path: str = "/ws", *, ssl=None, server_hostname: str = "localhost", **kwargs
    ) -> "WSClient":
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=ssl, server_hostname=server_hostname if ssl else None
        )
        writer.write(handshake_request(path, **kwargs))
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
        status, headers = read_head(head)
        if status != 101:
            writer.close()
            raise AssertionError(f"handshake refused: {status} {headers}")
        return cls(reader, writer, head)

    @classmethod
    async def refuse(
        cls, port: int, path: str = "/ws", *, ssl=None, server_hostname: str = "localhost", **kwargs
    ) -> tuple[int, dict, bytes]:
        """Send a handshake and return the plain HTTP answer instead of a 101."""
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=ssl, server_hostname=server_hostname if ssl else None
        )
        try:
            writer.write(handshake_request(path, **kwargs))
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
            status, headers = read_head(head)
            body = b""
            if b"content-length" in headers:
                body = await asyncio.wait_for(
                    reader.readexactly(int(headers[b"content-length"])), 5
                )
            return status, headers, body
        finally:
            writer.close()

    # ---- sending --------------------------------------------------------
    async def send_raw(self, data: bytes) -> None:
        self.writer.write(data)
        await self.writer.drain()

    async def send_text(self, text: str, *, fin: bool = True, opcode: int = OP_TEXT) -> None:
        await self.send_raw(frame(opcode, text.encode(), fin=fin))

    async def send_bytes(self, data: bytes) -> None:
        await self.send_raw(frame(OP_BINARY, data))

    async def send_fragment(self, data: bytes, *, first: bool, last: bool) -> None:
        opcode = OP_TEXT if first else OP_CONT
        await self.send_raw(frame(opcode, data, fin=last))

    async def ping(self, data: bytes = b"") -> None:
        await self.send_raw(frame(OP_PING, data))

    async def send_close(self, code: int = 1000, reason: str = "") -> None:
        """Send a close frame but keep the socket open to read the echo."""
        await self.send_raw(frame(OP_CLOSE, struct.pack("!H", code) + reason.encode()))

    async def close(self, code: int = 1000, reason: str = "") -> None:
        with_suppress = frame(OP_CLOSE, struct.pack("!H", code) + reason.encode())
        try:
            await self.send_raw(with_suppress)
        except (ConnectionError, OSError):
            pass
        self.writer.close()

    def abort(self) -> None:
        self.writer.close()

    # ---- receiving ------------------------------------------------------
    async def recv(self, timeout: float = 5.0) -> tuple:
        """Return ``(kind, payload)``: text/bytes/close/ping/pong/closed."""
        return await asyncio.wait_for(self._recv(), timeout)

    async def _recv(self) -> tuple:
        chunks: list[bytes] | None = None
        opcode = 0
        while True:
            try:
                first = await self.reader.readexactly(2)
            except (asyncio.IncompleteReadError, ConnectionError):
                return ("closed", None)
            opcode_bits = first[0] & 0x0F
            fin = bool(first[0] & 0x80)
            length = first[1] & 0x7F
            if first[1] & 0x80:
                raise AssertionError("server frame is masked; RFC 6455 forbids that")
            if length == 126:
                length = struct.unpack("!H", await self.reader.readexactly(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", await self.reader.readexactly(8))[0]
            payload = await self.reader.readexactly(length) if length else b""

            if opcode_bits == OP_PING:
                return ("ping", payload)
            if opcode_bits == OP_PONG:
                return ("pong", payload)
            if opcode_bits == OP_CLOSE:
                if len(payload) < 2:
                    return ("close", (1005, ""))
                return ("close", (struct.unpack("!H", payload[:2])[0], payload[2:].decode("utf-8", "replace")))
            if opcode_bits in (OP_TEXT, OP_BINARY):
                opcode = opcode_bits
                chunks = [payload]
            elif opcode_bits == OP_CONT:
                if chunks is None:
                    raise AssertionError("continuation without a message")
                chunks.append(payload)
            else:  # pragma: no cover - the server never sends these
                raise AssertionError(f"unexpected opcode 0x{opcode_bits:x}")
            if fin:
                data = b"".join(chunks or [])
                if opcode == OP_TEXT:
                    return ("text", data.decode("utf-8"))
                return ("bytes", data)
