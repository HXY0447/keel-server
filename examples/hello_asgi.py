"""A tiny ASGI app used for manual smoke tests and examples.

Serves both protocols, because that is the point of an ASGI server: the same
callable receives ``scope["type"] == "http"`` for a request and
``"websocket"`` for an upgraded connection.

    python -m keel run examples.hello_asgi:app --port 8000
    curl -i localhost:8000/
    curl -i -X POST --data-binary @README.md localhost:8000/echo
    websocat ws://localhost:8000/ws        # echoes whatever you type
"""

from __future__ import annotations

import asyncio


async def app(scope, receive, send):
    if scope["type"] == "websocket":
        await websocket_echo(scope, receive, send)
        return
    assert scope["type"] == "http"

    if scope["path"] == "/echo":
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
                "headers": [(b"content-type", b"application/octet-stream")],
            }
        )
        await send({"type": "http.response.body", "body": body})
        return

    if scope["path"] == "/slow":
        await asyncio.sleep(2.0)

    body = (
        f"method={scope['method']} path={scope['path']} "
        f"query={scope['query_string']!r} client={scope['client']}\n"
    ).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [
                (b"content-type", b"text/plain; charset=utf-8"),
                (b"content-length", str(len(body)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


async def websocket_echo(scope, receive, send):
    """The minimum WebSocket application: accept, echo, notice the close.

    ``receive`` always yields ``websocket.connect`` first, which is the hook an
    application uses to *reject* a connection (send ``websocket.close`` before
    ``websocket.accept`` and the client gets an HTTP 403).
    """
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
