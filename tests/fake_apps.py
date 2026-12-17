"""Applications used by the routing tests.

They live in their own module because ``[[apps]]`` entries are import strings -
that is the whole point of the configuration format, so the tests have to
resolve them the same way a user would.
"""

from __future__ import annotations

events: list[str] = []


def wsgi_app(environ, start_response):
    body = (
        f"wsgi {environ['SCRIPT_NAME']!r} {environ['PATH_INFO']!r}".encode("latin-1")
    )
    start_response(
        "200 OK",
        [("content-type", "text/plain"), ("content-length", str(len(body)))],
    )
    return [body]


async def asgi_app(scope, receive, send):
    if scope["type"] == "websocket":
        # Same object serves both protocols, like a real framework's ASGI app:
        # the router tests need one mount that can accept an upgrade and one
        # that cannot.
        await receive()
        await send({"type": "websocket.accept"})
        await send({"type": "websocket.send", "text": f"ws {scope['path']!r}"})
        return
    body = f"asgi {scope['root_path']!r} {scope['path']!r}".encode()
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


def _make_lifespan(name: str):
    async def app(scope, receive, send):
        if scope["type"] == "lifespan":
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    events.append(f"{name}:start")
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    events.append(f"{name}:stop")
                    await send({"type": "lifespan.shutdown.complete"})
                    return
            return

    return app


lifespan_one = _make_lifespan("one")
lifespan_two = _make_lifespan("two")


async def failing_startup(scope, receive, send):
    if scope["type"] != "lifespan":  # pragma: no cover - never called
        return
    message = await receive()
    if message["type"] == "lifespan.startup":
        raise RuntimeError("this app refuses to start")
