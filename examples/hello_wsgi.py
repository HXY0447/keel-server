"""Smallest possible WSGI application.

Run it with::

    python -m keel run examples.hello_wsgi:app --port 8000

``keel`` detects the interface from the signature; there is no server-specific
import here, which is the point of PEP 3333.
"""


def app(environ, start_response):
    name = environ.get("PATH_INFO", "/").lstrip("/") or "world"
    body = f"hello, {name}\n".encode()
    start_response(
        "200 OK",
        [
            ("content-type", "text/plain; charset=utf-8"),
            ("content-length", str(len(body))),
        ],
    )
    return [body]


def echo(environ, start_response):
    """Echoes the request body back, for smoke-testing ``wsgi.input``."""
    length = int(environ.get("CONTENT_LENGTH") or 0)
    data = environ["wsgi.input"].read(length) if length else b""
    start_response(
        "200 OK",
        [
            ("content-type", environ.get("CONTENT_TYPE", "application/octet-stream")),
            ("content-length", str(len(data))),
        ],
    )
    return [data]
