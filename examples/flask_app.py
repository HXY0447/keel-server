"""Flask on keel (WSGI).

Flask's application object is a two-argument callable, which is exactly what
keel's interface detection uses to pick the WSGI adapter - no configuration
needed::

    python -m keel run examples.flask_app:app --port 8760 --workers 2

The routes are chosen to exercise the parts of the WSGI contract that a
framework actually leans on:

* ``/echo`` and ``/upload`` read ``wsgi.input`` (body pipe, chunked request
  bodies, Werkzeug's multipart parser which calls ``read`` and ``readline``);
* ``/stream`` returns a generator (credit-window backpressure on the write side);
* ``/headers`` proves the environ round-trip, including the mount prefix.
"""

from __future__ import annotations

import os

from flask import Flask, Response, abort, jsonify, request

app = Flask(__name__)


@app.get("/")
def index():
    return f"flask on keel (pid={os.getpid()})"


@app.get("/json")
def json_route():
    return jsonify(
        framework="flask",
        pid=os.getpid(),
        path=request.path,
        query=request.args.to_dict(),
    )


@app.post("/echo")
def echo():
    """Return the raw body. Werkzeug reads it through ``wsgi.input``."""
    body = request.get_data()
    return Response(body, mimetype="application/octet-stream")


@app.post("/upload")
def upload():
    """Multipart parsing: Werkzeug calls ``readline``/``read`` on ``wsgi.input``."""
    field = request.form.get("name", "")
    upload_file = request.files.get("file")
    size = len(upload_file.read()) if upload_file else 0
    return jsonify(field=field, filename=upload_file.filename if upload_file else None, size=size)


@app.get("/stream")
def stream():
    """A generator response: 8 chunks with a flushes in between."""

    def generate():
        for index in range(8):
            yield f"chunk-{index}\n"

    return Response(generate(), mimetype="text/plain")


@app.get("/headers")
def headers():
    """Echo a request header and the WSGI script name keel set."""
    return jsonify(
        x_test=request.headers.get("X-Test", ""),
        script_name=request.environ.get("SCRIPT_NAME", ""),
        path_info=request.environ.get("PATH_INFO", ""),
    )


@app.get("/boom")
def boom():
    abort(500)


def create_app() -> Flask:
    """A factory reference also works: ``examples.flask_app:create_app()``."""
    return app
