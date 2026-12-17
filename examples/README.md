# Examples

Every file here runs under keel. They are small on purpose: each route exists to
exercise one part of the WSGI/ASGI contract that a framework actually leans on.

| File | Framework | Interface | What it covers |
|---|---|---|---|
| `hello_asgi.py` | none (raw ASGI) | ASGI | the minimum ASGI app: scope/receive/send for **HTTP and WebSocket** |
| `hello_wsgi.py` | none (raw WSGI) | WSGI | the minimum WSGI app |
| `flask_app.py` | Flask 3 | WSGI | `wsgi.input` (length + chunked + multipart), generator responses, 500s |
| `django_project/` | Django 6 | WSGI | `request.body`, `request.POST`, `StreamingHttpResponse`, `request.META` |
| `fastapi_app.py` | FastAPI | ASGI | lifespan state, pydantic bodies, path params, `StreamingResponse`, `HTTPException`, a `WebSocket` route |
| `mixed.toml` | — | WSGI + ASGI | two apps in one worker (`/` WSGI, `/api` ASGI) |
| `frameworks.toml` | Flask + FastAPI | WSGI + ASGI | two *frameworks* in one worker, one per mount |
| `https.toml` | Flask + FastAPI | WSGI + ASGI | the same two frameworks **over TLS**, with the test certificates |

## Run one

```bash
python -m keel run examples.flask_app:app                  --port 8760 --workers 2
python -m keel run examples.django_project.wsgi:application --port 8761
python -m keel run examples.fastapi_app:app                --port 8762 --workers 3

# both frameworks, one process, routed by prefix
python -m keel run --config examples.frameworks.toml       --port 8763
```

There is no `--interface` flag in these commands on purpose: a two-argument
callable is treated as WSGI and a three-argument one as ASGI
(`keel/apps/detect.py`). Passing `--interface` is only needed for something that
lies about its signature.

```bash
curl -s localhost:8760/json
curl -s -X POST --data-binary 'hello' localhost:8760/echo
curl -s localhost:9100/metrics | head        # aggregated across workers

# WebSocket: the raw ASGI echo, and FastAPI's own WebSocket support
websocat ws://localhost:8000/ws              # examples.hello_asgi:app
websocat ws://localhost:8762/ws/bob          # examples.fastapi_app:app
```

A WSGI mount refuses an upgrade with 400 on purpose, so `websocat ws://localhost:8760/` against the Flask example is a useful sanity check that the refusal is explicit rather than a hang.

## Check them all

`verify.py` boots each case as a real supervised server, waits for readiness,
runs its checks over real sockets, then shuts the master down gracefully:

```bash
python examples/verify.py                # all cases
python examples/verify.py flask django   # a subset
python examples/verify.py --keep-log     # keep the server logs for inspection
```

It prints one line per case and exits non-zero on the first failure, with the
server's log tail attached — enough to tell "the framework returned the wrong
thing" from "the server never came up".

The cases also spread across the configuration matrix on purpose: Flask runs on
2 workers with the default parser, Django on **one** worker (still supervised)
with `--parser h11`, FastAPI on 3 workers, the mixed case mounts both frameworks
with the router, and the `https` case repeats the mixed setup over TLS so the
handshake path (and the certificate hot-reload path) is exercised end to end.

## What these examples found

Two server bugs, both invisible without a real framework:

1. **Chunked request bodies read as empty.** WSGI has no way to describe a body
   without `CONTENT_LENGTH`, so frameworks rely on the Gunicorn/Waitress
   extension `wsgi.input_terminated = True`. Keel did not set it; Werkzeug and
   Django therefore read zero bytes. Fixed in `keel/apps/wsgi.py`.
2. **Lifespan state never reached requests.** Abstractions like FastAPI's
   `request.state` are backed by the ASGI lifespan `state` namespace, which the
   server must pass *as the same dict* to both the lifespan scope and request
   scopes. Keel created a throwaway dict per startup, so everything a framework
   stored at boot was discarded. Fixed in `keel/apps/lifespan.py`.

Both have regression tests (`tests/test_wsgi.py`, `tests/test_lifespan.py`).
