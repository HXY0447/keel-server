<div align="center">
  <img src="./logo.png" alt="Keel logo" width="300">
</div>

A pure-Python HTTP/1.1 and WebSocket server that runs **WSGI and ASGI applications side by side in one worker**
with built-in master/worker supervision, and supports both Linux and Windows platforms (Master-Worker architecture works on Windows too!).

---

## Quick Start

Run applications directly in your program:
```python
import keel

async def app(scope, receive, send):  # A simple ASGI application
    await send({"type": "http.response.start", "status": 200, "headers": []})
    await send({"type": "http.response.body", "body": b"hello"})

keel.run(app, port=8000)
```

Launch via the command line:
```bash
keel run examples.fastapi_app:app --port 8000 --workers 8
keel run --config examples/frameworks.toml        # Load multiple apps. Flask on /legacy, FastAPI on /api
keel run --config examples/https.toml             # Enable TLS (see examples/https.toml)
```

## Install

```bash
uv pip install -e .            # install keel-server
uv pip install -e ".[fast]"    # with httptools and uvloop (faster than h11 and asyncio)
uv pip install -e ".[dev]"     # with pytest, pytest-asyncio, httptools, uvloop
```

Requires Python 3.11+. See more details in pyproject.toml.

### Optional C++ HTTP/1.1 parser

Installing from source builds the extension when CPython headers and a C++20
compiler are available. On Windows use the MSVC C++ build tools. If compilation
is unavailable, Keel still runs with h11 or httptools.

```bash
uv pip install --reinstall -e .
python -c "from keel.protocol.cpp import Parser; print(Parser)"
keel run examples.hello_asgi:app --parser cpp
```

You can also set `parser = "cpp"` in the configuration file. This backend
accepts HTTP/1.1 only. The default `auto` still prefers httptools and falls
back to h11. An explicit `cpp` selection fails at startup if the extension
cannot be loaded.

For direct parsing, feed one event at a time. Pass the unconsumed suffix
back even when it is empty, since the next event may be `COMPLETE`.

```python
from keel.protocol.cpp import Parser, State, error_message

parser = Parser()
data = memoryview(b"POST / HTTP/1.1\r\nHost: example.org\r\nContent-Length: 2\r\n\r\nok")
while True:
    state, consumed = parser.feed(data)
    data = data[consumed:]
    if state is State.HEAD_COMPLETE:
        print(parser.head.method, parser.head.url, parser.header("host"))
    elif state is State.BODY_CHUNK:
        print(bytes(parser.body))
    elif state is State.TRAILERS:
        print(parser.trailers)
    elif state is State.ERROR:
        raise ValueError(error_message(parser.error))
    elif state in (State.NEED_MORE, State.COMPLETE):
        break
```

On `NEED_MORE`, supply more input or call `finish()` at EOF. On `COMPLETE`,
call `reset()` before feeding any leftover bytes as the next message.
`Parser(Mode.RESPONSE)` parses responses. The body view is read-only and
shares the input buffer. Copy it before reusing mutable input.

## Config

CLI flags, environment variables and a TOML file all feed the same immutable snapshot, in this order of precedence:

```
defaults < TOML file < KEEL_* environment < CLI flags
```
Refer to `keel.toml` for examples and explanations.

Refer to `keel/config/snapshot.py` to see how keel parses the configuration.

Use `keel init <filename>` to generate an example configuration file, in case you accidentally delete `keel.toml`.

## Features you might care about

| Features | What this Framework does |
|---|---|
| How it supports both WSGI/ASGI? | All Workers use a native coroutine event loop, and when calling WSGI applications, execution is offloaded to a thread pool to avoid blocking the event loop. |
| Worker EventLoop | Use asyncio by default and switch to uvloop on Linux if installed. Can be explicitly specified via --loop. |
| HTTP Parser | Select `h11`, `httptools` or `cpp`(my own C++ HTTP/1.1 parser) with `--parser`. The default `auto` uses httptools when installed and h11 otherwise. |
| Reloading | Three triggers that cause the server reload: SIGHUP signal, config file change, code change under `reload_dirs`. TLS certificate and key files will be reloaded, too. |
| Supervision | The Master periodically checks and restarts stuck Workers, waits for Workers to finish processing all connections during graceful shutdown, and supports rolling replacement. Different configuration changes use different update strategies, like HOT-M, HOT-W, Replacement. | 
| Limitations | You can explicitly set the following limitations: `max_connections`, `max_inflight`, `wsgi_queue_limit`, `header_timeout`, `body_timeout`, `send_timeout`, `request_timeout`, `max_request_line`, `max_header_size`, `max_header_count`, etc.
| Logging | Control info will be written into stdout, and access info (one JSON object per request) will be written into the access log. Use `access_log_sample_rate` to configure sampling (4xx/5xx requests will always be recorded). Log rotation is supported, use SIGUSR1 to explicitly trigger. By default, each worker batches access records in a background thread. Use `--no-access-log-thread` to write synchronously.|

## Metrics

Served on `metrics_bind` (a separate port on purpose — those paths leak internal topology and must not be reachable through a public ingress):

| Path | Content |
|---|---|
| `/metrics` | Prometheus text, aggregated across workers with counters that stay monotonic across restarts |
| `/healthz` | liveness JSON |
| `/readyz` | 200 only when every worker is ready; 503 otherwise |
| `/debug/state` | per-worker state, only with `enable_debug_endpoints = true` |

## License

Apache-2.0.
