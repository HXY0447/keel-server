# Keel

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
uv pip install -e ".[fast]"    # with httptools and uvloop (Faster than h11 and asyncio)
uv pip install -e ".[dev]"     # with pytest, pytest-asyncio, httptools, uvloop
```

Requires Python 3.11+. See more details in pyproject.toml.

## Config

CLI flags, environment variables and a TOML file all feed the same immutable snapshot, in this order of precedence:

```
defaults < TOML file < KEEL_* environment < CLI flags
```

```toml
host = "0.0.0.0"
port = 8000
workers = 4
threads = 8                 # WSGI thread pool, per worker
graceful_timeout = 30.0
max_connections = 1000      # 503 past this, instead of an OOM
max_inflight = 1000         # 503 past this, instead of queueing
body_timeout = 30.0         # largest gap between body chunks
send_timeout = 30.0         # a peer that stops reading is disconnected
metrics_bind = "127.0.0.1:9100"
access_log_file = "/var/log/keel/access.log"

[[apps]]
name = "api"
module = "myapp.asgi:app"
interface = "asgi"
mount = "/api"

[[apps]]
name = "web"
module = "myapp.wsgi:application"
interface = "wsgi"
mount = "/"

# TLS keys are flat like every other key:
# tls_certfile = "/etc/ssl/server.crt"
# tls_keyfile  = "/etc/ssl/server.key"
```
For all configuration parameters, see file `keel.toml` or `keel/config/snapshot.py`.

## Features you might care about

| Features | What this Framework does |
|---|---|
| How it supports both WSGI/ASGI? | All Workers use a native coroutine event loop, and when calling WSGI applications, execution is offloaded to a thread pool to avoid blocking the event loop. |
| Worker EventLoop | Use asyncio by default and switch to uvloop on Linux if installed. Can be explicitly specified via --loop. |
| HTTP Parser | Use h11 by default (will be automatically installed) and switch to httptools if installed. Can be explicitly specified via --parser.  |
| Reloading | Three triggers that cause the server reload: SIGHUP signal, config file change, code change under `reload_dirs`. TLS certificate and key files will be reloaded, too. |
| Supervision | The Master periodically checks and restarts stuck Workers, waits for Workers to finish processing all connections during graceful shutdown, and supports Hot-M (for configurations such as log_level and limitations) and rolling replacement (for configurations such as HTTP parsers and TLS). | 
| Limitations | You can explicitly set the following limitations: `max_connections`, `max_inflight`, `wsgi_queue_limit`, `header_timeout`, `body_timeout`, `send_timeout`, `request_timeout`, `max_request_line`, `max_header_size`, `max_header_count`, etc.
| Logging | Control info will be written into stdout, and access info (one JSON object per request) will be written into the access log. Use `access_log_sample_rate` to configure sampling (4xx/5xx requests will always be recorded). Log rotation is supported. Use SIGUSR1 to explicitly trigger. |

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
