"""Command line interface.
"""

from __future__ import annotations

import argparse
import sys
from importlib.resources import files
from pathlib import Path
from typing import Sequence

from keel import __version__
from keel.api import run
from keel.errors import ExitCode, KeelError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="keel",
        description="A pure-Python HTTP server for WSGI and ASGI applications.",
    )
    parser.add_argument("--version", action="version", version=f"keel {__version__}")
    sub = parser.add_subparsers(dest="command")

    init_p = sub.add_parser("init", help="write an annotated example configuration")
    init_p.add_argument(
        "path", nargs="?", type=Path, default=Path("keel.toml"),
        help="output file (default: keel.toml in the current directory)",
    )
    init_p.add_argument(
        "--force", action="store_true", help="overwrite an existing configuration file"
    )

    run_p = sub.add_parser("run", help="start the server")
    run_p.add_argument(
        "app",
        nargs="?",
        help="application reference, e.g. module:app (omit with [[apps]] in --config)",
    )
    run_p.add_argument("--interface", choices=("auto", "asgi", "wsgi"), default=None)
    run_p.add_argument(
        "--parser",
        choices=("auto", "h11", "httptools", "cpp"),
        default=None,
        help="HTTP parser backend (auto prefers httptools, then h11. cpp requires HTTP/1.1)",
    )
    run_p.add_argument(
        "--loop",
        choices=("auto", "uvloop", "asyncio"),
        default=None,
        help=(
            "event loop backend (auto: uvloop when installed, else asyncio; "
            "uvloop is unavailable on Windows)"
        ),
    )
    run_p.add_argument("--host", default=None)
    run_p.add_argument("--port", type=int, default=None)
    run_p.add_argument("--uds", default=None, help="bind a unix domain socket")
    run_p.add_argument("--fd", type=int, default=None, help="inherit a listening socket")
    run_p.add_argument(
        "--workers",
        type=int,
        default=None,
        help="worker processes to spawn (1 still runs under the master)",
    )
    run_p.add_argument(
        "--single-process",
        dest="supervise",
        action="store_false",
        default=True,
        help=(
            "run the server in this process without the master/worker model "
            "(no SIGHUP reload and no file watching; useful under a debugger)"
        ),
    )
    run_p.add_argument("--threads", type=int, default=None, help="WSGI thread pool size")
    run_p.add_argument(
        "--preload",
        action="store_true",
        default=None,
        help="import the application once in the master, then fork (POSIX only)",
    )
    run_p.add_argument("--config", default=None, help="path to a TOML config file")
    run_p.add_argument("--root-path", dest="root_path", default=None)
    run_p.add_argument(
        "--log-level",
        dest="log_level",
        choices=("critical", "error", "warning", "info", "debug"),
        default=None,
    )
    run_p.add_argument("--header-timeout", type=float, default=None)
    run_p.add_argument("--request-timeout", type=float, default=None)
    run_p.add_argument("--graceful-timeout", type=float, default=None)
    run_p.add_argument("--max-header-size", type=int, default=None)
    run_p.add_argument("--backlog", type=int, default=None)
    run_p.add_argument(
        "--reuse-port",
        dest="reuse_port",
        action="store_true",
        default=None,
        help="set SO_REUSEPORT instead of sharing one listening socket",
    )
    run_p.add_argument(
        "--heartbeat-interval",
        dest="heartbeat_interval",
        type=float,
        default=None,
        help="seconds between worker heartbeats",
    )
    run_p.add_argument(
        "--boot-timeout",
        dest="boot_timeout",
        type=float,
        default=None,
        help="seconds a worker may take to become ready",
    )
    run_p.add_argument(
        "--drain-grace",
        dest="drain_grace",
        type=float,
        default=None,
        help="seconds to wait for a draining worker before SIGKILL",
    )
    run_p.add_argument("--no-lifespan", dest="lifespan", action="store_false", default=None)
    run_p.add_argument(
        "--no-websocket",
        dest="websocket",
        action="store_false",
        default=None,
        help="refuse WebSocket handshakes with 400 (e.g. a proxy terminates them)",
    )
    run_p.add_argument("--no-access-log", dest="access_log", action="store_false", default=None)
    run_p.add_argument(
        "--no-access-log-thread",
        dest="access_log_thread",
        action="store_false",
        default=None,
        help="write access records synchronously on the worker's event loop",
    )
    tls = run_p.add_argument_group("TLS")
    tls.add_argument(
        "--tls-certfile", dest="tls_certfile", default=None, help="server certificate (PEM)"
    )
    tls.add_argument(
        "--tls-keyfile", dest="tls_keyfile", default=None, help="private key (PEM)"
    )
    tls.add_argument(
        "--tls-client-ca",
        dest="tls_client_ca",
        default=None,
        help="CA bundle used to verify client certificates",
    )
    tls.add_argument(
        "--tls-client-auth",
        dest="tls_client_auth",
        choices=("none", "optional", "required"),
        default=None,
        help="require a client certificate (mutual TLS)",
    )
    tls.add_argument(
        "--tls-min-version",
        dest="tls_min_version",
        choices=("TLSv1.2", "TLSv1.3"),
        default=None,
    )
    run_p.add_argument(
        "--access-log-file",
        dest="access_log_file",
        default=None,
        help="write access records here instead of stderr (created if missing)",
    )
    run_p.add_argument(
        "--access-log-max-bytes",
        dest="access_log_max_bytes",
        type=int,
        default=None,
        help="rotate the access log once it grows past this size (0 = never)",
    )
    run_p.add_argument(
        "--access-log-backups",
        dest="access_log_backups",
        type=int,
        default=None,
        help="how many rotated access log files to keep",
    )
    run_p.add_argument(
        "--metrics-bind",
        dest="metrics_bind",
        default=None,
        help="host:port for /metrics, /healthz, /readyz (default 127.0.0.1:9100; 'off' to disable)",
    )
    run_p.add_argument(
        "--no-metrics",
        dest="metrics_enabled",
        action="store_false",
        default=None,
        help="do not serve the internal endpoints at all",
    )
    run_p.add_argument(
        "--enable-debug-endpoints",
        dest="enable_debug_endpoints",
        action="store_true",
        default=None,
        help="also serve /debug/state on the internal endpoint",
    )
    run_p.add_argument(
        "--access-log-sample-rate",
        dest="access_log_sample_rate",
        type=float,
        default=None,
        help="fraction of successful requests to log (errors are always logged)",
    )
    return parser


def _init_config(path: Path, *, force: bool) -> int:
    try:
        template = files("keel.config").joinpath("example.toml").read_bytes()
    except OSError as exc:
        print(f"keel: error: cannot read packaged example.toml: {exc}", file=sys.stderr)
        return int(ExitCode.CONFIG)
    try:
        with path.open("wb" if force else "xb") as output:
            output.write(template)
    except FileExistsError:
        print(f"keel: error: {path} already exists (use --force to overwrite)", file=sys.stderr)
        return int(ExitCode.CONFIG)
    except OSError as exc:
        print(f"keel: error: cannot create {path}: {exc}", file=sys.stderr)
        return int(ExitCode.CONFIG)
    print(f"Wrote {path}")
    return int(ExitCode.OK)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init":
        return _init_config(args.path, force=args.force)

    if args.command != "run":
        parser.print_help()
        return int(ExitCode.CONFIG)

    options = vars(args).copy()
    app = options.pop("app")
    options.pop("command", None)

    try:
        # ``supervise`` is consumed by run() itself; everything else is a config
        # override. The CLI defaults it to True so that even --workers 1 keeps
        # the signal handling and config watching the master provides.
        return run(app, **{k: v for k, v in options.items() if v is not None})
    except KeelError as exc:
        print(f"keel: error: {exc}", file=sys.stderr)
        return int(exc.exit_code)
    except KeyboardInterrupt:  # pragma: no cover - interactive
        return 130


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
