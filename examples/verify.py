"""Boot the example apps under keel and check what they answer.

    python examples/verify.py              # all cases
    python examples/verify.py flask        # one case
    python examples/verify.py --keep-log   # keep the server logs on disk

Each case starts a real ``python -m keel run`` master, waits for readiness, runs
its checks over real sockets, then shuts the master down gracefully and confirms
the workers drained. Nothing is mocked; a failure prints the server log tail so
the reason is visible without re-running by hand.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

_MULTIPART_BOUNDARY = "----keelboundary"
_MULTIPART_BODY = (
    f"--{_MULTIPART_BOUNDARY}\r\n"
    'Content-Disposition: form-data; name="name"\r\n\r\n'
    "hello\r\n"
    f"--{_MULTIPART_BOUNDARY}\r\n"
    'Content-Disposition: form-data; name="file"; filename="file.txt"\r\n'
    "Content-Type: text/plain\r\n\r\n"
    "abcd\r\n"
    f"--{_MULTIPART_BOUNDARY}--\r\n"
).encode("latin-1")
_MULTIPART_TYPE = f"multipart/form-data; boundary={_MULTIPART_BOUNDARY}"

_CHUNKS = "".join(f"chunk-{index}\n" for index in range(8)).encode()


def _tls_client():
    """Trust the throwaway test CA, verify the hostname, allow one hop of SNI."""
    context = ssl.create_default_context(cafile=str(ROOT / "tests/certs/ca.crt"))
    # http.client connects to 127.0.0.1, but the certificate is issued to
    # localhost: tell the client which name to verify.
    context.set_alpn_protocols(["http/1.1"])
    return context


def _chunked(payload: bytes) -> bytes:
    """One chunk + terminator: the request itself is chunked, no Content-Length."""
    return b"%x\r\n%s\r\n0\r\n\r\n" % (len(payload), payload)


@dataclass
class Check:
    path: str
    method: str = "GET"
    status: int = 200
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes | None = None
    exact: bytes | None = None
    contains: tuple[bytes, ...] = ()
    json_subset: dict | None = None
    note: str = ""


@dataclass
class Case:
    name: str
    app: str | None
    config: str | None
    workers: int
    parser: str | None
    ready: str
    checks: list[Check]
    #: Event loop backend; None keeps the default (``auto``: uvloop when the
    #: machine has it). An explicit value also proves --loop reaches the
    #: worker processes, which unit tests can only assert with mocks.
    loop: str | None = None
    #: Client context for an HTTPS case; None means plaintext.
    tls: "ssl.SSLContext | None" = None


CASES: list[Case] = [
    Case(
        name="flask",
        app="examples.flask_app:app",
        config=None,
        workers=2,
        parser=None,  # auto -> httptools
        ready="/",
        checks=[
            Check("/", contains=(b"flask on keel",), note="text route"),
            Check(
                "/json?x=1",
                json_subset={"framework": "flask", "path": "/json", "query": {"x": "1"}},
                note="jsonify + query parsing",
            ),
            Check(
                "/echo",
                method="POST",
                body=b"hello body",
                exact=b"hello body",
                note="wsgi.input (content-length)",
            ),
            Check(
                "/echo",
                method="POST",
                headers={"Transfer-Encoding": "chunked"},
                body=_chunked(b"chunked body"),
                exact=b"chunked body",
                note="wsgi.input (chunked request)",
            ),
            Check(
                "/upload",
                method="POST",
                headers={"Content-Type": _MULTIPART_TYPE},
                body=_MULTIPART_BODY,
                json_subset={"field": "hello", "filename": "file.txt", "size": 4},
                note="werkzeug multipart parser",
            ),
            Check("/stream", exact=_CHUNKS, note="generator response (chunked out)"),
            Check(
                "/headers",
                headers={"X-Test": "flask-header"},
                json_subset={"x_test": "flask-header", "script_name": ""},
                note="environ round-trip",
            ),
            Check("/boom", status=500, note="abort(500)"),
        ],
    ),
    Case(
        name="django",
        app="examples.django_project.wsgi:application",
        config=None,
        workers=1,  # single worker still runs under the master
        parser="h11",  # the pure-Python backend
        loop="asyncio",  # and the pure-Python event loop, all the way through
        ready="/",
        checks=[
            Check("/", contains=(b"django on keel",), note="text view"),
            Check(
                "/json?a=1",
                json_subset={"framework": "django", "path": "/json", "query": {"a": "1"}},
                note="JsonResponse + QueryDict",
            ),
            Check(
                "/echo",
                method="POST",
                body=b"django body",
                exact=b"django body",
                note="request.body",
            ),
            Check(
                "/echo-form",
                method="POST",
                headers={"Content-Type": "application/x-www-form-urlencoded"},
                body=b"name=hello%20world",
                json_subset={"field": "hello world", "form": {"name": "hello world"}},
                note="request.POST",
            ),
            Check("/stream", exact=_CHUNKS, note="StreamingHttpResponse"),
            Check(
                "/headers",
                headers={"X-Test": "django-header"},
                json_subset={"x_test": "django-header", "script_name": "", "path_info": "/headers"},
                note="request.META",
            ),
            Check("/forbidden", status=403, note="HttpResponseForbidden"),
        ],
    ),
    Case(
        name="fastapi",
        app="examples.fastapi_app:app",
        config=None,
        workers=3,
        parser=None,
        ready="/",
        checks=[
            Check(
                "/",
                contains=(b"fastapi on keel", b"lifespan_started=True"),
                note="lifespan state through scope['state']",
            ),
            Check(
                "/items/42?q=hi",
                json_subset={"item_id": 42, "q": "hi", "type": "int"},
                note="path param + query coercion",
            ),
            Check(
                "/items",
                method="POST",
                headers={"Content-Type": "application/json"},
                body=b'{"name":"widget","quantity":3}',
                status=201,
                json_subset={"created": {"name": "widget", "quantity": 3}},
                note="pydantic model from receive()",
            ),
            Check("/echo", method="POST", body=b"asgi body", exact=b"asgi body", note="await request.body()"),
            Check("/stream", exact=_CHUNKS, note="StreamingResponse"),
            Check(
                "/headers",
                headers={"X-Test": "fastapi-header"},
                json_subset={"x_test": "fastapi-header", "root_path": ""},
                note="scope round-trip",
            ),
            Check("/boom", status=500, note="HTTPException"),
        ],
    ),
    Case(
        name="https",
        app=None,
        config="examples/https.toml",
        workers=2,
        parser=None,
        ready="/api/items/1",
        tls=_tls_client(),
        checks=[
            Check("/api/items/7", json_subset={"item_id": 7}, note="ASGI over TLS"),
            Check(
                "/api/headers",
                json_subset={"root_path": "/api", "path": "/headers"},
                note="scope is intact under TLS",
            ),
            Check(
                "/legacy/json?x=1",
                json_subset={"framework": "flask", "query": {"x": "1"}},
                note="WSGI over TLS",
            ),
            Check("/", status=404, note="router 404 over TLS"),
        ],
    ),
    Case(
        name="mixed",
        app=None,
        config="examples/frameworks.toml",
        workers=2,
        parser="h11",
        ready="/api/items/1",
        checks=[
            Check(
                "/api/items/7",
                json_subset={"item_id": 7},
                note="ASGI app under a mount",
            ),
            Check(
                "/api/headers",
                headers={"X-Test": "mounted"},
                json_subset={"x_test": "mounted", "root_path": "/api", "path": "/headers"},
                note="root_path is the mount, path is stripped",
            ),
            Check(
                "/legacy/json?x=1",
                json_subset={"framework": "flask", "query": {"x": "1"}},
                note="WSGI app under a mount",
            ),
            Check(
                "/legacy/headers",
                headers={"X-Test": "mounted"},
                json_subset={"x_test": "mounted", "script_name": "/legacy", "path_info": "/headers"},
                note="SCRIPT_NAME is the mount, PATH_INFO is stripped",
            ),
            Check("/", status=404, note="unmatched path is the server's 404"),
            Check("/api/nope", status=404, note="app-level 404 inside the mount"),
        ],
    ),
]


# ---------------------------------------------------------------------------
# http client
# ---------------------------------------------------------------------------
def request(
    port: int, check: Check, timeout: float = 10.0, context=None
) -> tuple[int, bytes, bytes]:
    if context is not None:
        conn = http.client.HTTPSConnection(
            "127.0.0.1", port, timeout=timeout, context=context
        )
    else:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.putrequest(check.method, check.path, skip_host=False, skip_accept_encoding=True)
        for name, value in check.headers.items():
            conn.putheader(name, value)
        body = check.body or b""
        if body and "Transfer-Encoding" not in check.headers and "Content-Length" not in check.headers:
            conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body if body else None)
        response = conn.getresponse()
        return response.status, response.getheaders(), response.read()
    finally:
        conn.close()


def _json_contains(body: bytes, subset: dict) -> str | None:
    """Return a description of the mismatch, or None when the subset matches."""
    try:
        actual = json.loads(body)
    except ValueError as exc:
        return f"body is not JSON ({exc}): {body[:120]!r}"
    return _subset_mismatch(actual, subset, "")


def _subset_mismatch(actual, expected, path: str) -> str | None:
    if isinstance(expected, dict):
        if not isinstance(actual, dict):
            return f"{path or 'body'} is {type(actual).__name__}, expected object"
        for key, value in expected.items():
            if key not in actual:
                return f"missing key {path + '.' if path else ''}{key}"
            problem = _subset_mismatch(actual[key], value, f"{path}.{key}" if path else key)
            if problem:
                return problem
        return None
    if actual != expected:
        return f"{path or 'body'} is {actual!r}, expected {expected!r}"
    return None


# ---------------------------------------------------------------------------
# harness
# ---------------------------------------------------------------------------
class Server:
    def __init__(self, case: Case, port: int, log_dir: Path, keep_log: bool) -> None:
        self.case = case
        self.port = port
        self.log_path = log_dir / f"{case.name}.log"
        self.keep_log = keep_log
        args = [sys.executable, "-m", "keel", "run"]
        if case.config:
            args += ["--config", case.config]
        else:
            args += [case.app]
        args += ["--port", str(port), "--workers", str(case.workers)]
        if case.parser:
            args += ["--parser", case.parser]
        if case.loop:
            args += ["--loop", case.loop]
        if case.tls is not None:
            args += [
                "--tls-certfile",
                "tests/certs/server.crt",
                "--tls-keyfile",
                "tests/certs/server.key",
            ]
        args += ["--metrics-bind", "127.0.0.1:0", "--log-level", "info"]
        self._log_text = ""
        self._log = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            args,
            cwd=str(ROOT),
            stdout=self._log,
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
        )

    def log(self) -> str:
        if self._log_text:
            return self._log_text
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:  # pragma: no cover
            return ""

    def wait_ready(self, timeout: float = 60.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                return False
            try:
                status, _headers, _body = request(
                    self.port, Check(self.case.ready), timeout=1.0,
                    context=self.case.tls,
                )
            except OSError:
                time.sleep(0.05)
                continue
            if status < 500:
                return True
            time.sleep(0.05)
        return False

    def stop(self, timeout: float = 30.0) -> int:
        if self.proc.poll() is None:
            if os.name == "nt":
                try:
                    self.proc.send_signal(signal.CTRL_BREAK_EVENT)
                except (ValueError, OSError):  # pragma: no cover
                    self.proc.terminate()
            else:
                self.proc.send_signal(signal.SIGTERM)
            try:
                code = self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:  # pragma: no cover
                self.proc.kill()
                code = self.proc.wait(timeout=10)
        else:
            code = self.proc.returncode
        self._log.close()
        # Capture the log before deleting it: the caller reports failures from it.
        try:
            self._log_text = self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:  # pragma: no cover
            self._log_text = ""
        if not self.keep_log:
            try:
                self.log_path.unlink()
            except OSError:  # pragma: no cover
                pass
        return code


def free_port(preferred: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind(("127.0.0.1", preferred))
            return preferred
        except OSError:
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]


def run_case(case: Case, keep_log: bool, log_dir: Path) -> list[str]:
    failures: list[str] = []
    port = free_port(8760 + CASES.index(case))
    server = Server(case, port, log_dir, keep_log)
    try:
        if not server.wait_ready():
            failures.append(f"server never became ready on port {port}")
            return failures

        for check in case.checks:
            label = f"{check.method} {check.path}"
            try:
                status, _headers, body = request(port, check, context=case.tls)
            except OSError as exc:
                failures.append(f"{label}: {type(exc).__name__}: {exc}")
                continue

            if status != check.status:
                failures.append(f"{label}: status {status}, expected {check.status} | {body[:120]!r}")
                continue
            if check.exact is not None and body != check.exact:
                failures.append(f"{label}: body {body[:120]!r}, expected {check.exact[:120]!r}")
                continue
            if check.json_subset is not None:
                problem = _json_contains(body, check.json_subset)
                if problem:
                    failures.append(f"{label}: {problem} | {body[:160]!r}")
                    continue
            missing = [needle for needle in check.contains if needle not in body]
            if missing:
                failures.append(f"{label}: body lacks {missing} | {body[:160]!r}")
    finally:
        code = server.stop()

    log = server.log()
    if code != 0:
        failures.append(f"exit code {code} (expected 0); log tail:\n{_tail(log)}")
    elif "master stopped" not in log:
        failures.append(f"master did not log a clean stop; log tail:\n{_tail(log)}")
    elif case.workers > 1 and log.count("drain requested") < case.workers:
        failures.append(f"not every worker drained ({log.count('drain requested')}/{case.workers})")
    if failures and keep_log:
        failures.append(f"server log: {server.log_path}")
    return failures


def _tail(text: str, lines: int = 25) -> str:
    return "\n".join(text.splitlines()[-lines:])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="*", help="only run these cases")
    parser.add_argument("--keep-log", action="store_true", help="keep per-case server logs")
    args = parser.parse_args(argv)

    selected = [case for case in CASES if not args.names or case.name in args.names]
    if not selected:
        print(f"no case matches {args.names}; available: {[c.name for c in CASES]}")
        return 2

    log_dir = Path(tempfile.mkdtemp(prefix="keel-examples-"))
    total_failures = 0
    for case in selected:
        started = time.time()
        failures = run_case(case, args.keep_log, log_dir)
        elapsed = time.time() - started
        detail = " ".join(
            f"{c.method} {c.path}" for c in case.checks
        )
        if failures:
            total_failures += len(failures)
            print(f"FAIL  {case.name:8} ({case.workers} worker(s), {elapsed:.1f}s)")
            for failure in failures:
                for line in failure.splitlines():
                    print(f"        {line}")
        else:
            print(
                f"ok    {case.name:8} {len(case.checks):2d} checks "
                f"({case.workers} worker(s), parser={case.parser or 'auto'}, "
                f"loop={case.loop or 'auto'}, {elapsed:.1f}s)"
            )
            print(f"        {detail}")

    print()
    if total_failures:
        print(f"{total_failures} failure(s)")
        return 1
    print(f"all {len(selected)} example app(s) answered correctly")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
