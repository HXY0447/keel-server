"""End-to-end supervision with real processes.

These are the tests that would have caught the Windows IOCP problem: unit tests
with a fake spawner prove the decision logic, but only a real multi-process run
proves that two workers can actually accept on one listening socket.

Each test redirects the master's output to a file instead of a pipe. A pipe
would need a reader thread, and a full pipe buffer would block the server and
turn the test into a timeout.
"""

from __future__ import annotations

import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import ExitStack
from pathlib import Path

from keel._platform import process_alive

ROOT = Path(__file__).resolve().parent.parent
APP = "examples.hello_asgi:app"
SPAWN_RE = re.compile(r"spawned worker (\d+) \(pid=(\d+)\)")
READY_RE = re.compile(r"worker (\d+) ready \(pid=(\d+)")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_until(predicate, timeout: float = 30.0, interval: float = 0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def _hard_kill(pid: int) -> None:
    """SIGKILL / TerminateProcess, whichever this platform calls it."""
    try:
        if sys.platform == "win32":
            subprocess.run(
                ["taskkill", "/F", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        else:
            os.kill(pid, signal.SIGKILL)
    except OSError:  # pragma: no cover - already gone
        pass


class SupervisedServer:
    def __init__(
        self,
        workers: int = 2,
        new_process_group: bool = False,
        config: "Path | None" = None,
        metrics_bind: str | None = "127.0.0.1:0",
        **options,
    ) -> None:
        self.port = free_port()
        self.log_path = Path(tempfile.mkstemp(prefix="keel-super-", suffix=".log")[1])
        self._log = open(self.log_path, "wb")
        args = [sys.executable, "-m", "keel", "run"]
        if config is not None:
            # With a config file the app and the numbers come from there; the
            # CLI keeps the run-specific bits (port, metrics stub).
            args.extend(["--config", str(config)])
            args.extend(["--port", str(self.port)])
            args.extend(["--log-level", "info"])
        else:
            args.extend(
                [
                    APP,
                    "--port",
                    str(self.port),
                    "--workers",
                    str(workers),
                    "--log-level",
                    "info",
                ]
            )
        if metrics_bind is not None:
            args.extend(["--metrics-bind", metrics_bind])
        for key, value in options.items():
            args.extend([f"--{key.replace('_', '-')}", str(value)])
        kwargs = {}
        if new_process_group:
            # Needed to address CTRL_BREAK at this process only.
            kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        self.proc = subprocess.Popen(
            args,
            cwd=str(ROOT),
            stdout=self._log,
            stderr=subprocess.STDOUT,
            **kwargs,
        )
        self.workers = workers
        self.config_path = Path(config) if config is not None else None

    # ---- observation ---------------------------------------------------
    def log(self) -> str:
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:  # pragma: no cover - file being written
            return ""

    def wait_ready(self, timeout: float = 40.0) -> bool:
        return bool(wait_until(lambda: self.log().count("ready (pid=") >= self.workers, timeout))

    def worker_pids(self) -> dict[int, int]:
        return {int(wid): int(pid) for wid, pid in SPAWN_RE.findall(self.log())}

    def alive_worker_pids(self) -> list[int]:
        return [pid for pid in self.worker_pids().values() if process_alive(pid)]

    # ---- client --------------------------------------------------------
    def get(self, path: str = "/hello", timeout: float = 10.0) -> bytes:
        with socket.create_connection(("127.0.0.1", self.port), timeout=timeout) as sock:
            sock.sendall(
                f"GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n".encode()
            )
            chunks = []
            while True:
                data = sock.recv(65536)
                if not data:
                    break
                chunks.append(data)
            return b"".join(chunks)

    def wait_http(self, timeout: float = 40.0) -> bool:
        def probe():
            try:
                return self.get(timeout=1.0).startswith(b"HTTP/1.1 200")
            except OSError:
                return False

        return bool(wait_until(probe, timeout))

    # ---- teardown ------------------------------------------------------
    def kill_worker(self, pid: int) -> None:
        _hard_kill(pid)

    # ---- internal endpoint ---------------------------------------------
    def metrics_port(self, timeout: float = 10.0) -> int:
        def find():
            match = re.search(r"internal endpoint listening on [\d.]+:(\d+)", self.log())
            return int(match.group(1)) if match else None

        port = wait_until(find, timeout)
        if port is None:
            raise AssertionError(f"no metrics endpoint in:\n{self.log()}")
        return port

    def stop(self) -> int:
        if self.proc.poll() is None:
            self.proc.terminate()
        try:
            code = self.proc.wait(timeout=20)
        except subprocess.TimeoutExpired:  # pragma: no cover
            self.proc.kill()
            code = self.proc.wait(timeout=10)
        # Make sure no worker outlives the test.
        for pid in self.alive_worker_pids():
            _hard_kill(pid)
        self._log.close()
        return code

    def cleanup(self) -> None:
        self.stop()
        try:
            self.log_path.unlink()
        except OSError:  # pragma: no cover
            pass


def scrape(port: int, path: str = "/metrics", timeout: float = 10.0) -> tuple[int, str]:
    """GET one internal endpoint, return (status, body)."""
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.sendall(f"GET {path} HTTP/1.1\r\nHost: t\r\n\r\n".encode())
        chunks = []
        while True:
            data = sock.recv(65536)
            if not data:
                break
            chunks.append(data)
    raw = b"".join(chunks).decode("utf-8", "replace")
    head, _, body = raw.partition("\r\n\r\n")
    status = int(head.split(" ")[1]) if head else 0
    return status, body


def sum_series(text: str, name: str) -> float:
    """Sum every sample of ``name`` in Prometheus text exposition."""
    total = 0.0
    for line in text.splitlines():
        if line.startswith("#") or not line.startswith(name):
            continue
        rest = line[len(name) :]
        if rest and rest[0] not in "{ ":
            continue
        try:
            total += float(rest.split()[-1])
        except (IndexError, ValueError):
            continue
    return total


class ReloadTests(unittest.TestCase):
    def test_monitoring_settings_reload_without_worker_replacement(self):
        # Four edits in quick succession would trigger the default storm guard.
        path = self.make_config(metrics_bind="127.0.0.1:0", reload_throttle_max=6)
        server = SupervisedServer(config=path, metrics_bind=None)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        before = server.worker_pids()
        port = server.metrics_port()
        self.assertEqual(scrape(port, "/debug/state")[0], 404)
        def update(**kwargs):
            self.write_config(path, reload_throttle_max=6, **kwargs)

        update(metrics_bind="127.0.0.1:0", enable_debug_endpoints=True)
        self.assertTrue(wait_until(lambda: "configuration applied" in server.log(), 5), server.log())
        self.assertEqual(scrape(port, "/debug/state")[0], 200)
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen()
            update(metrics_bind=f"127.0.0.1:{occupied.getsockname()[1]}")
            self.assertTrue(wait_until(lambda: "reload rejected" in server.log(), 5), server.log())
            self.assertEqual(scrape(port, "/debug/state")[0], 200)
            self.assertEqual(sum_series(scrape(port)[1], "keel_config_reload_failed_total"), 1)
        new = free_port()
        update(metrics_bind=f"127.0.0.1:{new}")
        self.assertTrue(wait_until(lambda: server.log().count("configuration applied") >= 2, 5))
        self.assertEqual(scrape(new, "/debug/state")[0], 404)
        self.assertEqual(scrape(new, "/readyz")[0], 200)
        with self.assertRaises(OSError):
            scrape(port, timeout=0.5)
        update(metrics_enabled=False, metrics_bind=f"127.0.0.1:{new}")
        self.assertTrue(wait_until(lambda: server.log().count("configuration applied") >= 3, 5))
        with self.assertRaises(OSError):
            scrape(new, timeout=0.5)
        self.assertTrue(server.wait_http(), server.log())
        self.assertEqual(server.worker_pids(), before)

    def test_sampled_access_log_and_worker_metrics_agree(self):
        with tempfile.TemporaryDirectory() as folder:
            log_path = Path(folder) / "access.log"
            path = Path(folder) / "server.toml"
            path.write_text(
                f"workers = 2\naccess_log = true\naccess_log_file = '{log_path.as_posix()}'\n"
                'access_log_sample_rate = 0.0\n[[apps]]\nname = "api"\n'
                f'module = "{APP}"\nmount = "/api"\n', encoding="utf-8",
            )
            server = SupervisedServer(config=path)
            try:
                self.assertTrue(server.wait_ready(), server.log())
                for i in range(12):
                    self.assertTrue(server.get("/api").startswith(b"HTTP/1.1 200"))
                    self.assertTrue(server.get(f"/missing/{i}").startswith(b"HTTP/1.1 404"))
                status, metrics = scrape(server.metrics_port())
                self.assertEqual(status, 200)
                self.assertEqual(sum_series(metrics, "keel_requests_total"), 24)
                self.assertEqual(sum_series(metrics, "keel_request_duration_seconds_count"), 24)
                self.assertIn("keel_metrics_partial 0", metrics)
                self.assertTrue(wait_until(
                    lambda: len(log_path.read_bytes().splitlines()) >= 12, 5
                ))
                records = [json.loads(line) for line in log_path.read_bytes().splitlines()]
                self.assertEqual(sorted(r["status"] for r in records), [404] * 12)
                self.assertEqual({r["path"] for r in records}, {f"/missing/{i}" for i in range(12)})
            finally:
                server.cleanup()

    """M4 acceptance: config reload under traffic, and bad config rollback."""

    def make_config(self, **overrides) -> Path:
        path = Path(tempfile.mkstemp(prefix="keel-reload-", suffix=".toml")[1])
        def drop() -> None:
            try:
                path.unlink(missing_ok=True)
            except OSError:  # Windows: a child may still hold the file briefly
                pass

        self.addCleanup(drop)
        self.write_config(path, **overrides)
        return path

    def write_config(self, path: Path, **overrides) -> None:
        settings = {
            "workers": 2,
            "log_level": "info",
            "request_timeout": 10.0,
            "reload_interval": 0.2,
            "reload_debounce": 0.05,
            "graceful_timeout": 10.0,
            "drain_grace": 10.0,
        }
        settings.update(overrides)
        body = "\n".join(f"{k} = {json.dumps(v)}" for k, v in settings.items())
        path.write_text(f"{body}\n\n[[apps]]\nname = \"web\"\nmodule = \"{APP}\"\n", encoding="utf-8")

    def start(self, **overrides) -> SupervisedServer:
        path = self.make_config(**overrides)
        server = SupervisedServer(config=path, workers=overrides.get("workers", 2))
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())
        return server

    def test_config_file_change_is_picked_up_without_dropping_a_request(self):
        server = self.start()
        port = server.metrics_port()
        before_pids = sorted(server.alive_worker_pids())

        stop = threading.Event()
        failures: list[bytes] = []
        served = [0]

        def hammer() -> None:
            while not stop.is_set():
                try:
                    response = server.get(path="/hello", timeout=5.0)
                except OSError as exc:
                    failures.append(f"<{type(exc).__name__}: {exc}>".encode())
                    continue
                served[0] += 1
                if not response.startswith(b"HTTP/1.1 200"):
                    failures.append(response.split(b"\r\n")[0])

        threads = [threading.Thread(target=hammer, daemon=True) for _ in range(3)]
        for thread in threads:
            thread.start()
        try:
            # A HOT-W change and a capacity change in one edit.
            self.write_config(server.config_path, workers=3, log_level="debug")
            reloaded = wait_until(
                lambda: "configuration reloaded (v2" in server.log(), timeout=60.0
            )
            self.assertTrue(reloaded, server.log())
        finally:
            stop.set()
            for thread in threads:
                thread.join(10)

        self.assertEqual(failures, [], f"{len(failures)} request(s) failed during reload")
        self.assertGreater(served[0], 100, "the hammer did not actually send traffic")

        after_pids = sorted(server.alive_worker_pids())
        self.assertEqual(len(after_pids), 3, server.log())
        self.assertNotEqual(before_pids, after_pids, "workers were not replaced")

        status, body = scrape(port)
        self.assertEqual(status, 200)
        self.assertEqual(sum_series(body, "keel_config_version"), 2.0, body)
        # Exactly the two old workers retired: a HOT-W ack must never make the
        # rollout believe an old worker is new (that bug reported "reloaded"
        # with zero replacements).
        self.assertEqual(sum_series(body, "keel_workers_replaced_total"), 2.0, body)

    def test_four_workers_can_be_replaced_and_then_shrunk(self):
        server = self.start(workers=4, min_healthy_ratio=1.0)
        for version, workers in ((2, 4), (3, 2), (4, 1)):
            self.write_config(server.config_path, workers=workers, min_healthy_ratio=1.0, threads=3)
            message = f"configuration reloaded (v{version}, {workers} worker"
            self.assertTrue(wait_until(lambda: message in server.log(), 30), server.log())
            self.assertTrue(server.get().startswith(b"HTTP/1.1 200"))
        self.assertEqual(len(server.alive_worker_pids()), 1)

    def test_bad_config_keeps_the_old_one(self):
        server = self.start()
        port = server.metrics_port()
        pids_before = sorted(server.alive_worker_pids())

        server.config_path.write_text("this is not toml [[[\n", encoding="utf-8")
        failed = wait_until(
            lambda: 'reason="parse"' in scrape(port)[1], timeout=30.0
        )
        self.assertTrue(failed, server.log())
        self.assertIn("keeping v1", server.log())

        # Still serving, with the same workers.
        self.assertTrue(server.get().startswith(b"HTTP/1.1 200"))
        self.assertEqual(sorted(server.alive_worker_pids()), pids_before)
        status, body = scrape(port)
        self.assertEqual(sum_series(body, "keel_config_version"), 1.0)

    def test_immutable_change_is_rejected(self):
        server = self.start()
        port = server.metrics_port()
        pids_before = sorted(server.alive_worker_pids())

        # ``host`` is immutable and is not overridden by the CLI, so the change
        # reaches the classifier instead of being masked by a flag.
        self.write_config(server.config_path, host="0.0.0.0")
        rejected = wait_until(
            lambda: 'reason="immutable"' in scrape(port)[1], timeout=30.0
        )
        self.assertTrue(rejected, server.log())
        self.assertIn("cannot change without restarting the master", server.log())
        self.assertTrue(server.get().startswith(b"HTTP/1.1 200"))
        self.assertEqual(sorted(server.alive_worker_pids()), pids_before)

    def test_hot_w_change_does_not_replace_workers(self):
        server = self.start()
        pids_before = sorted(server.alive_worker_pids())

        self.write_config(server.config_path, request_timeout=7.0)
        waited = wait_until(
            lambda: "configuration applied (v2" in server.log(), timeout=60.0
        )
        self.assertTrue(waited, server.log())
        self.assertEqual(
            sorted(server.alive_worker_pids()),
            pids_before,
            "a HOT-W change must not replace workers",
        )
        self.assertEqual(
            server.log().count("configuration applied in place"), 2, server.log()
        )


class SupervisedTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = SupervisedServer(workers=2)
        self.addCleanup(self.server.cleanup)

    def test_two_workers_accept_on_one_socket(self):
        """Both workers must report ready and both must be able to accept.

        On Windows this is the regression test for the proactor/IOCP conflict:
        the second worker used to report READY while its accept loop was dead,
        which is worse than failing to start.
        """
        self.assertTrue(self.server.wait_ready(), self.server.log())
        self.assertTrue(self.server.wait_http(), self.server.log())

        statuses = [self.server.get().split(b"\r\n", 1)[0] for _ in range(8)]
        self.assertEqual(statuses, [b"HTTP/1.1 200 OK"] * 8)

    def test_a_websocket_session_runs_inside_a_worker(self):
        """An upgrade must work in the real deployment shape, not just in tests.

        The worker is a separate process accepting on a socket the master bound,
        so this covers the parts the in-process tests cannot: the handshake goes
        through a forked/ spawned worker, and the session ends up in the access
        log the worker writes.
        """
        import asyncio

        from tests.wsclient import WSClient

        server = self.server
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())

        async def scenario():
            client = await WSClient.connect(server.port, path="/ws")
            try:
                await client.send_text("over the wire")
                echoed = await client.recv()
                await client.send_close(1000)
                closed = await client.recv()
                return echoed, closed
            finally:
                client.abort()

        echoed, closed = asyncio.run(scenario())
        self.assertEqual(echoed, ("text", "over the wire"))
        self.assertEqual(closed, ("close", (1000, "")))

        self.assertTrue(
            wait_until(lambda: '"status":101' in server.log(), timeout=10.0),
            server.log(),
        )
        self.assertEqual(len(self.server.worker_pids()), 2)

    def test_killed_worker_is_replaced(self):
        self.assertTrue(self.server.wait_ready(), self.server.log())
        before = self.server.worker_pids()
        victim = before[1]
        self.server.kill_worker(victim)

        replaced = wait_until(
            lambda: victim not in self.server.alive_worker_pids()
            and len(self.server.worker_pids()) >= 3,
            timeout=40.0,
        )
        self.assertTrue(replaced, self.server.log())
        self.assertTrue(self.server.wait_http(), self.server.log())
        self.assertTrue(self.server.get().startswith(b"HTTP/1.1 200"))

    def test_workers_exit_when_the_master_dies(self):
        """Orphan protection: the control channel closing is the signal."""
        self.assertTrue(self.server.wait_ready(), self.server.log())
        pids = list(self.server.worker_pids().values())
        self.assertTrue(all(process_alive(pid) for pid in pids))

        self.server.proc.kill()  # SIGKILL / TerminateProcess
        self.server.proc.wait(timeout=10)

        gone = wait_until(
            lambda: not any(process_alive(pid) for pid in pids),
            timeout=20.0,
        )
        self.assertTrue(gone, f"workers still alive: {pids}\n{self.server.log()}")

    def test_metrics_are_aggregated_and_survive_a_worker_restart(self):
        """M3 acceptance: scraped counters must never go backwards."""
        self.assertTrue(self.server.wait_ready(), self.server.log())
        self.assertTrue(self.server.wait_http(), self.server.log())
        port = self.server.metrics_port()

        status, body = scrape(port, "/healthz")
        self.assertEqual(status, 200)
        self.assertIn('"status":"ok"', body)

        status, body = scrape(port, "/readyz")
        self.assertEqual(status, 200)
        self.assertIn('"status":"ready"', body)

        for _ in range(8):
            self.assertTrue(self.server.get().startswith(b"HTTP/1.1 200"))
        status, first = scrape(port)
        self.assertEqual(status, 200)
        self.assertIn("# TYPE keel_requests_total counter", first)
        before = sum_series(first, "keel_requests_total")
        self.assertGreaterEqual(before, 8.0, first)

        # Kill a worker and let its replacement take over.
        victim = self.server.worker_pids()[1]
        self.server.kill_worker(victim)
        replaced = wait_until(
            lambda: victim not in self.server.alive_worker_pids()
            and len(self.server.worker_pids()) >= 3,
            timeout=40.0,
        )
        self.assertTrue(replaced, self.server.log())

        for _ in range(8):
            self.server.get()
        status, second = scrape(port)
        self.assertEqual(status, 200)
        after = sum_series(second, "keel_requests_total")
        self.assertGreaterEqual(
            after,
            before,
            f"counter dropped across a worker restart ({before} -> {after})\n{second}",
        )
        self.assertGreater(after, before, "requests after the restart were not counted")


@unittest.skipUnless(hasattr(os, "fork"), "POSIX signals only")
class PosixShutdownTests(unittest.TestCase):
    def test_sigterm_drains_and_exits_clean(self):
        server = SupervisedServer(workers=2, graceful_timeout=5)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())
        pids = list(server.worker_pids().values())

        server.proc.send_signal(signal.SIGTERM)
        code = server.proc.wait(timeout=30)

        self.assertEqual(code, 0, server.log())
        self.assertEqual(server.log().count("master stopped"), 1)
        self.assertEqual(server.log().count("drained in"), 2, server.log())
        self.assertTrue(
            wait_until(lambda: not any(process_alive(p) for p in pids), timeout=15),
            f"workers survived shutdown: {pids}",
        )


@unittest.skipUnless(sys.platform == "win32", "CTRL_BREAK is Windows-only")
class WindowsShutdownTests(unittest.TestCase):
    def test_ctrl_break_drains_and_exits_clean(self):
        """Windows has no SIGTERM; CTRL_BREAK is the interactive stop signal."""
        server = SupervisedServer(
            workers=2, new_process_group=True, graceful_timeout=5
        )
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())

        server.proc.send_signal(signal.CTRL_BREAK_EVENT)
        code = server.proc.wait(timeout=40)
        text = server.log()

        self.assertEqual(code, 0, text)
        # Workers ignore console events on purpose, so this also proves the
        # control-channel DRAIN path works cross-process.
        self.assertEqual(text.count("drain requested"), 2, text)
        self.assertIn("master stopped", text)
        self.assertNotIn("forcing", text)
        self.assertNotIn("still draining", text)

    def test_single_worker_ctrl_break_drains(self):
        """``--workers 1`` is supervised too, so one worker drains normally.

        Before that, this process had no supervisor: CTRL_BREAK was an immediate
        ``ExitProcess`` (``0xC000013A``) with no drain and no shutdown hooks.
        """
        server = SupervisedServer(
            workers=1, new_process_group=True, graceful_timeout=5
        )
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())

        server.proc.send_signal(signal.CTRL_BREAK_EVENT)
        code = server.proc.wait(timeout=40)
        text = server.log()

        self.assertEqual(code, 0, text)
        self.assertEqual(text.count("drain requested"), 1, text)
        self.assertIn("master stopped", text)
        self.assertNotIn("forcing", text)





class SingleWorkerSupervisionTests(unittest.TestCase):
    """`--workers 1` must still run under the master.

    Without it there is no signal handling and no config watcher at all: a
    SIGHUP used to terminate the process, and editing the config did nothing.
    """

    def start_without_workers(self) -> SupervisedServer:
        server = SupervisedServer(workers=1)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())
        return server

    def test_one_worker_runs_under_a_master(self):
        server = self.start_without_workers()
        log = server.log()
        self.assertIn("master started", log)
        self.assertIn("workers=1", log)
        self.assertEqual(len(server.alive_worker_pids()), 1, log)

    @unittest.skipUnless(sys.platform == "win32", "Windows select() limit")
    def test_one_worker_serves_more_than_512_open_sockets(self):
        # This client connects sequentially. Do not expire early connections
        # while it is still opening the remaining sockets on a busy host.
        server = SupervisedServer(workers=1, header_timeout=30)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        before = server.worker_pids()
        with ExitStack() as stack:
            clients = [
                stack.enter_context(
                    socket.create_connection(("127.0.0.1", server.port), timeout=5)
                )
                for _ in range(600)
            ]
            # Hold all sockets open while the worker responds on each one.
            # The old selector crashed even if most connections were idle.
            for client in reversed(clients):
                client.sendall(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            for client in clients:
                with client.makefile("rb") as response:
                    self.assertEqual(response.readline(), b"HTTP/1.1 200 OK\r\n")
        self.assertEqual(server.worker_pids(), before, server.log())

    def test_the_master_replaces_the_only_worker(self):
        server = self.start_without_workers()
        before = server.alive_worker_pids()
        self.assertEqual(len(before), 1)

        server.kill_worker(before[0])
        replaced = wait_until(
            lambda: len(server.alive_worker_pids()) == 1
            and server.alive_worker_pids() != before,
            timeout=40.0,
        )
        self.assertTrue(replaced, server.log())
        self.assertTrue(server.wait_http(timeout=20.0), server.log())
        self.assertIn("respawning", server.log())

    def test_config_watching_works_with_one_worker(self):
        """The watcher lives in the master, which `--workers 1` used to skip."""
        path = Path(tempfile.mkstemp(prefix="keel-one-", suffix=".toml")[1])

        def drop() -> None:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass

        self.addCleanup(drop)
        # ``log_level`` would be masked by the CLI's --log-level override, so the
        # change has to be a knob the flags do not set.
        path.write_text(
            "workers = 1\nrequest_timeout = 10.0\nreload_interval = 0.2\n"
            "reload_debounce = 0.05\n"
            f"[[apps]]\nname = \"web\"\nmodule = \"{APP}\"\n",
            encoding="utf-8",
        )
        server = SupervisedServer(config=path, workers=1)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())

        path.write_text(
            "workers = 1\nrequest_timeout = 7.0\nreload_interval = 0.2\n"
            "reload_debounce = 0.05\n"
            f"[[apps]]\nname = \"web\"\nmodule = \"{APP}\"\n",
            encoding="utf-8",
        )
        reloaded = wait_until(
            lambda: "configuration applied" in server.log(), timeout=60.0
        )
        self.assertTrue(reloaded, server.log())
        self.assertTrue(server.get().startswith(b"HTTP/1.1 200"))


    def test_watching_a_code_directory_replaces_the_worker(self):
        """A .py edit has no representation in the config, so it needs processes.

        ``reload_dirs`` used to trigger a reload whose diff was empty by
        definition: the master logged "configuration is unchanged", left the old
        worker running and the edit never took effect.
        """
        path = Path(tempfile.mkstemp(prefix="keel-code-", suffix=".toml")[1])
        code = Path(tempfile.mkdtemp(prefix="keel-src-"))
        module = code / "handlers.py"
        module.write_text("VERSION = 1\n", encoding="utf-8")

        def drop() -> None:
            for target in (path, module):
                try:
                    target.unlink(missing_ok=True)
                except OSError:
                    pass
            try:
                code.rmdir()
            except OSError:
                pass

        self.addCleanup(drop)
        path.write_text(
            "workers = 1\nreload_interval = 0.2\nreload_debounce = 0.05\n"
            # json.dumps produces a valid TOML basic string, backslashes included.
            f"reload_dirs = [{json.dumps(str(code))}]\n"
            f"[[apps]]\nname = \"web\"\nmodule = \"{APP}\"\n",
            encoding="utf-8",
        )
        server = SupervisedServer(config=path, workers=1)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())
        before = server.alive_worker_pids()

        module.write_text("VERSION = 2\n", encoding="utf-8")
        stamp = time.time() + 1
        os.utime(module, (stamp, stamp))

        replaced = wait_until(
            lambda: len(server.alive_worker_pids()) == 1
            and server.alive_worker_pids() != before,
            timeout=60.0,
        )
        self.assertTrue(replaced, server.log())
        log = server.log()
        self.assertIn("watched code changed", log)
        self.assertNotIn("configuration is unchanged", log)
        self.assertTrue(server.get().startswith(b"HTTP/1.1 200"), log)


@unittest.skipUnless(hasattr(signal, "SIGHUP"), "SIGHUP does not exist on Windows")
class SighupTests(unittest.TestCase):
    def test_sighup_reloads_instead_of_killing_the_server(self):
        """The reported bug: SIGHUP used to terminate a single-worker server."""
        server = SupervisedServer(workers=1)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertTrue(server.wait_http(), server.log())

        os.kill(server.proc.pid, signal.SIGHUP)
        self.assertTrue(
            wait_until(lambda: "reload" in server.log(), timeout=30.0), server.log()
        )
        deadline = time.time() + 20
        while time.time() < deadline and server.proc.poll() is not None:
            break
        self.assertIsNone(server.proc.poll(), "the server exited on SIGHUP")
        self.assertTrue(server.get().startswith(b"HTTP/1.1 200"))


class AccessLogFileTests(unittest.TestCase):
    """`--access-log-file` under a real master: the file, not the console."""

    @unittest.skipUnless(hasattr(signal, "SIGUSR1"), "POSIX signal")
    def test_reopen_log_preserves_metrics_and_drain(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "access.log"
            server = SupervisedServer(workers=2, access_log_file=str(path))
            try:
                self.assertTrue(server.wait_ready(), server.log())
                self.assertTrue(server.get("/before").startswith(b"HTTP/1.1 200"))
                self.assertTrue(wait_until(lambda: path.stat().st_size > 0, 5))
                path.rename(path.with_suffix(".old"))
                server.proc.send_signal(signal.SIGUSR1)
                self.assertTrue(wait_until(
                    lambda: server.log().count("access log reopened") == 2, 5
                ), server.log())
                self.assertTrue(server.get("/after").startswith(b"HTTP/1.1 200"))
                self.assertTrue(wait_until(lambda: b"/after" in path.read_bytes(), 5))
                status, text = scrape(server.metrics_port())
                self.assertEqual(status, 200)
                self.assertEqual(sum_series(text, "keel_requests_total"), 2)
                server.proc.terminate()
                self.assertEqual(server.proc.wait(timeout=10), 0, server.log())
                self.assertEqual(server.log().count("drain requested"), 2)
            finally:
                server.cleanup()

    def test_records_are_written_to_the_file_and_not_to_stderr(self):
        directory = Path(tempfile.mkdtemp(prefix="keel-alog-"))
        path = directory / "access.log"

        def drop() -> None:
            for child in sorted(directory.rglob("*"), reverse=True):
                try:
                    child.unlink()
                except OSError:
                    pass
            try:
                directory.rmdir()
            except OSError:
                pass

        self.addCleanup(drop)
        server = SupervisedServer(workers=2, access_log_file=str(path))
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        self.assertEqual(server.get().split(b"\r\n")[0], b"HTTP/1.1 200 OK")

        def logged():
            if not path.exists():
                return False
            return "\"path\": \"/hello\"" in path.read_text(encoding="utf-8") or (
                "\"path\":\"/hello\"" in path.read_text(encoding="utf-8")
            )

        self.assertTrue(wait_until(logged, timeout=20.0), server.log())
        text = path.read_text(encoding="utf-8")
        entry = json.loads([line for line in text.splitlines() if line][0])
        self.assertEqual(entry["path"], "/hello")
        self.assertEqual(entry["status"], 200)
        self.assertIn("worker", entry)

        # The console log must not carry the access records any more.
        self.assertNotIn('"logger":"keel.access"', server.log())


class TlsReloadTests(unittest.TestCase):
    """A renewed certificate must reach the workers without a restart.

    This is the operational path: certbot drops new files, the config is edited
    (or the same paths are re-read), SIGHUP - and the *next* handshake presents
    the new chain while established connections keep theirs.
    """

    def write_config(self, path: Path, cert: str, key: str) -> None:
        path.write_text(
            "workers = 2\n"
            "reload_interval = 0.2\n"
            "reload_debounce = 0.05\n"
            f"tls_certfile = {cert!r}\n"
            f"tls_keyfile = {key!r}\n"
            f"[[apps]]\nname = \"web\"\nmodule = \"{APP}\"\n",
            encoding="utf-8",
        )

    def test_same_path_rotation_reaches_every_worker(self):
        from tests.support import CERT, CERT2, KEY, KEY2, cert_der, peer_cert_der

        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        cert, key = directory / "cert.pem", directory / "key.pem"
        cert.write_bytes(Path(CERT).read_bytes())
        key.write_bytes(Path(KEY).read_bytes())
        config = directory / "keel.toml"
        self.write_config(config, str(cert), str(key))
        server = SupervisedServer(config=config)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())
        before = sorted(server.alive_worker_pids())
        self.assertEqual(peer_cert_der(server.port), cert_der(CERT))
        cert.write_bytes(Path(CERT2).read_bytes())
        key.write_bytes(Path(KEY2).read_bytes())
        self.assertTrue(wait_until(lambda: "configuration applied (v2" in server.log(), 15),
                        server.log())
        for _ in range(6):
            self.assertEqual(peer_cert_der(server.port), cert_der(CERT2))
        self.assertEqual(sorted(server.alive_worker_pids()), before)

    def test_a_new_certificate_is_presented_after_a_reload(self):
        from tests.support import CERT, CERT2, KEY, KEY2, cert_der, peer_cert_der, tls_request

        path = Path(tempfile.mkstemp(prefix="keel-tls-", suffix=".toml")[1])

        def drop() -> None:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass

        self.addCleanup(drop)
        self.write_config(path, CERT, KEY)

        server = SupervisedServer(config=path, workers=2)
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(), server.log())

        port = server.port
        self.assertEqual(peer_cert_der(port), cert_der(CERT))
        self.assertTrue(tls_request(port, "/hello").startswith(b"HTTP/1.1 200"))
        pids_before = sorted(server.alive_worker_pids())

        self.write_config(path, CERT2, KEY2)
        reloaded = wait_until(
            lambda: "configuration applied (v2" in server.log(), timeout=60.0
        )
        self.assertTrue(reloaded, server.log())

        self.assertEqual(
            peer_cert_der(port),
            cert_der(CERT2),
            "the next handshake must present the new certificate",
        )
        self.assertEqual(
            sorted(server.alive_worker_pids()),
            pids_before,
            "a certificate change is HOT-W: no worker may be replaced",
        )
        # Verify the new chain end to end: server2 is issued to other.test, so a
        # hostname-checking client has to ask for that name.
        self.assertTrue(
            tls_request(port, "/hello", host="other.test").startswith(b"HTTP/1.1 200")
        )


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
