"""Access log: format, sampling, dropping, and the wiring into a request.

The logger is tested with an explicit stream so nothing writes to the test
process's stderr, and one integration test drives a real request through the
server to prove the request path actually reaches it.
"""

from __future__ import annotations

import asyncio
import io
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

from keel.config.snapshot import Config
from keel.obs.access import AccessLogger, new_request_id
from keel.runtime.server import Server


class LoggerTests(unittest.TestCase):
    def make(self, **kwargs) -> tuple[AccessLogger, io.StringIO]:
        stream = io.StringIO()
        kwargs.setdefault("start", False)
        logger = AccessLogger(stream=stream, **kwargs)
        self.addCleanup(logger.close)
        return logger, stream

    def lines(self, stream: io.StringIO) -> list[dict]:
        return [json.loads(line) for line in stream.getvalue().splitlines() if line]

    def test_record_is_json_lines_with_the_documented_fields(self):
        logger, stream = self.make(worker="w2")
        logger.record(
            method="GET",
            path="/api/users",
            status=200,
            duration=0.0124,
            bytes_sent=842,
            client="1.2.3.4",
        )
        logger.flush()
        (entry,) = self.lines(stream)
        self.assertEqual(entry["method"], "GET")
        self.assertEqual(entry["path"], "/api/users")
        self.assertEqual(entry["status"], 200)
        self.assertEqual(entry["dur_ms"], 12.4)
        self.assertEqual(entry["bytes"], 842)
        self.assertEqual(entry["client"], "1.2.3.4")
        self.assertEqual(entry["worker"], "w2")
        self.assertEqual(entry["logger"], "keel.access")
        self.assertTrue(entry["ts"].endswith("Z"))
        self.assertTrue(entry["request_id"])

    def test_sampling_drops_successes_but_never_errors(self):
        logger, stream = self.make(sample_rate=0.0, rand=lambda: 0.0)
        for _ in range(20):
            logger.record(method="GET", path="/ok", status=200, duration=0.001)
        logger.record(method="GET", path="/boom", status=500, duration=0.001)
        logger.flush()
        entries = self.lines(stream)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["status"], 500)
        self.assertEqual(logger.sampled_out, 20)

    def test_full_queue_drops_and_counts(self):
        logger, stream = self.make(capacity=2, batch=10**6)
        for index in range(5):
            logger.record(method="GET", path=f"/{index}", status=200, duration=0.001)
        self.assertEqual(logger.dropped, 3)
        self.assertEqual(logger.pending, 2)
        logger.flush()
        self.assertEqual(len(self.lines(stream)), 2)

    def test_synchronous_logging_writes_on_the_caller_without_queueing(self):
        writers = []

        class Stream(io.StringIO):
            def write(self, data):
                writers.append(threading.current_thread())
                return super().write(data)

        stream = Stream()
        logger = AccessLogger(stream=stream, threaded=False, sample_rate=0.0)
        self.addCleanup(logger.close)
        self.assertIsNone(logger._thread)
        logger.record(method="GET", path="/ok", status=200, duration=0)
        logger.record(method="GET", path="/error", status=500, duration=0)
        self.assertEqual(writers, [threading.current_thread()])
        self.assertEqual([entry["path"] for entry in self.lines(stream)], ["/error"])
        self.assertEqual(logger.pending, 0)
        self.assertEqual(logger.recorded, 1)
        self.assertEqual(logger.sampled_out, 1)

        logger.close()
        logger.record(method="GET", path="/late", status=500, duration=0)
        self.assertEqual(logger.dropped, 1)
        self.assertEqual(len(writers), 1)

    def test_synchronous_write_failure_counts_the_drop_immediately(self):
        lost = []
        logger, stream = self.make(threaded=False, on_drop=lost.append)
        stream.close()
        logger.record(method="GET", path="/x", status=200, duration=0)
        self.assertEqual(logger.write_errors, 1)
        self.assertEqual(logger.dropped, 1)
        self.assertEqual(lost, [1])

    def test_flusher_thread_writes_in_batches(self):
        stream = io.StringIO()
        logger = AccessLogger(stream=stream, interval=0.02, batch=3)
        try:
            for index in range(6):
                logger.record(method="GET", path=f"/{index}", status=200, duration=0.001)
            deadline = time.time() + 2
            while time.time() < deadline and len(self.lines(stream)) < 6:
                time.sleep(0.01)
            self.assertEqual(len(self.lines(stream)), 6)
        finally:
            logger.close()

    def test_close_flushes_and_stops_the_thread(self):
        stream = io.StringIO()
        logger = AccessLogger(stream=stream, interval=10.0)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.close()
        self.assertEqual(len(self.lines(stream)), 1)
        logger.record(method="GET", path="/after", status=200, duration=0.001)
        self.assertEqual(logger.dropped, 1)

    def test_a_broken_stream_does_not_raise(self):
        class Broken:
            def write(self, _data):
                raise OSError("disk full")

            def flush(self):
                pass

        lost = []
        logger = AccessLogger(stream=Broken(), start=False, on_drop=lost.append)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.record(method="GET", path="/y", status=500, duration=0.001)
        logger.flush()  # must not raise
        self.assertEqual(logger.write_errors, 1)
        self.assertEqual(logger.dropped, 2)
        self.assertEqual(lost, [2])

    def test_request_ids_are_unique_and_time_prefixed(self):
        ids = [new_request_id() for _ in range(100)]
        self.assertEqual(len(set(ids)), 100)
        # Same millisecond, same prefix: that is what makes them sortable.
        self.assertLessEqual(len({i[:11] for i in ids}), 2)

    def test_record_does_not_serialise_on_the_request_path(self):
        """Threaded mode keeps JSON off the caller's thread.

        Regression: ``record()`` used to call ``json.dumps`` (and format the
        ISO-8601 timestamp) before queueing, so every response paid for log
        rendering inside the event loop.
        """
        import keel.obs.access as access_mod

        logger, stream = self.make(batch=10**6)
        calls = []
        original = access_mod.json.dumps

        def counting_dumps(*args, **kwargs):
            calls.append(1)
            return original(*args, **kwargs)

        access_mod.json.dumps = counting_dumps
        try:
            logger.record(method="GET", path="/x", status=200, duration=0.001)
            self.assertEqual(calls, [], "record() must not serialise")
            self.assertEqual(len(logger._queue), 1)
            # ... and the queued item is still a dict, not a formatted line.
            self.assertIsInstance(next(iter(logger._queue)), dict)

            logger.flush()
        finally:
            access_mod.json.dumps = original
        self.assertEqual(len(calls), 1, "flush() must serialise exactly once")
        self.assertEqual(len(self.lines(stream)), 1)

    def test_the_timestamp_is_sampled_at_record_time_not_flush_time(self):
        """A record queued at T must say T, even if it is written minutes later."""
        stamp = [1_700_000_000.0]
        logger, stream = self.make(clock=lambda: stamp[0], batch=10**6)
        logger.record(method="GET", path="/late", status=200, duration=0.001)
        stamp[0] += 600.0  # the flusher runs ten minutes later
        logger.flush()
        (entry,) = self.lines(stream)
        self.assertEqual(entry["ts"], "2023-11-14T22:13:20.000Z")


class WiringTests(unittest.IsolatedAsyncioTestCase):
    async def test_a_request_produces_one_line(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        stream = io.StringIO()
        access = AccessLogger(stream=stream, start=False)
        config = Config(
            host="127.0.0.1", port=0, lifespan=False, metrics_bind="", access_log=True
        )
        server = Server(config, app, access=access)
        await server.start()
        try:
            port = server._server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"GET /hello?token=secret HTTP/1.1\r\nHost: t\r\n"
                b"X-Request-ID: abc-123\r\nConnection: close\r\n\r\n"
            )
            await writer.drain()
            await reader.read()
            writer.close()
        finally:
            await server.shutdown(timeout=5)

        entries = [json.loads(line) for line in stream.getvalue().splitlines() if line]
        self.assertEqual(len(entries), 1)
        entry = entries[0]
        self.assertEqual(entry["path"], "/hello")  # query strings are not logged
        self.assertEqual(entry["status"], 200)
        self.assertEqual(entry["request_id"], "abc-123")
        self.assertEqual(entry["proto"], "HTTP/1.1")
        self.assertNotIn("token", json.dumps(entry))

    async def test_untrusted_request_id_is_replaced(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        stream = io.StringIO()
        access = AccessLogger(stream=stream, start=False)
        config = Config(
            host="127.0.0.1",
            port=0,
            lifespan=False,
            metrics_bind="",
            access_log=True,
            trust_request_id=False,
        )
        server = Server(config, app, access=access)
        await server.start()
        try:
            port = server._server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(
                b"GET / HTTP/1.1\r\nHost: t\r\nX-Request-ID: spoofed\r\nConnection: close\r\n\r\n"
            )
            await writer.drain()
            await reader.read()
            writer.close()
        finally:
            await server.shutdown(timeout=5)

        entry = json.loads(stream.getvalue().splitlines()[0])
        self.assertNotEqual(entry["request_id"], "spoofed")
        self.assertTrue(entry["request_id"])


if __name__ == "__main__":  # pragma: no cover
    unittest.main()


class FileSinkTests(unittest.TestCase):
    """Access records as a file, shared by every worker of a deployment."""

    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp(prefix="keel-access-"))
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        for path in sorted(self.dir.rglob("*"), reverse=True):
            try:
                path.unlink()
            except OSError:
                pass
        try:
            self.dir.rmdir()
        except OSError:
            pass

    def make(self, name="access.log", **kwargs) -> tuple[AccessLogger, Path]:
        path = self.dir / name
        kwargs.setdefault("start", False)
        logger = AccessLogger(path=str(path), **kwargs)
        self.addCleanup(logger.close)
        return logger, path

    def lines(self, path: Path) -> list[dict]:
        if not path.exists():
            return []
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line
        ]

    def test_records_go_to_the_file_and_not_to_stderr(self):
        stream = io.StringIO()
        logger, path = self.make(stream=stream)
        logger.record(method="GET", path="/file", status=200, duration=0.002)
        logger.flush()

        entries = self.lines(path)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["path"], "/file")
        self.assertEqual(stream.getvalue(), "", "a configured file must not also print")

    def test_missing_directories_are_created(self):
        path = self.dir / "nested" / "deeper" / "access.log"
        logger = AccessLogger(path=str(path), start=False)
        self.addCleanup(logger.close)
        logger.record(method="GET", path="/x", status=200, duration=0.001)
        logger.flush()
        self.assertTrue(path.exists())

    def test_two_writers_append_without_losing_lines(self):
        """Two processes on one file: every line must be present and parseable."""
        first, path = self.make()
        second = AccessLogger(path=str(path), start=False)
        self.addCleanup(second.close)

        for index in range(50):
            first.record(method="GET", path=f"/a{index}", status=200, duration=0.001)
            second.record(method="GET", path=f"/b{index}", status=200, duration=0.001)
        first.flush()
        second.flush()

        entries = self.lines(path)
        self.assertEqual(len(entries), 100)
        paths = {entry["path"] for entry in entries}
        self.assertEqual(len(paths), 100)

    def test_external_rotation_is_noticed_by_the_inode(self):
        logger, path = self.make()
        logger.record(method="GET", path="/before", status=200, duration=0.001)
        logger.flush()

        # What logrotate does without a postrotate signal: rename, create anew.
        rotated = path.with_suffix(".log.1")
        os.replace(path, rotated)
        path.write_text("", encoding="utf-8")

        logger.record(method="GET", path="/after", status=200, duration=0.001)
        logger.flush()

        self.assertEqual([e["path"] for e in self.lines(rotated)], ["/before"])
        self.assertEqual([e["path"] for e in self.lines(path)], ["/after"])

    def test_size_rotation_keeps_the_configured_number_of_files(self):
        logger, path = self.make(max_bytes=600, backups=2)
        for index in range(40):
            logger.record(method="GET", path=f"/{index:03d}", status=200, duration=0.001)
            logger.flush()

        backups = [p for p in (path.with_name("access.log.1"), path.with_name("access.log.2"))]
        self.assertTrue(backups[0].exists(), "first rotation should have happened")
        self.assertFalse(path.with_name("access.log.3").exists(), "backups must be capped")

        # Rotation is retention, not archival: the oldest records are dropped by
        # design. What must survive is the newest one, and the file count is
        # capped at backups + 1.
        self.assertEqual(self.lines(path)[-1]["path"], "/039")
        total = len(self.lines(backups[1])) + len(self.lines(backups[0])) + len(self.lines(path))
        self.assertGreater(total, 3)
        self.assertLessEqual(total, 40)

    def test_reopen_after_a_rename_starts_a_new_file(self):
        logger, path = self.make()
        logger.record(method="GET", path="/1", status=200, duration=0.001)
        logger.flush()
        os.replace(path, path.with_suffix(".log.old"))
        logger.reopen()
        logger.record(method="GET", path="/2", status=200, duration=0.001)
        logger.flush()
        self.assertEqual([e["path"] for e in self.lines(path)], ["/2"])

    def test_reconfigure_switches_destination_without_losing_records(self):
        logger, first = self.make()
        logger.record(method="GET", path="/to-first", status=200, duration=0.001)
        second_path = self.dir / "second.log"
        logger.reconfigure(path=str(second_path))
        logger.record(method="GET", path="/to-second", status=200, duration=0.001)
        logger.flush()
        self.assertEqual([e["path"] for e in self.lines(first)], ["/to-first"])
        self.assertEqual([e["path"] for e in self.lines(second_path)], ["/to-second"])

    def test_failed_reconfigure_keeps_the_original_file_open(self):
        logger, path = self.make()
        with self.assertRaises(OSError):
            logger.reconfigure(path=str(self.dir))
        logger.record(method="GET", path="/after", status=200, duration=0)
        logger.flush()
        self.assertEqual([r["path"] for r in self.lines(path)], ["/after"])

    def test_close_waits_for_a_batch_already_taken_by_the_flusher(self):
        logger, path = self.make(start=True, batch=1)
        entered = threading.Event()
        release = threading.Event()
        original = logger._sink.write

        def delayed(payload):
            entered.set()
            release.wait(3)
            original(payload)

        logger._sink.write = delayed
        logger.record(method="GET", path="/last", status=200, duration=0)
        self.assertTrue(entered.wait(2))
        timer = threading.Timer(0.1, release.set)
        timer.start()
        try:
            logger.close()
        finally:
            release.set()
            timer.join()
        self.assertEqual(logger.write_errors, 0)
        self.assertEqual([r["path"] for r in self.lines(path)], ["/last"])

    def test_unwritable_path_fails_loudly_at_construction(self):
        target = self.dir / "occupied"
        target.write_text("not a directory", encoding="utf-8")
        with self.assertRaises(OSError):
            AccessLogger(path=str(target / "access.log"), start=False)


class FileConfigTests(unittest.TestCase):
    def test_validation_rejects_impossible_rotation_settings(self):
        from keel.errors import ConfigValidationError
        from keel.config.snapshot import Config

        with self.assertRaises(ConfigValidationError):
            Config(access_log_max_bytes=-1).validate()
        with self.assertRaises(ConfigValidationError):
            Config(access_log_backups=0).validate()

    def test_validation_rejects_a_missing_directory(self):
        from keel.errors import ConfigValidationError
        from keel.config.snapshot import Config

        with self.assertRaises(ConfigValidationError):
            Config(access_log_file="/no/such/directory/access.log").validate()

    def test_the_log_file_is_a_hot_worker_setting(self):
        from keel.config.classify import HOT_W, class_of

        self.assertEqual(class_of("access_log_thread"), HOT_W)
        self.assertEqual(class_of("access_log_file"), HOT_W)
        self.assertEqual(class_of("access_log_max_bytes"), HOT_W)


class CrossProcessFileTests(unittest.TestCase):
    """Three *processes* appending to one file - the real deployment shape.

    This is the test that caught the Windows splicing bug: ``O_APPEND`` is atomic
    on POSIX but the Windows CRT seeks and then writes, so two workers could land
    their batches inside each other. The sink now takes a named mutex there.
    """

    def test_three_processes_do_not_splice_or_lose_lines(self):
        import subprocess
        import sys
        import textwrap

        root = Path(__file__).resolve().parents[1]
        work = Path(tempfile.mkdtemp(prefix="keel-multi-"))
        target = work / "access.log"
        script = work / "writer.py"
        script.write_text(
            textwrap.dedent(
                """
                import sys
                from keel.obs.access import AccessLogger

                path, tag, count = sys.argv[1], sys.argv[2], int(sys.argv[3])
                log = AccessLogger(path=path, start=False)
                for index in range(count):
                    log.record(
                        method="GET",
                        path=f"/{tag}/{index}",
                        status=200,
                        duration=0.001,
                        force=True,
                    )
                log.flush()
                log.close()
                """
            ),
            encoding="utf-8",
        )

        env = dict(os.environ, PYTHONPATH=str(root))
        procs = [
            subprocess.Popen(
                [sys.executable, str(script), str(target), tag, "600"],
                cwd=str(root),
                env=env,
            )
            for tag in ("a", "b", "c")
        ]
        for proc in procs:
            self.assertEqual(proc.wait(timeout=120), 0)

        lines = [line for line in target.read_text(encoding="utf-8").splitlines() if line]
        self.assertEqual(len(lines), 1800, "records were lost")
        paths = set()
        for line in lines:
            entry = json.loads(line)  # raises if a line was spliced
            paths.add(entry["path"])
        self.assertEqual(len(paths), 1800, "a record was overwritten")


class ServerFileTests(unittest.IsolatedAsyncioTestCase):
    """The file is wired to the request path and follows a HOT-W reload."""

    async def start(self, **config):
        from keel.runtime.server import Server

        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        config.setdefault("metrics_bind", "")
        config.setdefault("lifespan", False)
        cfg = Config(host="127.0.0.1", port=0, **config)
        server = Server(cfg, app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 5)
        return server, server._server.sockets[0].getsockname()[1]

    async def call(self, port: int, path: str = "/logged") -> None:
        import asyncio

        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(
                f"GET {path} HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n".encode()
            )
            await writer.drain()
            await reader.read()
        finally:
            writer.close()

    async def test_requests_land_in_the_configured_file(self):
        directory = Path(tempfile.mkdtemp(prefix="keel-srv-"))
        self.addCleanup(lambda: [p.unlink() for p in directory.rglob("*")])
        log_path = directory / "access.log"

        server, port = await self.start(access_log_file=str(log_path))
        await self.call(port)
        server.access.flush()

        entries = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["path"], "/logged")
        self.assertEqual(entries[0]["status"], 200)

    async def test_reload_drains_the_thread_and_can_switch_back(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        path = directory / "access.log"
        server, port = await self.start(access_log_file=str(path))
        thread = server.access._thread
        self.assertTrue(thread.is_alive())
        await self.call(port, "/before")

        server.apply_config(server.config.merge(access_log_thread=False))
        self.assertFalse(thread.is_alive())
        self.assertIsNone(server.access._thread)
        await self.call(port, "/sync")
        self.assertEqual(
            [json.loads(line)["path"] for line in path.read_text(encoding="utf-8").splitlines()],
            ["/before", "/sync"],
        )

        server.apply_config(server.config.merge(access_log_thread=True))
        self.assertTrue(server.access._thread.is_alive())
        await self.call(port, "/after")
        server.access.flush()
        self.assertEqual(
            [json.loads(line)["path"] for line in path.read_text(encoding="utf-8").splitlines()],
            ["/before", "/sync", "/after"],
        )

    async def test_reload_switches_the_file_in_place(self):
        import dataclasses

        directory = Path(tempfile.mkdtemp(prefix="keel-srv-"))
        self.addCleanup(lambda: [p.unlink() for p in directory.rglob("*")])
        first = directory / "one.log"
        second = directory / "two.log"

        server, port = await self.start(access_log_file=str(first))
        await self.call(port, "/first")
        server.access.flush()

        server.apply_config(dataclasses.replace(server.config, access_log_file=str(second)))
        await self.call(port, "/second")
        server.access.flush()

        self.assertEqual(
            [json.loads(l)["path"] for l in first.read_text(encoding="utf-8").splitlines()],
            ["/first"],
        )
        self.assertEqual(
            [json.loads(l)["path"] for l in second.read_text(encoding="utf-8").splitlines()],
            ["/second"],
        )
