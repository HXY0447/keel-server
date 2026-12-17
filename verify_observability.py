"""Check access logs and metrics under mixed WSGI/ASGI traffic.

Run from the repository root with python bench/verify_observability.py.
Uses temporary files and local ephemeral ports, with no external services.
"""

from __future__ import annotations

import http.client
import json
import os
import signal
import sys
import tempfile
import threading
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tests.test_supervised import SupervisedServer, scrape, sum_series

CLIENTS = 100
REQUESTS = 100
TOTAL = CLIENTS * REQUESTS


class ObservabilityTest(unittest.TestCase):
    def test_rotated_logs_match_scrapes(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        path = root / "access.log"
        config = root / "server.toml"
        config.write_text(
            f"""workers = 4
access_log = true
access_log_file = '{path.as_posix()}'
access_log_max_bytes = 65536
access_log_backups = 80
enable_debug_endpoints = true
[[apps]]
name = "api"
module = "examples.hello_asgi:app"
mount = "/api"
[[apps]]
name = "web"
module = "tests.fake_apps:wsgi_app"
mount = "/web"
""",
            encoding="utf-8",
        )
        server = SupervisedServer(workers=4, config=config, new_process_group=os.name == "nt")
        self.addCleanup(server.cleanup)
        self.assertTrue(server.wait_ready(20), server.log())
        port = server.metrics_port()
        for url in ("/healthz", "/readyz", "/debug/state"):
            status, body = scrape(port, url)
            self.assertEqual(status, 200)
            self.assertTrue(json.loads(body))
        pids = server.worker_pids()
        done = threading.Event()
        samples = []

        def sample():
            status, text = scrape(port)
            self.assertEqual(status, 200)
            self.assertIn("keel_metrics_partial 0", text)
            samples.append(sum_series(text, "keel_requests_total"))
            return text

        def poll():
            while not done.is_set():
                sample()
                done.wait(0.1)

        def client(n):
            conn = http.client.HTTPConnection("127.0.0.1", server.port, timeout=10)
            try:
                for i in range(REQUESTS):
                    index = n * REQUESTS + i
                    name = "web" if i % 3 == 0 else "api"
                    method = "HEAD" if i % 10 == 1 else "GET"
                    conn.request(
                        method, f"/{name}/{index}?s=hidequery",
                        headers={"Authorization": "Bearer hiddenheader", "Cookie": "k=hiddenvalue"},
                    )
                    response = conn.getresponse()
                    self.assertEqual(response.status, 200)
                    self.assertEqual(bool(response.read()), method == "GET")
            finally:
                conn.close()

        with ThreadPoolExecutor(51) as pool:
            observer = pool.submit(poll)
            try:
                list(pool.map(client, range(CLIENTS)))
            finally:
                done.set()
            observer.result()

        text = sample()
        self.assertEqual(samples, sorted(samples))
        self.assertEqual(samples[-1], TOTAL)
        self.assertEqual(sum_series(text, "keel_request_duration_seconds_count"), TOTAL)
        self.assertEqual(sum_series(text, "keel_access_log_dropped_total"), 0)
        self.assertEqual(server.worker_pids(), pids)
        server.proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
        self.assertEqual(server.proc.wait(timeout=15), 0, server.log())
        self.assertEqual(server.log().count("drain requested"), 4)

        files = list(root.glob("access.log*"))
        self.assertGreater(len(files), 1)
        records = []
        for file in files:
            data = file.read_bytes()
            for token in (b"hidequery", b"hiddenheader", b"hiddenvalue"):
                self.assertNotIn(token, data, f"Unexpected field in {file.name}")
            records.extend(json.loads(line) for line in data.splitlines())
        self.assertEqual(len(records), TOTAL)
        self.assertEqual(len({r["request_id"] for r in records}), TOTAL)
        self.assertEqual({int(r["path"].split("/")[-1]) for r in records}, set(range(TOTAL)))
        for record in records:
            self.assertEqual(record["route"], record["path"].split("/")[1])
            self.assertEqual(record["status"], 200)
            self.assertEqual(record["bytes"] == 0, record["method"] == "HEAD")
        by_worker = Counter(r["worker"] for r in records)
        print(f"{len(samples)} scrapes, {len(files)} files, {len(records)} records, {dict(by_worker)}")


if __name__ == "__main__":
    unittest.main()
