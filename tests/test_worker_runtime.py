"""Worker-side control plane: drain commands, master death, heartbeats.

The server itself is not started here - these tests cover the supervisor
protocol in isolation, which is where a wrong deadline or a missed EOF turns
into lost requests.
"""

from __future__ import annotations

import asyncio
import os
import socket
import tempfile
import time
import unittest

from keel.config.snapshot import Config
from keel.supervisor.control import FrameDecoder, HeartbeatState, Message, Peer
from keel.supervisor.spawn import WorkerSpec
from keel.runtime.worker import WorkerRuntime, config_from_spec


async def noop_app(scope, receive, send):  # pragma: no cover - never invoked
    pass


class Harness:
    def __init__(self, loop, config: Config) -> None:
        self.loop = loop
        ctl_master, ctl_worker = socket.socketpair()
        hb_master, hb_worker = socket.socketpair()
        for sock in (ctl_master, ctl_worker, hb_master, hb_worker):
            sock.setblocking(False)
        self.ctl_master = Peer(ctl_master, name="master.ctl")
        self.hb_master = Peer(hb_master, name="master.hb")
        self.hb_decoder = FrameDecoder()
        self.spec = WorkerSpec(
            wid=1,
            generation=1,
            config=config.to_dict(),
            config_path=None,
            app="tests.fake:app",
            master_pid=os.getpid(),
        )
        self.runtime = WorkerRuntime(
            self.spec,
            config,
            noop_app,
            None,
            Peer(ctl_worker, name="worker.ctl"),
            Peer(hb_worker, name="worker.hb"),
            loop,
        )
        self.task = loop.create_task(self.runtime._control_loop())

    async def send(self, kind: int, payload: dict) -> None:
        self.ctl_master.send_json(kind, payload)
        await asyncio.sleep(0.05)

    async def close(self) -> None:
        self.task.cancel()
        try:
            await self.task
        except (asyncio.CancelledError, Exception):
            pass
        self.runtime.ctl.close()
        self.runtime.hb.close()
        self.ctl_master.close()
        self.hb_master.close()


def config(**overrides) -> Config:
    base = dict(workers=2, lifespan=False, heartbeat_interval=0.2, graceful_timeout=30.0)
    base.update(overrides)
    cfg = Config(**base)
    cfg.validate()
    return cfg


class DrainCommandTests(unittest.TestCase):
    def test_log_open_failure_does_not_kill_control_loop(self):
        async def scenario(folder):
            cfg = config(access_log=False)
            harness = Harness(asyncio.get_running_loop(), cfg)
            try:
                bad = cfg.merge(access_log=True, access_log_file=folder)
                await harness.send(Message.CONFIG, {"version": 2, "config": bad.to_dict()})
                self.assertFalse(harness.task.done())
                self.assertFalse(harness.runtime.server.config.access_log)
                frames, _ = harness.hb_master.recv()
                ack = next(f.json() for f in frames if f.kind == Message.CONFIG_ACK)
                self.assertEqual(ack["version"], 2)
                self.assertTrue(ack["error"])
                await harness.send(Message.DRAIN, {"reason": "shutdown"})
                self.assertTrue(harness.runtime._stop.is_set())
            finally:
                await harness.close()

        with tempfile.TemporaryDirectory() as folder:
            asyncio.run(scenario(folder))

    def test_shorter_heartbeat_interval_wakes_sleeping_worker(self):
        async def scenario():
            cfg = config(heartbeat_interval=60, access_log=False)
            harness = Harness(asyncio.get_running_loop(), cfg)
            task = asyncio.create_task(harness.runtime._heartbeat_loop())
            try:
                await asyncio.sleep(0)
                fresh = cfg.merge(heartbeat_interval=0.1)
                await harness.send(Message.CONFIG, {"version": 2, "config": fresh.to_dict()})
                await asyncio.sleep(0.25)
                frames, _ = harness.hb_master.recv()
                self.assertGreaterEqual(sum(f.kind == Message.HEARTBEAT for f in frames), 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await harness.close()

        asyncio.run(scenario())

    def test_drain_sets_stop_and_honours_the_deadline(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.DRAIN, {"deadline_ms": 5000, "reason": "shutdown"})
                self.assertTrue(harness.runtime._stop.is_set())
                self.assertEqual(harness.runtime._stop_reason, "shutdown")
                remaining = harness.runtime._drain_deadline - time.monotonic()
                self.assertAlmostEqual(remaining, 5.0, delta=0.5)
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_shutdown_now_abandons_work(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.SHUTDOWN_NOW, {})
                self.assertTrue(harness.runtime._stop.is_set())
                self.assertLessEqual(
                    harness.runtime._drain_deadline - time.monotonic(), 0.2
                )
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_unknown_frame_is_ignored(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                await harness.send(Message.STATS, {"inflight": 3})
                self.assertFalse(harness.runtime._stop.is_set())
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_malformed_frame_treats_master_as_gone(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                harness.ctl_master.sock.send(b"\x00garbage")
                await asyncio.sleep(0.05)
                self.assertTrue(harness.runtime._master_lost)
                self.assertTrue(harness.runtime._stop.is_set())
            finally:
                await harness.close()

        asyncio.run(scenario())


class MasterDeathTests(unittest.TestCase):
    def test_channel_eof_means_master_is_gone(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            harness.ctl_master.close()  # master died, kernel closes the socket
            await asyncio.sleep(0.1)
            self.assertTrue(harness.runtime._master_lost)
            self.assertTrue(harness.runtime._stop.is_set())
            self.assertEqual(harness.runtime._stop_reason, "master_lost")
            await harness.close()

        asyncio.run(scenario())


class HeartbeatTests(unittest.TestCase):
    def test_large_labels_still_deliver_a_partial_metrics_frame(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config(access_log=False))
            try:
                registry = harness.runtime.server.metrics
                registry.counter("small").inc()
                large = registry.counter("large", labelnames=("route",))
                for i in range(150):
                    large.inc(route=str(i) + "界" * 100)
                harness.runtime._send_metrics(42)
                frames = self._drain_frames(harness)
                self.assertEqual(len(frames), 1)
                data = frames[0].json()
                self.assertEqual(data["id"], 42)
                self.assertTrue(data["snapshot"]["t"])
                names = {f["n"] for f in data["snapshot"]["f"]}
                self.assertIn("small", names)
                self.assertNotIn("large", names)
            finally:
                await harness.close()

        asyncio.run(scenario())

    def _drain_frames(self, harness: Harness):
        frames, _ = harness.hb_master.recv()
        return frames

    def test_first_heartbeat_reports_booting(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                self.assertEqual(len(frames), 1)
                self.assertEqual(frames[0].kind, Message.HEARTBEAT)
                from keel.supervisor.control import decode_heartbeat

                hb = decode_heartbeat(frames[0])
                self.assertEqual(hb.seq, 0)
                self.assertEqual(hb.state, int(HeartbeatState.BOOTING))
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_sequence_increments(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                from keel.supervisor.control import decode_heartbeat

                harness.runtime._send_heartbeat()
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                seqs = [decode_heartbeat(f).seq for f in frames]
                self.assertEqual(seqs, [0, 1])
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_draining_state_is_reported(self):
        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                from keel.supervisor.control import decode_heartbeat

                harness.runtime._state = HeartbeatState.DRAINING
                harness.runtime._send_heartbeat()
                frames = self._drain_frames(harness)
                self.assertEqual(
                    decode_heartbeat(frames[0]).state, int(HeartbeatState.DRAINING)
                )
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_a_saturated_thread_pool_is_reported_in_the_flags(self):
        """Bit 0x02 is what tells the operator the pool is the bottleneck."""
        from unittest import mock

        from keel.runtime.server import Server
        from keel.supervisor.control import decode_heartbeat

        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config())
            try:
                harness.runtime._send_heartbeat()
                normal = decode_heartbeat(self._drain_frames(harness)[0])
                self.assertFalse(normal.threadpool_saturated)

                with mock.patch.object(
                    Server, "threadpool_saturated", new_callable=mock.PropertyMock
                ) as saturated:
                    saturated.return_value = True
                    harness.runtime._send_heartbeat()
                    frame = self._drain_frames(harness)[0]
                    self.assertTrue(decode_heartbeat(frame).threadpool_saturated)
                    # Asserting the bit, not just the accessor: 0x02 is the
                    # contract the master decodes.
                    self.assertEqual(frame.payload[5] & 0x02, 0x02)
            finally:
                await harness.close()

        asyncio.run(scenario())

    def test_an_unlimited_connection_cap_never_reports_paused(self):
        """``max_connections = 0`` means unlimited, not permanently full."""
        from keel.supervisor.control import decode_heartbeat

        async def scenario():
            harness = Harness(asyncio.get_running_loop(), config(max_connections=0))
            try:
                harness.runtime._send_heartbeat()
                hb = decode_heartbeat(self._drain_frames(harness)[0])
                self.assertFalse(hb.accept_paused)
            finally:
                await harness.close()

        asyncio.run(scenario())


class SpecTests(unittest.TestCase):
    def test_config_roundtrip_through_the_spec(self):
        cfg = config(workers=4, port=1234, graceful_timeout=7.5)
        spec = WorkerSpec(1, 1, cfg.to_dict(), None, "app:app", 1)
        restored = config_from_spec(spec)
        self.assertEqual(restored.workers, 4)
        self.assertEqual(restored.port, 1234)
        self.assertEqual(restored.graceful_timeout, 7.5)

    def test_config_path_is_restored(self):
        cfg = config()
        spec = WorkerSpec(1, 1, cfg.to_dict(), "/tmp/keel.toml", "app:app", 1)
        restored = config_from_spec(spec)
        self.assertEqual(str(restored.config_path).replace("\\", "/"), "/tmp/keel.toml")


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
