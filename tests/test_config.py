from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from keel.config.loader import build, load_env, load_file
from keel.config.snapshot import Config
from keel.errors import ConfigParseError, ConfigValidationError


class ConfigTests(unittest.TestCase):
    def test_defaults_are_sane(self):
        cfg = Config()
        self.assertEqual(cfg.port, 8000)
        self.assertEqual(cfg.workers, 1)
        self.assertEqual(cfg.parser, "auto")
        self.assertEqual(cfg.idle_timeout, 5.0)
        self.assertTrue(cfg.digest)

    def test_merge_is_immutable(self):
        base = Config(port=8000)
        merged = base.merge(port=9000)
        self.assertEqual(base.port, 8000)
        self.assertEqual(merged.port, 9000)
        self.assertIsNot(merged, base)

    def test_merge_rejects_unknown_keys(self):
        with self.assertRaises(TypeError):
            Config().merge(nonsense=1)

    def test_env_overrides(self):
        env = {
            "KEEL_PORT": "9999",
            "KEEL_LIFESPAN": "false",
            "KEEL_REQUEST_TIMEOUT": "1.5",
        }
        self.assertEqual(
            load_env(env),
            {"port": 9999, "lifespan": False, "request_timeout": 1.5},
        )
        with mock.patch.dict(os.environ, env, clear=False):
            cfg = build()
        self.assertEqual(cfg.port, 9999)
        self.assertFalse(cfg.lifespan)

    def test_environment_arrays_and_invalid_values(self):
        env = load_env({
            "KEEL_RELOAD_DIRS": "./src, ./plugins",
            "KEEL_TLS_ALPN": '["http/1.1"]',
            "KEEL_APPS": '[{"module":"example:app"}]',
        })
        self.assertEqual(env["reload_dirs"], ("./src", "./plugins"))
        self.assertEqual(env["tls_alpn"], ("http/1.1",))
        self.assertEqual(env["apps"], ({"module": "example:app"},))
        for key in ("PORT", "MAX_BODY_SIZE", "APPS", "PRELOAD", "REQUEST_TIMEOUT"):
            with self.assertRaises(ConfigValidationError):
                load_env({"KEEL_" + key: "invalid"})

    def test_invalid_types_and_ranges_are_configuration_errors(self):
        for key in (
            "graceful_timeout", "drain_grace", "probe_grace", "lifespan_timeout",
            "flap_window", "reload_debounce", "reload_throttle_window", "reload_cooldown",
            "drain_idle_grace", "max_drain_bytes", "max_request_line", "max_header_size",
        ):
            with self.subTest(key=key), self.assertRaises(ConfigValidationError):
                Config(**{key: -1}).validate()
        for opts in ({"port": "123"}, {"workers": True}, {"reload_dirs": "./src"},
                     {"boot_timeout": float("nan")}, {"tls_sni": ("bad",)}):
            with self.assertRaises(ConfigValidationError):
                Config(**opts).validate()

    def test_unknown_and_internal_keys_warn_without_changing_the_config(self):
        with self.assertLogs("keel.config.loader", "WARNING") as logs:
            self.assertEqual(load_env({"KEEL_WORKRES": "3", "KEEL_OVERRIDES": "x"}), {})
            with tempfile.TemporaryDirectory() as tmp:
                p = Path(tmp) / "bad.toml"
                p.write_text('config_path = "x"\nworkres = 3\n', encoding="utf-8")
                self.assertEqual(load_file(p), {})
        self.assertEqual(len(logs.output), 4)

    def test_positional_app_conflicts_with_mounts(self):
        from keel.api import run
        from keel.errors import ConfigError

        with self.assertRaisesRegex(ConfigError, "either"):
            run("one:app", apps=[{"module": "two:app"}])

    def test_toml_file_and_section(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "keel.toml"
            path.write_text(
                '[keel]\nport = 7001\nworkers = 2\nlog-level = "debug"\n',
                encoding="utf-8",
            )
            self.assertEqual(load_file(path)["port"], 7001)
            cfg = build(path)
            self.assertEqual(cfg.port, 7001)
            self.assertEqual(cfg.workers, 2)
            self.assertEqual(cfg.log_level, "debug")
            self.assertEqual(cfg.config_path, path)

    def test_unknown_keys_in_file_are_ignored(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "keel.toml"
            path.write_text("port = 7002\nfuture_option = 1\n", encoding="utf-8")
            self.assertEqual(load_file(path), {"port": 7002})

    def test_example_metrics_switch_can_disable_the_listener(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "keel.toml"
            path.write_text("metrics = false\n", encoding="utf-8")
            self.assertFalse(build(path).metrics_enabled)
            path.write_text("metrics_enabled = false\nmetrics = true\n", encoding="utf-8")
            self.assertFalse(build(path).metrics_enabled)

    def test_invalid_metrics_bind_is_rejected_before_start(self):
        for bind in ("localhost:70000", "[::1:9100", "127.0.0.1:123:90"):
            with self.subTest(bind=bind), self.assertRaises(ConfigValidationError):
                Config(metrics_bind=bind).validate()

    def test_missing_file_raises(self):
        with self.assertRaises(ConfigParseError):
            load_file("does-not-exist.toml")

    def test_validation(self):
        with self.assertRaises(ConfigValidationError):
            Config(port=70000).validate()
        with self.assertRaises(ConfigValidationError):
            Config(parser="quic").validate()

    def test_disabling_http1_is_rejected_rather_than_ignored(self):
        """``http1 = false`` used to be accepted and silently ignored.

        Nothing else is implemented, so honouring it would mean serving nothing;
        a config-time error is the only honest answer.
        """
        self.assertTrue(Config().http1)
        with self.assertRaises(ConfigValidationError) as raised:
            Config(http1=False).validate()
        self.assertIn("HTTP/1.1 is the only protocol", str(raised.exception))

    def test_zero_means_unlimited_for_the_admission_limits(self):
        Config(max_connections=0, max_inflight=0).validate()
        Config(max_connections=7, max_inflight=3).validate()
        for kwargs in ({"max_connections": -1}, {"max_inflight": -1}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ConfigValidationError):
                Config(**kwargs).validate()

    def test_negative_timeouts_are_rejected(self):
        for field in ("header_timeout", "body_timeout", "send_timeout", "idle_timeout"):
            with self.subTest(field=field), self.assertRaises(ConfigValidationError):
                Config(**{field: -1}).validate()
        with self.assertRaises(ConfigValidationError):
            Config(request_timeout=-0.1).validate()
        # 0 disables a timeout, and that is legal.
        Config(body_timeout=0, send_timeout=0, request_timeout=0).validate()
        Config(request_timeout=None).validate()


if __name__ == "__main__":
    unittest.main()
