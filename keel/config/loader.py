"""Configuration loading: defaults < file < environment < CLI overrides."""

from __future__ import annotations

import dataclasses
import json
import os
import tomllib
from pathlib import Path
from typing import Any, Mapping

from keel.config.snapshot import Config
from keel.errors import ConfigParseError, ConfigValidationError
from keel.log import get_logger

log = get_logger("config.loader")

ENV_PREFIX = "KEEL_"

_FIELDS = {
    f.name: f for f in dataclasses.fields(Config)
    if f.name not in {"config_path", "overrides"}
}


def load_file(path: str | Path) -> dict[str, Any]:
    """Read a TOML config file into a flat mapping.

    Accepts both a flat table and a ``[keel]`` section, so users can keep other
    tooling config in the same file.
    """
    p = Path(path)
    try:
        raw = tomllib.loads(p.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigParseError(f"config file not found: {p}") from exc
    except OSError as exc:
        raise ConfigParseError(f"cannot read config file {p}: {exc}") from exc
    except (UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise ConfigParseError(f"invalid TOML in {p}: {exc}") from exc
    if "keel" in raw and isinstance(raw["keel"], dict):
        raw = raw["keel"]
    out: dict[str, Any] = {}
    # Older example files called this switch "metrics". An explicit
    # metrics_enabled setting wins regardless of key order.
    if isinstance(raw.get("metrics"), bool):
        out["metrics_enabled"] = raw["metrics"]
    for key, value in raw.items():
        name = key.replace("-", "_")
        if name == "metrics" and isinstance(value, bool):
            continue
        if name not in _FIELDS:
            log.warning("ignoring unknown configuration key %r in %s", key, p)
            continue
        if name == "apps" and not isinstance(value, list):
            raise ConfigParseError("'apps' must be an array of tables")
        out[name] = value
    return out


def load_env(environ: Mapping[str, str] | None = None) -> dict[str, Any]:
    env = os.environ if environ is None else environ
    out: dict[str, Any] = {}
    for key, value in env.items():
        if not key.startswith(ENV_PREFIX):
            continue
        name = key[len(ENV_PREFIX) :].lower()
        if name not in _FIELDS:
            log.warning("ignoring unknown environment variable %s", key)
            continue
        try:
            out[name] = _coerce(name, value)
        except (ValueError, OverflowError) as exc:
            raise ConfigValidationError(f"invalid {key}: {exc}") from exc
    return out


def _coerce(name: str, value: str) -> Any:
    default = _FIELDS[name].default
    if isinstance(default, tuple):
        if name in {"reload_dirs", "tls_alpn"} and not value.lstrip().startswith("["):
            return tuple(item.strip() for item in value.split(",") if item.strip())
        items = json.loads(value)
        if not isinstance(items, list):
            raise ValueError("expected a JSON array")
        return tuple(items)
    if isinstance(default, bool):
        text = value.strip().lower()
        if text not in {"1", "true", "yes", "on", "0", "false", "no", "off"}:
            raise ValueError("expected a boolean")
        return text in {"1", "true", "yes", "on"}
    if isinstance(default, int) or name in {"fd", "max_body_size"}:
        return int(value)
    if isinstance(default, float):
        return float(value)
    return value


def build(config_path: str | Path | None = None, **overrides: Any) -> Config:
    """Assemble a validated :class:`Config`."""
    merged: dict[str, Any] = {}
    path: Path | None = None
    if config_path is not None:
        path = Path(config_path)
        merged.update(load_file(path))
    merged.update(load_env())
    merged.update({k: v for k, v in overrides.items() if v is not None})
    cfg = Config(config_path=path, overrides=dict(overrides), **merged)
    cfg.validate()
    return cfg
