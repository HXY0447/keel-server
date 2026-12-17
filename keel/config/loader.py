"""Configuration loading: defaults < file < environment < CLI overrides."""

from __future__ import annotations

import dataclasses
import os
import tomllib
from pathlib import Path
from typing import Any, Mapping

from keel.config.snapshot import Config
from keel.errors import ConfigParseError

ENV_PREFIX = "KEEL_"

_FIELDS = {f.name: f for f in dataclasses.fields(Config)}
_BOOL_FIELDS = {
    name for name, f in _FIELDS.items() if f.type in ("bool", bool)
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
    except tomllib.TOMLDecodeError as exc:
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
        if name == "apps":
            # ``[[apps]]`` is the only nested structure the loader accepts; it is
            # validated (not interpreted) by Config.validate().
            if not isinstance(value, list):
                raise ConfigParseError("'apps' must be an array of tables")
            out["apps"] = value
            continue
        if name in _FIELDS:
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
            continue
        out[name] = _coerce(name, value)
    return out


def _coerce(name: str, value: str) -> Any:
    if name in _BOOL_FIELDS:
        return value.strip().lower() in {"1", "true", "yes", "on"}
    default = _FIELDS[name].default
    if default is None:
        try:
            return int(value)
        except ValueError:
            try:
                return float(value)
            except ValueError:
                return value
    if isinstance(default, bool):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    if isinstance(default, int):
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
    merged.pop("config_path", None)
    cfg = Config(config_path=path, overrides=dict(overrides), **merged)
    cfg.validate()
    return cfg
