"""Application import: ``module:attr``, ``module:factory()``, or a callable."""

from __future__ import annotations

import importlib
from typing import Any

from keel.errors import AppLoadError


def import_app(spec: Any, *, interface: str = "auto") -> Any:
    if callable(spec):
        return _check_interface(spec, interface)

    if not isinstance(spec, str) or not spec:
        raise AppLoadError(f"invalid application reference: {spec!r}")

    factory = False
    if spec.endswith("()"):
        spec = spec[:-2]
        factory = True

    module_name, sep, attr_path = spec.partition(":")
    if not sep:
        module_name, _, attr_path = spec.rpartition(".")
    if not module_name or not attr_path:
        raise AppLoadError(
            f"invalid application reference {spec!r}; expected 'module:attribute'"
        )

    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise AppLoadError(f"could not import module {module_name!r}: {exc}") from exc

    obj: Any = module
    for part in attr_path.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError as exc:
            raise AppLoadError(
                f"module {module_name!r} has no attribute {attr_path!r}"
            ) from exc

    if factory:
        try:
            obj = obj()
        except Exception as exc:
            raise AppLoadError(f"application factory {spec!r} failed: {exc}") from exc

    return _check_interface(obj, interface)


def _check_interface(obj: Any, interface: str) -> Any:
    if not callable(obj):
        raise AppLoadError(f"application object is not callable: {obj!r}")
    # Which protocol it speaks is decided by keel.apps.detect from the config:
    # the importer only guarantees that something callable came back.
    return obj
