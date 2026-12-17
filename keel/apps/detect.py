"""Interface detection: is this object an ASGI or a WSGI application?

``--interface auto`` has to answer that question before the first request, and
getting it wrong is not subtle: a WSGI app called with three arguments raises
``TypeError`` on every request, and an ASGI app called with two returns an
un-awaited coroutine and hangs the connection.

The rules, in order:

1. a coroutine function is ASGI - there is no such thing as an async WSGI app;
2. a callable whose signature takes three required positional arguments is ASGI
   (``scope, receive, send``);
3. two required positional arguments is WSGI (``environ, start_response``);
4. anything else is ambiguous, and guessing would only move the failure
   somewhere less obvious - the caller must pass ``--interface``.
"""

from __future__ import annotations

import inspect

from keel.errors import ConfigError

_ASGI_PARAMS = 3
_WSGI_PARAMS = 2


def is_coroutine_callable(obj) -> bool:
    if inspect.iscoroutinefunction(obj):
        return True
    call = getattr(obj, "__call__", None)
    return inspect.iscoroutinefunction(call)


def required_positional(obj) -> int | None:
    """Count positional parameters, or None when the signature is unknown."""
    try:
        signature = inspect.signature(obj)
    except (TypeError, ValueError):  # pragma: no cover - builtins, C callables
        return None
    count = 0
    for parameter in signature.parameters.values():
        if parameter.kind in (
            parameter.VAR_POSITIONAL,
            parameter.VAR_KEYWORD,
        ):
            # *args means "anything goes"; we cannot tell, and guessing is
            # worse than asking.
            return None
        if parameter.kind is parameter.POSITIONAL_ONLY:
            count += 1
        elif parameter.kind is parameter.POSITIONAL_OR_KEYWORD:
            if parameter.default is parameter.empty:
                count += 1
    return count


def detect_interface(obj) -> str:
    if is_coroutine_callable(obj):
        return "asgi"
    count = required_positional(obj)
    if count == _ASGI_PARAMS:
        return "asgi"
    if count == _WSGI_PARAMS:
        return "wsgi"
    raise ConfigError(
        "cannot tell whether this application is ASGI or WSGI "
        f"({count if count is not None else 'unknown'} positional arguments); "
        "pass --interface asgi or --interface wsgi"
    )


def resolve_interface(obj, requested: str) -> str:
    if requested in ("asgi", "wsgi"):
        return requested
    if requested != "auto":
        raise ConfigError(f"unknown interface: {requested!r}")
    return detect_interface(obj)


__all__ = ["detect_interface", "is_coroutine_callable", "required_positional", "resolve_interface"]
