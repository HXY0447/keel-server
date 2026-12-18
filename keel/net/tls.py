"""Server-side TLS: one context, SNI children, and hot certificate reload.

Everything that decides *what the server accepts* lives here, so the rest of the
code only knows "there is an SSLContext or there is not".

The decisions worth stating:

* **no compression** - CRIME. Python already defaults to it off; it is disabled
  again explicitly so an environment variable cannot turn it back on.
* **no TLS 1.0/1.1** - the version whitelist in :mod:`keel.config.snapshot`
  rejects them at config time; this module only maps the name to the constant.
* **ALPN advertises only what we can speak** - `http/1.1`, because HTTP/2 is not
  implemented. Advertising `h2` would make a browser negotiate a protocol the
  server cannot parse, which is worse than no ALPN at all.
* **SNI selects a certificate, never a protocol version** - per-host contexts
  inherit the base settings, so a second domain cannot quietly weaken the floor.
* **hot reload replaces the certificate, not the context** - ``load_cert_chain``
  on the live context affects the *next* handshake and leaves established
  connections untouched, which is exactly what a renewal needs.
"""

from __future__ import annotations

import ssl
from typing import Any

from keel.errors import ConfigError
from keel.log import get_logger

log = get_logger("net.tls")

__all__ = ["TlsBundle", "build_context", "tls_enabled"]

#: Name -> constant. The names match ``ssl.TLSVersion`` so the config value is
#: readable ("TLSv1.2") rather than numeric.
_VERSIONS = {
    "TLSv1.2": ssl.TLSVersion.TLSv1_2,
    "TLSv1.3": ssl.TLSVersion.TLSv1_3,
}


def tls_enabled(config) -> bool:
    return bool(getattr(config, "tls_certfile", ""))


def build_context(
    *,
    certfile: str,
    keyfile: str,
    ciphers: str = "",
    min_version: str = "TLSv1.2",
    alpn: tuple[str, ...] = ("http/1.1",),
    client_ca: str = "",
    client_auth: str = "none",
) -> ssl.SSLContext:
    """A server context for one certificate. Raises ``ConfigError`` if unusable."""
    if min_version not in _VERSIONS:
        # Config.validate() already rejected this; the guard keeps the module
        # safe when it is used directly.
        raise ConfigError(f"unsupported minimum TLS version: {min_version}")
    try:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = _VERSIONS[min_version]
        # Belt and braces: PROTOCOL_TLS_SERVER already implies these, and a
        # future refactor should not be able to reopen them.
        context.options |= ssl.OP_NO_COMPRESSION | ssl.OP_NO_SSLv2 | ssl.OP_NO_SSLv3
        context.options |= ssl.OP_CIPHER_SERVER_PREFERENCE

        if client_auth == "required":
            context.verify_mode = ssl.CERT_REQUIRED
        elif client_auth == "optional":
            context.verify_mode = ssl.CERT_OPTIONAL
        else:
            context.verify_mode = ssl.CERT_NONE
        if client_ca:
            context.load_verify_locations(cafile=client_ca)

        if ciphers:
            # Only TLS 1.2 and below: TLS 1.3 suites are not configurable
            # through Python's ssl module.
            context.set_ciphers(ciphers)

        context.load_cert_chain(certfile=certfile, keyfile=keyfile)
    except ssl.SSLError as exc:
        raise ConfigError(f"invalid TLS configuration: {exc}") from exc
    except (OSError, ValueError) as exc:
        raise ConfigError(f"cannot load the TLS certificate/key: {exc}") from exc

    if alpn:
        try:
            context.set_alpn_protocols(list(alpn))
        except NotImplementedError:  # pragma: no cover - OpenSSL without ALPN
            log.warning("ALPN is not available in this OpenSSL build")

    if client_auth != "none":
        context.verify_flags |= ssl.VERIFY_X509_STRICT
    return context


class TlsBundle:
    """The context asyncio hands to every accepted socket, plus SNI children.

    ``Server`` keeps one of these and passes ``.context`` to the listener. The
    only runtime mutation is :meth:`reload_certificates`, called from a HOT-W
    config change or from a rotation of the files on disk.
    """

    __slots__ = ("context", "certfile", "keyfile", "_children", "_config")

    def __init__(self, config) -> None:
        self._config = config
        self.certfile = config.tls_certfile
        self.keyfile = config.tls_keyfile
        self.context = build_context(
            certfile=self.certfile,
            keyfile=self.keyfile,
            ciphers=config.tls_ciphers,
            min_version=config.tls_min_version,
            alpn=tuple(config.tls_alpn),
            client_ca=config.tls_client_ca,
            client_auth=config.tls_client_auth,
        )
        #: host -> (context, certfile, keyfile)
        self._children: dict[str, tuple[ssl.SSLContext, str, str]] = {}
        if config.tls_sni:
            for entry in config.tls_sni:
                host = str(entry["host"]).lower()
                child = build_context(
                    certfile=str(entry["certfile"]),
                    keyfile=str(entry["keyfile"]),
                    ciphers=config.tls_ciphers,
                    min_version=config.tls_min_version,
                    alpn=tuple(config.tls_alpn),
                    client_ca=config.tls_client_ca,
                    client_auth=config.tls_client_auth,
                )
                self._children[host] = (child, str(entry["certfile"]), str(entry["keyfile"]))
            self.context.sni_callback = self._select_certificate
            log.info(
                "SNI enabled for %d host(s): %s",
                len(self._children),
                ", ".join(sorted(self._children)),
            )
        log.info(
            "TLS enabled (%s, min %s, alpn=%s%s)",
            self.certfile,
            config.tls_min_version,
            ",".join(config.tls_alpn) or "none",
            ", client auth required" if config.tls_client_auth == "required" else "",
        )

    # ---- SNI -----------------------------------------------------------
    def _select_certificate(self, sslsock, server_name, _context) -> None:
        if not server_name:
            return None
        key = server_name.lower()
        entry = self._children.get(key)
        if entry is None:
            # A single wildcard level, like every TLS terminator does: the
            # certificate covers *.example.com, so one label may vary.
            _, dot, parent = key.partition(".")
            if dot:
                entry = self._children.get("*." + parent)
        if entry is None:
            # No SNI match: keep the default certificate. Aborting the handshake
            # would be stricter, but a client that sends an unknown name usually
            # just wants the default host (health checks, IP access).
            return None
        sslsock.context = entry[0]
        return None

    # ---- hot reload ----------------------------------------------------
    def reload_certificates(self, config) -> None:
        """Swap the certificate for the next handshake, leaving live sockets be."""
        # OpenSSL can install a new certificate before discovering that
        # its key does not match. Check all pairs away from the live context
        # first, especially when a renewer updates the two files separately.
        pairs = [(config.tls_certfile, config.tls_keyfile)]
        pairs.extend((entry["certfile"], entry["keyfile"]) for entry in config.tls_sni)
        try:
            for cert, key in pairs:
                ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key)
        except (OSError, ValueError) as exc:
            raise ConfigError(f"cannot reload TLS certificate {cert}: {exc}") from exc
        self.context.load_cert_chain(certfile=config.tls_certfile, keyfile=config.tls_keyfile)
        self.certfile = config.tls_certfile
        self.keyfile = config.tls_keyfile
        for host, (child, _cert, _key) in self._children.items():
            entry = _sni_entry(config, host)
            if entry is None:  # pragma: no cover - config kept the entry
                continue
            child.load_cert_chain(certfile=entry["certfile"], keyfile=entry["keyfile"])
        self._config = config
        log.info("TLS certificate reloaded (%s)", self.certfile)


def _sni_entry(config, host: str) -> dict[str, Any] | None:
    for entry in config.tls_sni:
        if str(entry["host"]).lower() == host:
            return entry
    return None
