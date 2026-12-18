"""TLS: handshake, ALPN, scheme, mutual TLS, and hot certificate reload.

The certificates under ``tests/certs`` are throwaway fixtures (see that
directory's README); nothing here contacts a real CA or a real peer.

Most cases drive a real socket, because the interesting failures (a handshake
that should be refused, a certificate that should change) only exist at the TLS
layer - a fake transport would prove nothing.
"""

from __future__ import annotations

import asyncio
import ssl
import unittest
from pathlib import Path

from keel.config.snapshot import Config
from keel.errors import ConfigError, ConfigValidationError
from keel.net.tls import TlsBundle, build_context
from keel.runtime.server import Server

from tests.support import CA, CERT, CERT2, CLIENT_CERT, CLIENT_KEY, KEY, KEY2, cert_der

CERTS = Path(__file__).resolve().parent / "certs"


def client_context(*, alpn=None, verify=True, client_cert=False, max_version=None):
    context = ssl.create_default_context(cafile=CA if verify else None)
    if not verify:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    if client_cert:
        context.load_cert_chain(certfile=CLIENT_CERT, keyfile=CLIENT_KEY)
    if alpn:
        context.set_alpn_protocols(alpn)
    if max_version is not None:
        context.maximum_version = max_version
        context.minimum_version = max_version
    return context


async def http_get(port: int, path: str = "/", *, context=None, host="localhost") -> bytes:
    """One request over TLS, reading the whole response (no naive recv)."""
    context = context or client_context()
    reader, writer = await asyncio.open_connection(
        "127.0.0.1", port, ssl=context, server_hostname=host
    )
    try:
        writer.write(
            f"GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        return await asyncio.wait_for(reader.read(), 10)
    finally:
        writer.close()


class ContextTests(unittest.TestCase):
    def test_the_context_refuses_old_protocols_and_compression(self):
        context = build_context(certfile=CERT, keyfile=KEY, min_version="TLSv1.2")
        self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_2)
        self.assertTrue(context.options & ssl.OP_NO_COMPRESSION)
        self.assertEqual(context.verify_mode, ssl.CERT_NONE)

    def test_tls13_floor_is_honoured(self):
        context = build_context(certfile=CERT, keyfile=KEY, min_version="TLSv1.3")
        self.assertEqual(context.minimum_version, ssl.TLSVersion.TLSv1_3)

    def test_a_broken_key_is_a_config_error_not_a_traceback(self):
        with self.assertRaises(ConfigError):
            build_context(certfile=CERT, keyfile=str(CERTS / "missing.key"))

    def test_mutual_tls_sets_verification(self):
        context = build_context(
            certfile=CERT, keyfile=KEY, client_ca=CA, client_auth="required"
        )
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        required = build_context(
            certfile=CERT, keyfile=KEY, client_ca=CA, client_auth="optional"
        )
        self.assertEqual(required.verify_mode, ssl.CERT_OPTIONAL)


class ConfigValidationTests(unittest.TestCase):
    def test_certificate_and_key_must_come_together(self):
        with self.assertRaises(ConfigValidationError):
            Config(tls_certfile=CERT).validate()

    def test_insecure_protocols_are_rejected(self):
        with self.assertRaises(ConfigValidationError):
            Config(tls_certfile=CERT, tls_keyfile=KEY, tls_min_version="TLSv1.0").validate()

    def test_alpn_must_be_something_we_speak(self):
        with self.assertRaises(ConfigValidationError):
            Config(tls_certfile=CERT, tls_keyfile=KEY, tls_alpn=("h2",)).validate()

    def test_client_auth_needs_a_ca(self):
        with self.assertRaises(ConfigValidationError):
            Config(
                tls_certfile=CERT, tls_keyfile=KEY, tls_client_auth="required"
            ).validate()

    def test_sni_entries_are_validated(self):
        with self.assertRaises(ConfigValidationError):
            Config(tls_sni=({"host": "a.test"},)).validate()
        with self.assertRaises(ConfigValidationError):
            Config(
                tls_sni=(
                    {"host": "a.test", "certfile": "nope.crt", "keyfile": KEY},
                )
            ).validate()

    def test_a_valid_configuration_passes(self):
        Config(
            tls_certfile=CERT,
            tls_keyfile=KEY,
            tls_client_ca=CA,
            tls_client_auth="optional",
        ).validate()


class ServerTests(unittest.IsolatedAsyncioTestCase):
    async def start(self, app, **overrides):
        overrides.setdefault("tls_certfile", CERT)
        overrides.setdefault("tls_keyfile", KEY)
        overrides.setdefault("lifespan", False)
        overrides.setdefault("metrics_bind", "")
        overrides.setdefault("access_log", False)
        cfg = Config(host="127.0.0.1", port=0, **overrides)
        cfg.validate()
        server = Server(cfg, app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 5)
        return server, server._server.sockets[0].getsockname()[1]

    async def test_a_request_over_tls_reports_https_and_negotiates_alpn(self):
        seen = {}

        async def app(scope, receive, send):
            seen["scheme"] = scope["scheme"]
            body = b"secure"
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        _, port = await self.start(app)
        raw = await http_get(
            port, "/tls", context=client_context(alpn=["http/1.1"])
        )
        self.assertIn(b"200 OK", raw)
        self.assertTrue(raw.endswith(b"secure"), raw)
        self.assertEqual(seen["scheme"], "https")

    async def test_alpn_selects_http11_when_the_client_offers_it(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        _, port = await self.start(app)
        context = client_context(alpn=["http/1.1"])
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=context, server_hostname="localhost"
        )
        try:
            self.assertEqual(writer.get_extra_info("ssl_object").selected_alpn_protocol(), "http/1.1")
        finally:
            writer.close()

    async def test_keep_alive_works_over_tls(self):
        async def app(scope, receive, send):
            body = scope["path"].encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": 200,
                    "headers": [(b"content-length", str(len(body)).encode())],
                }
            )
            await send({"type": "http.response.body", "body": body})

        _, port = await self.start(app)
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_context(), server_hostname="localhost"
        )
        try:
            for path in ("/one", "/two"):
                writer.write(
                    f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode()
                )
                await writer.drain()
                head = await reader.readuntil(b"\r\n\r\n")
                self.assertIn(b"200 OK", head)
                self.assertEqual(await reader.readexactly(len(path)), path.encode())
        finally:
            writer.close()

    @unittest.skipUnless(
        hasattr(ssl.TLSVersion, "TLSv1_1"),
        "this OpenSSL build has no TLS 1.1 constant",
    )
    async def test_tls11_is_refused(self):
        async def app(scope, receive, send):  # pragma: no cover - never reached
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        _, port = await self.start(app)
        import warnings

        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            legacy = client_context(max_version=ssl.TLSVersion.TLSv1_1)
        with self.assertRaises((ssl.SSLError, OSError)):
            await asyncio.open_connection(
                "127.0.0.1", port, ssl=legacy, server_hostname="localhost"
            )

    async def test_mutual_tls_requires_a_client_certificate(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        _, port = await self.start(app, tls_client_ca=CA, tls_client_auth="required")
        # Without a client certificate there must be no HTTP response. With
        # TLS 1.3 the alert arrives after the client thinks the handshake is
        # done, so this surfaces either as an SSLError or as a closed socket -
        # both are "refused", an actual 204 would not be.
        try:
            raw = await http_get(port, "/", context=client_context(client_cert=False))
        except (ssl.SSLError, OSError):
            raw = b""
        self.assertNotIn(b"204", raw, "a client without a certificate got a response")

        raw = await http_get(port, "/", context=client_context(client_cert=True))
        self.assertIn(b"204", raw)

    async def test_a_plain_http_client_cannot_talk_to_a_tls_port(self):
        async def app(scope, receive, send):  # pragma: no cover - never reached
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        _, port = await self.start(app)
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
            await writer.drain()
            try:
                answer = await asyncio.wait_for(reader.read(), 5)
            except (ssl.SSLError, OSError, asyncio.IncompleteReadError):
                answer = b""
            self.assertFalse(
                answer.startswith(b"HTTP/1."),
                "a plaintext client must not receive an HTTP response",
            )
        finally:
            writer.close()

    async def test_the_certificate_can_be_swapped_without_a_restart(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        import dataclasses

        server, port = await self.start(app)

        async def peer_der() -> bytes:
            reader, writer = await asyncio.open_connection(
                "127.0.0.1",
                port,
                ssl=client_context(verify=False),
                server_hostname="localhost",
            )
            try:
                return writer.get_extra_info("ssl_object").getpeercert(binary_form=True)
            finally:
                writer.close()

        self.assertEqual(await peer_der(), cert_der(CERT))

        with self.assertRaises(ConfigError):
            server.apply_config(dataclasses.replace(server.config, tls_certfile=CERT2))
        self.assertEqual(await peer_der(), cert_der(CERT))

        server.apply_config(
            dataclasses.replace(server.config, tls_certfile=CERT2, tls_keyfile=KEY2)
        )
        self.assertEqual(
            await peer_der(),
            cert_der(CERT2),
            "the next handshake must present the reloaded certificate",
        )


class SingleProcessTests(unittest.IsolatedAsyncioTestCase):
    """The plain ``create_server(ssl=...)`` path (no listener, no acceptor thread)."""

    async def test_scheme_is_https_for_a_wsgi_app_too(self):
        def app(environ, start_response):
            body = f"scheme={environ['wsgi.url_scheme']}".encode()
            start_response("200 OK", [("content-length", str(len(body)))])
            return [body]

        cfg = Config(
            host="127.0.0.1",
            port=0,
            interface="wsgi",
            threads=2,
            lifespan=False,
            metrics_bind="",
            access_log=False,
            tls_certfile=CERT,
            tls_keyfile=KEY,
        )
        cfg.validate()
        server = Server(cfg, app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 5)
        port = server._server.sockets[0].getsockname()[1]

        raw = await http_get(port, "/wsgi")
        self.assertIn(b"200 OK", raw)
        self.assertTrue(raw.endswith(b"scheme=https"), raw)


class SniTests(unittest.IsolatedAsyncioTestCase):
    async def test_sni_picks_the_matching_certificate(self):
        async def app(scope, receive, send):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})

        cfg = Config(
            host="127.0.0.1",
            port=0,
            lifespan=False,
            metrics_bind="",
            access_log=False,
            tls_certfile=CERT,
            tls_keyfile=KEY,
            tls_sni=(
                {"host": "other.test", "certfile": CERT2, "keyfile": KEY2},
            ),
        )
        cfg.validate()
        server = Server(cfg, app)
        await server.start()
        self.addAsyncCleanup(server.shutdown, 5)
        port = server._server.sockets[0].getsockname()[1]

        async def subject(host: str) -> bytes:
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", port, ssl=client_context(verify=False), server_hostname=host
            )
            try:
                return writer.get_extra_info("ssl_object").getpeercert(binary_form=True)
            finally:
                writer.close()

        self.assertEqual(await subject("localhost"), cert_der(CERT))
        self.assertEqual(await subject("other.test"), cert_der(CERT2))
        # Unknown name: the default certificate, not a failed handshake.
        self.assertEqual(await subject("unknown.test"), cert_der(CERT))

    def test_the_bundle_reports_what_it_serves(self):
        cfg = Config(
            tls_certfile=CERT,
            tls_keyfile=KEY,
            tls_sni=({"host": "other.test", "certfile": CERT2, "keyfile": KEY2},),
        )
        bundle = TlsBundle(cfg)
        self.assertEqual(bundle.certfile, CERT)
        self.assertIn("other.test", bundle._children)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
