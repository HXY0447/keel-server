from __future__ import annotations

import asyncio
import unittest

from keel.apps.lifespan import LifespanManager
from keel.errors import AppStartupError


class LifespanTests(unittest.IsolatedAsyncioTestCase):
    async def test_startup_and_shutdown(self):
        events: list[str] = []

        async def app(scope, receive, send):
            self.assertEqual(scope["type"], "lifespan")
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    events.append("startup")
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    events.append("shutdown")
                    await send({"type": "lifespan.shutdown.complete"})
                    return

        manager = LifespanManager(app, timeout=1.0)
        await manager.startup()
        self.assertTrue(manager.supported)
        await manager.shutdown()
        self.assertEqual(events, ["startup", "shutdown"])

    async def test_state_is_captured(self):
        async def app(scope, receive, send):
            await receive()
            await send(
                {"type": "lifespan.startup.complete", "state": {"db": "pool"}}
            )
            await receive()
            await send({"type": "lifespan.shutdown.complete"})

        manager = LifespanManager(app, timeout=1.0)
        await manager.startup()
        self.assertEqual(manager.state, {"db": "pool"})
        await manager.shutdown()

    async def test_state_namespace_is_the_scope_dict(self):
        """Frameworks populate ``scope["state"]`` in place (Starlette does).

        Copying the dict here would silently drop everything an application
        stored during startup - FastAPI's ``request.state`` would be empty.
        """

        async def app(scope, receive, send):
            await receive()
            scope["state"].update({"db": "pool", "started": True})
            await send({"type": "lifespan.startup.complete"})
            await receive()
            await send({"type": "lifespan.shutdown.complete"})

        manager = LifespanManager(app, timeout=1.0)
        await manager.startup()
        try:
            self.assertEqual(manager.state, {"db": "pool", "started": True})
        finally:
            await manager.shutdown()

    async def test_startup_failure_raises(self):
        async def app(scope, receive, send):
            await receive()
            await send(
                {"type": "lifespan.startup.failed", "message": "db unavailable"}
            )

        manager = LifespanManager(app, timeout=1.0)
        with self.assertRaises(AppStartupError) as ctx:
            await manager.startup()
        self.assertIn("db unavailable", str(ctx.exception))

    async def test_unsupported_lifespan_is_not_fatal(self):
        async def app(scope, receive, send):
            raise NotImplementedError("no lifespan here")

        manager = LifespanManager(app, timeout=1.0)
        await manager.startup()
        self.assertFalse(manager.supported)
        await manager.shutdown()

    async def test_silent_app_is_not_fatal(self):
        async def app(scope, receive, send):
            return

        manager = LifespanManager(app, timeout=1.0)
        await manager.startup()
        self.assertFalse(manager.supported)

    async def test_startup_timeout(self):
        async def app(scope, receive, send):
            await asyncio.sleep(10)

        manager = LifespanManager(app, timeout=0.05)
        with self.assertRaises(AppStartupError):
            await manager.startup()


if __name__ == "__main__":
    unittest.main()
