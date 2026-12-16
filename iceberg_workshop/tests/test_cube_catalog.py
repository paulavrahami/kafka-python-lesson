"""Real MCP stdio catalog tests against an explicitly local Cube HTTP fixture."""
from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import threading
import unittest
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import AsyncMock, patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

from cube_stack import natural_language as module


def fixture_metadata():
    return {"cubes": [{
        "name": "TicketEvents", "title": "אירועי פניות — בדיקה",
        "description": "Fixture metadata only; not a running workshop stack.",
        "measures": [
            {"name": "TicketEvents.event_count", "title": "מספר אירועים", "type": "number"},
            {"name": "TicketEvents.ticket_count", "title": "פניות ייחודיות", "type": "number"},
        ],
        "dimensions": [
            {"name": "TicketEvents.priority", "title": "עדיפות בעת האירוע", "type": "string"},
            {"name": "TicketEvents.status", "title": "סטטוס בעת האירוע", "type": "string"},
            {"name": "TicketEvents.ticket_id", "title": "Not exposed by MCP", "type": "number"},
        ],
    }]}


class CatalogHTTPFixture:
    """Loopback server with Cube's metadata shape; records every request."""
    def __init__(self, *, status=200, metadata=None):
        self.calls = []
        owner = self
        payload = fixture_metadata() if metadata is None else metadata

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                owner.calls.append({"method": "GET", "path": self.path,
                                    "has_auth": bool(self.headers.get("Authorization"))})
                raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self):
                owner.calls.append({"method": "POST", "path": self.path})
                self.send_error(405)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


class CubeCatalogSyncTests(unittest.TestCase):
    def test_catalog_without_a_key_uses_real_mcp_and_preserves_the_metadata_schema(self):
        provider = AsyncMock(side_effect=AssertionError("Catalog contacted OpenAI"))
        with CatalogHTTPFixture() as cube, patch.dict(os.environ, {"OPENAI_API_KEY": ""}), \
                patch.object(module, "_openai_response", provider):
            result = module.get_cube_catalog_sync(cube_url=cube.url)
        self.assertEqual(result["status"], "LIVE_MCP_CATALOG")
        self.assertEqual(result["mcp_transport"], "stdio")
        model = result["model"]
        self.assertEqual(model["cube"]["name"], "TicketEvents")
        self.assertEqual(model["cube"]["title"], "אירועי פניות — בדיקה")
        self.assertEqual({item["name"] for item in model["measures"]}, {
            "TicketEvents.event_count", "TicketEvents.ticket_count"})
        self.assertEqual({item["name"] for item in model["dimensions"]}, {
            "TicketEvents.priority", "TicketEvents.status"})
        self.assertIn("not each ticket's current state", model["grain_note"])
        self.assertEqual(model["constraints"]["max_rows"], 100)
        self.assertEqual(model["filter_values"]["TicketEvents.status"], ["open", "assigned"])
        self.assertEqual(result["tool_trace"], [{
            "name": "get_semantic_model", "arguments": {}, "result": model, "is_error": False}])
        self.assertEqual(cube.calls, [{"method": "GET", "path": "/cubejs-api/v1/meta", "has_auth": True}])
        provider.assert_not_awaited()

    @unittest.skipUnless(sys.platform == "win32", "Windows Jupyter Selector-loop regression")
    def test_windows_selector_uses_subprocess_capable_workers_for_both_entrypoints(self):
        with CatalogHTTPFixture() as cube:
            async def notebook_cells():
                self.assertIsInstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
                direct = await module.get_cube_catalog(cube_url=cube.url)
                bridged = module.get_cube_catalog_sync(cube_url=cube.url)
                self.assertEqual(direct["status"], "LIVE_MCP_CATALOG")
                self.assertEqual(bridged["status"], "LIVE_MCP_CATALOG")

            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
                runner.run(notebook_cells())


class CubeCatalogAsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_and_sync_catalog_entrypoints_work_in_an_active_notebook_loop(self):
        with CatalogHTTPFixture() as cube:
            direct = await module.get_cube_catalog(cube_url=cube.url)
            bridged = module.get_cube_catalog_sync(cube_url=cube.url)
        self.assertEqual(direct["model"], bridged["model"])
        self.assertEqual(len(cube.calls), 2)

    async def test_mcp_gets_a_real_stderr_handle_and_no_openai_key(self):
        from mcp.client.stdio import stdio_client as real_stdio_client
        checked = []
        secret = "fixture-parent-key-never-forwarded"

        @asynccontextmanager
        async def observed_stdio(server, *, errlog):
            self.assertGreaterEqual(errlog.fileno(), 0)
            self.assertNotIn("OPENAI_API_KEY", server.env)
            self.assertEqual(server.env["PYTHON_DOTENV_DISABLED"], "1")
            self.assertNotIn(secret, json.dumps(dict(server.env)))
            checked.append(True)
            async with real_stdio_client(server, errlog=errlog) as streams:
                yield streams

        with CatalogHTTPFixture() as cube, patch.object(sys, "stderr", io.StringIO()), \
                patch.dict(os.environ, {"OPENAI_API_KEY": secret}), \
                patch("mcp.client.stdio.stdio_client", observed_stdio):
            result = await module.get_cube_catalog(cube_url=cube.url)
        self.assertEqual(checked, [True])
        self.assertNotIn(secret, json.dumps(result))

    async def test_live_cube_failures_are_clear_without_exposing_response_bodies(self):
        secret = "fixture-error-body-not-for-the-user"
        cases = [
            (503, {"error": secret}, "Cube HTTP 503"),
            (200, {"cubes": []}, "no TicketEvents semantic model"),
        ]
        for status, metadata, expected in cases:
            with self.subTest(status=status), CatalogHTTPFixture(status=status, metadata=metadata) as cube:
                with self.assertRaisesRegex(module.NaturalLanguageError, expected) as caught:
                    await module.get_cube_catalog(cube_url=cube.url)
            self.assertNotIn(secret, str(caught.exception))

    async def test_invalid_origins_are_rejected_before_a_subprocess_or_http_call(self):
        invalid = [None, "https://localhost:14000", "http://example.com:14000",
                   "http://localhost:14000/path", "http://user:secret@localhost:14000",
                   "http://localhost:14000?key=secret", "http://localhost:14000#anchor",
                   "http://localhost", "http://localhost:0", "http://localhost:99999",
                   "http://localhost:invalid", "http://[invalid"]
        provider = AsyncMock(side_effect=AssertionError("Catalog started"))
        with patch.object(module, "_catalog_impl", provider):
            for url in invalid:
                with self.subTest(url=url), self.assertRaises(ValueError):
                    await module.get_cube_catalog(cube_url=url)
        provider.assert_not_awaited()

    async def test_catalog_timeout_is_bounded_and_actionable(self):
        async def blocked_catalog(*args):
            await asyncio.sleep(30)

        with patch.object(module, "CATALOG_TIMEOUT", 0.01), \
                patch.object(module, "_catalog_impl", blocked_catalog):
            with self.assertRaisesRegex(module.NaturalLanguageError, "catalog exceeded its time limit"):
                await module.get_cube_catalog(cube_url="http://127.0.0.1:14000")


if __name__ == "__main__":
    unittest.main()
