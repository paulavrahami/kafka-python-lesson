"""Real MCP transport tests; Cube HTTP and OpenAI responses are labeled fixtures."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import subprocess
import sys
import threading
import time
import tempfile
import textwrap
import unittest
from collections import deque
from contextlib import asynccontextmanager
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import AsyncMock, patch
from urllib.parse import parse_qs, urlsplit

WORKSHOP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSHOP))
from cube_stack.lab import BUSINESS_TITLES, DEMO_API_SECRET, MEASURES, metric_rows
from cube_stack.mcp_smoke_test import semantic_queries, tool_data, verify_mcp_sync
from cube_stack.mcp_tools import CubeReadTools
from polaris_stack.lab import expected_transform, sample_batches


def fixture_metadata():
    return {"cubes": [{
        "name": "TicketEvents", "title": BUSINESS_TITLES["TicketEvents"],
        "description": "Fixture accepted event history; no current-ticket-state reconstruction.",
        "measures": [{"name": name, "title": BUSINESS_TITLES[name],
                      "shortTitle": BUSINESS_TITLES[name], "type": "number"}
                     for name in MEASURES],
        "dimensions": [{"name": "TicketEvents.priority", "type": "string",
                        "title": BUSINESS_TITLES["TicketEvents.priority"],
                        "shortTitle": BUSINESS_TITLES["TicketEvents.priority"]},
                       {"name": "TicketEvents.status", "type": "string", "title": "סטטוס בעת האירוע"},
                       {"name": "TicketEvents.ticket_id", "type": "number", "title": "מזהה פנייה"}],
    }]}


class CubeHTTPFixture:
    """Loopback test server: deterministic Cube-shaped responses, never real data."""
    def __init__(self):
        first, second = sample_batches()
        self.records = expected_transform(first + second)
        self.calls = []
        self.load_responses = deque()
        self.metadata_redirect = None
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def send_json(self, status, data):
                raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def authorized(self):
                token = self.headers.get("Authorization", "")
                try:
                    head, payload, signature = token.split(".")
                    expected = base64.urlsafe_b64encode(hmac.new(
                        DEMO_API_SECRET.encode(), (head + "." + payload).encode(), hashlib.sha256
                    ).digest()).rstrip(b"=").decode()
                    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
                    return hmac.compare_digest(signature, expected) and claims["exp"] > time.time()
                except (ValueError, KeyError, TypeError):
                    return False

            def do_GET(self):
                path = urlsplit(self.path)
                owner.calls.append({"method": "GET", "path": path.path, "authorized": self.authorized()})
                if not self.authorized():
                    return self.send_json(403, {"error": "Fixture requires valid local demo JWT"})
                if path.path == "/cubejs-api/v1/meta":
                    if owner.metadata_redirect:
                        self.send_response(302)
                        self.send_header("Location", owner.metadata_redirect)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    return self.send_json(200, fixture_metadata())
                if path.path == "/cubejs-api/v1/sql":
                    query = json.loads(parse_qs(path.query)["query"][0])
                    values = [value for item in query.get("filters", []) for value in item["values"]]
                    return self.send_json(200, {"sql": {"sql": [
                        "SELECT COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count FROM fixture_events WHERE priority = ?",
                        values,
                    ]}})
                return self.send_json(404, {"error": "Unknown fixture endpoint"})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.calls.append({"method": "POST", "path": self.path,
                                    "authorized": self.authorized(), "body": body})
                if not self.authorized():
                    return self.send_json(403, {"error": "Fixture requires valid local demo JWT"})
                if self.path != "/cubejs-api/v1/load":
                    return self.send_json(404, {"error": "Unknown fixture endpoint"})
                if owner.load_responses:
                    return self.send_json(200, owner.load_responses.popleft())
                return self.send_json(200, {"data": owner.query_rows(body["query"]),
                                            "lastRefreshTime": "fixture-only", "usedPreAggregations": {}})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = "http://127.0.0.1:" + str(self.server.server_port)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def query_rows(self, query):
        records = list(self.records)
        for item in query.get("filters", []):
            field = item["member"].split(".")[1]
            records = [row for row in records if (row[field] in item["values"]) == (item["operator"] == "equals")]
        dimensions = query.get("dimensions", [])
        groups = {}
        for row in records:
            key = tuple(row[name.split(".")[1]] for name in dimensions)
            groups.setdefault(key, []).append(row)
        if not dimensions and not groups:
            groups[()] = []
        output = []
        for key, rows in sorted(groups.items()):
            result = dict(zip(dimensions, key))
            for measure in query["measures"]:
                count = len(rows) if measure.endswith(".event_count") else len({row["ticket_id"] for row in rows})
                result[measure] = str(count)
            output.append(result)
        return output[:query.get("limit", 100)]

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    def expected(self):
        return {"totals": metric_rows(self.records),
                "by_priority": metric_rows(self.records, by_priority=True),
                "high_priority": metric_rows(self.records, high_only=True)}


@asynccontextmanager
async def mcp_session(url):
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client
    env = {name: value for name, value in os.environ.items() if name != "OPENAI_API_KEY"}
    env["CUBE_MCP_URL"] = url
    params = StdioServerParameters(command=sys.executable, args=["-m", "cube_stack.mcp_server"],
                                  cwd=str(WORKSHOP), env=env)
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write, read_timeout_seconds=timedelta(seconds=30)) as session:
            await session.initialize()
            yield session


def final_message(answer, kind="data_answer"):
    return {"output": [{"type": "message", "role": "assistant", "content": [{
        "type": "output_text", "text": json.dumps({"answer_kind": kind, "answer_he": answer}, ensure_ascii=False),
    }]}], "usage": {"input_tokens": 20, "output_tokens": 10, "total_tokens": 30}}


def query_call(query=None):
    return {"output": [{"type": "function_call", "name": "query_metrics", "call_id": "fixture_call_1",
                         "arguments": json.dumps({"query": query or semantic_queries()["totals"]})}],
            "usage": {"input_tokens": 40, "output_tokens": 15, "total_tokens": 55}}


class CubeMCPTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_stdio_initialization_and_semantic_smoke_against_http_fixture(self):
        with CubeHTTPFixture() as cube:
            # Exercise the normal notebook entrypoint inside an already active loop.
            report = verify_mcp_sync(cube.url, cube.expected())
        self.assertEqual(report["status"], "MCP_LIVE_VERIFIED")
        self.assertEqual(report["openai_api"], "NOT_RUN")
        self.assertEqual(report["checks"]["totals"]["rows"], [{"event_count": 5, "ticket_count": 4}])
        self.assertEqual(report["checks"]["high_priority"]["rows"], [{"event_count": 3, "ticket_count": 3}])
        self.assertEqual(report["generated_sql"]["parameters"], ["high"])
        self.assertTrue(all(call["authorized"] for call in cube.calls))
        loads = [call for call in cube.calls if call["method"] == "POST"]
        self.assertEqual(len(loads), 3)
        self.assertTrue(all(call["body"]["cache"] == "no-cache" for call in loads))

    async def test_invalid_semantics_never_execute_a_cube_query(self):
        invalid = [
            {"sql": "SELECT * FROM secret"},
            {"measures": []},
            {"measures": ["TicketEvents.ticket_id"]},
            {"measures": ["TicketEvents.event_count"], "dimensions": ["TicketEvents.ticket_id"]},
            {"measures": ["TicketEvents.event_count"], "limit": 101},
            {"measures": ["TicketEvents.event_count"], "filters": [
                {"member": "TicketEvents.priority", "operator": "equals", "values": ["high OR 1=1"]}]},
        ]
        with CubeHTTPFixture() as cube:
            async with mcp_session(cube.url) as session:
                for query in invalid:
                    with self.subTest(query=query):
                        result = await session.call_tool("query_metrics", {"query": query})
                        self.assertTrue(result.isError)
            self.assertFalse(any(call["method"] == "POST" or call["path"].endswith("/sql") for call in cube.calls))

    async def test_continue_wait_retries_and_bad_cube_data_remain_tool_failures(self):
        with CubeHTTPFixture() as cube:
            cube.load_responses.append({"error": "Continue wait"})
            async with mcp_session(cube.url) as session:
                result = tool_data(await session.call_tool("query_metrics", {"query": semantic_queries()["totals"]}))
                self.assertEqual(result["attempts"], 2)
                scalar = tool_data(await session.call_tool("query_metrics", {"query": {
                    "measures": list(MEASURES), "limit": 1}}))
                self.assertFalse(scalar["limit_reached"])
                for bad in ({"error": "Denied"}, {}, {"data": [{"TicketEvents.event_count": 1.5, "TicketEvents.ticket_count": "4"}]}):
                    cube.load_responses.append(bad)
                    observed = await session.call_tool("query_metrics", {"query": semantic_queries()["totals"]})
                    self.assertTrue(observed.isError)

    async def test_cube_redirect_is_rejected_before_another_origin_receives_credentials(self):
        with CubeHTTPFixture() as cube, CubeHTTPFixture() as another_service:
            cube.metadata_redirect = another_service.url + "/cubejs-api/v1/meta"
            async with mcp_session(cube.url) as session:
                observed = await session.call_tool("get_semantic_model", {})
                self.assertTrue(observed.isError)
            self.assertEqual(len(cube.calls), 1)
            self.assertTrue(cube.calls[0]["authorized"])
            self.assertEqual(another_service.calls, [])

    async def test_scripted_openai_calls_real_mcp_and_returns_grounded_trace(self):
        from cube_stack import natural_language as module
        responses = [query_call(), final_message("יש 5 אירועים ו־4 פניות ייחודיות בהיסטוריית האירועים.")]
        secret = "fixture-api-key-not-real"
        provider = AsyncMock(side_effect=responses)
        with CubeHTTPFixture() as cube, patch.object(module, "_openai_response", provider):
            result = await module.ask_cube("כמה אירועים וכמה פניות ייחודיות יש?", cube_url=cube.url,
                                           api_key=secret, model="fixture-model")
        self.assertEqual(result["status"], "LIVE_MCP_ANSWER")
        self.assertEqual(result["mcp_transport"], "stdio")
        self.assertEqual(provider.await_count, 2)
        query_trace = [item for item in result["tool_trace"] if item["name"] == "query_metrics"]
        self.assertEqual(len(query_trace), 1)
        self.assertEqual(query_trace[0]["result"]["data"][0]["TicketEvents.ticket_count"], "4")
        self.assertNotIn(secret, json.dumps(result, ensure_ascii=False))
        for call in provider.call_args_list:
            self.assertIs(call.args[0]["store"], False)
            self.assertNotIn(secret, json.dumps(call.args[0], ensure_ascii=False))
        sent_back = provider.call_args_list[1].args[0]["input"]
        self.assertTrue(any(item.get("type") == "function_call_output" for item in sent_back))

    async def test_ungrounded_numeric_answer_is_not_exposed_as_verified(self):
        from cube_stack import natural_language as module
        provider = AsyncMock(return_value=final_message("יש 999 פניות פתוחות עכשיו."))
        with CubeHTTPFixture() as cube, patch.object(module, "_openai_response", provider):
            result = await module.ask_cube("כמה פניות יש?", cube_url=cube.url, api_key="fixture-key", model="fixture-model")
        self.assertEqual(result["status"], "INSUFFICIENT_EVIDENCE")
        self.assertNotIn("999", result["answer_he"])

    async def test_sync_notebook_entrypoint_handles_an_already_running_loop(self):
        from cube_stack import natural_language as module
        provider = AsyncMock(side_effect=[query_call(), final_message("5 אירועים, 4 פניות ייחודיות.")])
        with CubeHTTPFixture() as cube, patch.object(module, "_openai_response", provider):
            # This test itself has an active asyncio loop, like a Jupyter kernel.
            result = module.ask_cube_sync("כמה אירועים?", cube_url=cube.url,
                                          api_key="fixture-key", model="fixture-model")
        self.assertEqual(result["status"], "LIVE_MCP_ANSWER")

    async def test_openai_http_error_body_cannot_leak_the_api_key(self):
        import httpx
        from cube_stack import natural_language as module
        secret = "sk-fixture-secret-that-must-not-appear"

        def reject(request):
            self.assertEqual(str(request.url), module.RESPONSES_URL)
            self.assertEqual(request.headers["Authorization"], "Bearer " + secret)
            return httpx.Response(401, json={"error": {"message": "Incorrect API key: " + secret}})

        client = httpx.AsyncClient(transport=httpx.MockTransport(reject))
        with patch.object(httpx, "AsyncClient", return_value=client):
            with self.assertRaises(module.NaturalLanguageError) as caught:
                await module._openai_response({"model": "fixture-model", "input": "test"}, api_key=secret)
        self.assertIn("401", str(caught.exception))
        self.assertNotIn(secret, str(caught.exception))

    async def test_tool_loop_has_a_finite_model_turn_budget(self):
        from cube_stack import natural_language as module
        provider = AsyncMock(return_value=query_call())
        with CubeHTTPFixture() as cube, patch.object(module, "_openai_response", provider):
            with self.assertRaisesRegex(module.NaturalLanguageError, "No final answer after 1"):
                await module.ask_cube("כמה אירועים?", cube_url=cube.url, api_key="fixture-key",
                                      model="fixture-model", max_turns=1)
        self.assertEqual(provider.await_count, 1)


class CubeMCPBoundaryTests(unittest.TestCase):
    def test_smoke_notebook_stderr_captured_when_sdk_is_first_imported(self):
        # The SDK's default errlog captures sys.stderr at import time. A fresh
        # interpreter reproduces a notebook importing MCP before any CLI test
        # has cached a normal stderr; the MCP subprocess and HTTP are real.
        notebook_cell = textwrap.dedent("""
            import asyncio
            import inspect
            import io
            import json
            import sys

            original_stderr = sys.stderr
            notebook_stderr = io.StringIO()
            sys.stderr = notebook_stderr
            try:
                from mcp.client.stdio import stdio_client
                assert inspect.signature(stdio_client).parameters['errlog'].default is notebook_stderr
                from cube_stack.mcp_smoke_test import verify_mcp_sync

                async def run_cell():
                    # Windows Jupyter uses a Selector loop; the synchronous
                    # notebook bridge must create its Proactor worker itself.
                    if sys.platform == 'win32':
                        assert isinstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
                    return verify_mcp_sync(sys.argv[1], json.loads(sys.argv[2]))

                loop_factory = (asyncio.SelectorEventLoop if sys.platform == 'win32'
                                else asyncio.new_event_loop)
                with asyncio.Runner(loop_factory=loop_factory) as runner:
                    report = runner.run(run_cell())
                print(json.dumps(report))
            finally:
                sys.stderr = original_stderr
                notebook_stderr.close()
        """)
        env = {name: value for name, value in os.environ.items() if name != "OPENAI_API_KEY"}
        env["PYTHONIOENCODING"] = "utf-8"
        with CubeHTTPFixture() as cube:
            result = subprocess.run(
                [sys.executable, "-c", notebook_cell, cube.url, json.dumps(cube.expected())],
                cwd=str(WORKSHOP), env=env, capture_output=True,
                text=True, encoding="utf-8", timeout=60,
            )
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            report = json.loads(result.stdout)
            self.assertEqual(report["status"], "MCP_LIVE_VERIFIED")
            self.assertEqual(report["mcp_transport"], "stdio")
            self.assertEqual(report["openai_api"], "NOT_RUN")
            self.assertEqual(report["checks"]["totals"]["rows"], [{"event_count": 5, "ticket_count": 4}])
            self.assertEqual(report["generated_sql"]["parameters"], ["high"])
            self.assertTrue(all(call["authorized"] for call in cube.calls))
            self.assertEqual(len([call for call in cube.calls if call["method"] == "POST"]), 3)

    def test_endpoint_configuration_is_local_and_constructor_does_no_io(self):
        with patch("cube_stack.mcp_tools.build_opener", side_effect=AssertionError("HTTP client constructed")):
            CubeReadTools("http://127.0.0.1:14000")
            for url in ("https://example.com", "http://127.0.0.1:14000/path", "http://user:pass@localhost:14000",
                        "http://localhost.example.com", "http://127.0.0.1:14000?query=secret"):
                with self.subTest(url=url), self.assertRaises(ValueError):
                    CubeReadTools(url)

    @unittest.skipUnless(sys.platform == "win32", "Windows Jupyter Selector-loop regression")
    def test_windows_selector_loop_notebook_wrappers_use_subprocess_capable_workers(self):
        from cube_stack import natural_language as module
        provider = AsyncMock(side_effect=[query_call(), final_message("5 אירועים, 4 פניות ייחודיות.")])
        with CubeHTTPFixture() as cube, patch.object(module, "_openai_response", provider):
            async def notebook_cells():
                self.assertIsInstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
                smoke = verify_mcp_sync(cube.url, cube.expected())
                answer = module.ask_cube_sync("כמה אירועים?", cube_url=cube.url,
                                              api_key="fixture-key", model="fixture-model")
                self.assertEqual(smoke["status"], "MCP_LIVE_VERIFIED")
                self.assertEqual(answer["status"], "LIVE_MCP_ANSWER")

            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
                runner.run(notebook_cells())


class CubeRestartTests(unittest.TestCase):
    def test_offline_restart_and_invalid_port_do_not_touch_docker_or_sockets(self):
        from cube_stack import startup
        with patch.dict(os.environ, {"CUBE_LAB_API_PORT": "14500"}), \
                patch.object(startup, "_run", side_effect=AssertionError("Docker called")), \
                patch.object(startup, "prepare_restart", side_effect=AssertionError("Base restart called")), \
                patch.object(startup, "_published_ports", side_effect=AssertionError("Docker ports inspected")), \
                patch.object(startup, "_choose_ports", side_effect=AssertionError("Ports probed")), \
                patch("socket.socket", side_effect=AssertionError("Socket opened")):
            report = startup.prepare_cube_restart(live=False)
            self.assertEqual(report["status"], "OFFLINE_PLAN")
            self.assertEqual(report["cube_port"], 14500)
            self.assertFalse(report["ports_checked"])
            self.assertFalse(report["volumes_deleted"])
            for invalid in ("no-port", "0", "65536"):
                with self.subTest(port=invalid), patch.dict(os.environ, {"CUBE_LAB_API_PORT": invalid}):
                    with self.assertRaisesRegex(ValueError, "CUBE_LAB_API_PORT"):
                        startup.prepare_cube_restart(live=True)

    def test_live_restart_is_scoped_and_preserves_base_ports_before_cube_construction(self):
        from cube_stack import startup
        from cube_stack.lab import CUBE_PROJECT, CubeDorisLab
        order = []

        def cube_down(args, log_path, *, timeout):
            order.append("cube_down")
            self.assertEqual(args[:4], ["docker", "compose", "--project-name", CUBE_PROJECT])
            self.assertEqual(args[-2:], ["down", "--remove-orphans"])
            self.assertNotIn("-v", args)
            self.assertNotIn("--volumes", args)
            self.assertEqual(Path(args[5]), WORKSHOP / "cube_stack" / "compose.yaml")

        def base_restart(**kwargs):
            self.assertEqual(order, ["cube_down"])
            order.append("base_restart")
            self.assertIs(kwargs["live"], True)
            self.assertIs(kwargs["restart"], True)
            os.environ["POLARIS_FLINK_PORT"] = "14000"
            return {"ports": {"flink": 14000, "doris_mysql": 19030}}

        def choose_ports(requested, occupied):
            self.assertEqual(order, ["cube_down", "base_restart"])
            self.assertEqual(requested, {"cube": 14000})
            self.assertEqual(occupied, {14000, 19030, 14002})
            return {"cube": 14001}

        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"CUBE_LAB_API_PORT": "14000"}), \
                patch.object(startup, "_run", side_effect=cube_down), \
                patch.object(startup, "prepare_restart", side_effect=base_restart), \
                patch.object(startup, "_published_ports", return_value={14002}), \
                patch.object(startup, "_choose_ports", side_effect=choose_ports):
            report = startup.prepare_cube_restart(live=True, output_dir=Path(folder) / "restart")
            self.assertEqual(report["status"], "READY_TO_START")
            self.assertFalse(report["volumes_deleted"])
            self.assertEqual(os.environ["CUBE_LAB_API_PORT"], "14001")
            lab = CubeDorisLab(live=False, run_id="restart_test", output_dir=Path(folder) / "lab")
            self.assertEqual(lab.cube_url, "http://127.0.0.1:14001")
            self.assertEqual(lab.base.config["flink_url"], "http://127.0.0.1:14000")

    def test_failed_cube_stop_does_not_restart_base_or_replace_port(self):
        from cube_stack import startup
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {"CUBE_LAB_API_PORT": "14000"}), \
                patch.object(startup, "_run", side_effect=RuntimeError("Docker is unavailable; see startup.log")), \
                patch.object(startup, "prepare_restart") as base:
            with self.assertRaisesRegex(RuntimeError, "Docker is unavailable"):
                startup.prepare_cube_restart(live=True, output_dir=folder)
            base.assert_not_called()
            self.assertEqual(os.environ["CUBE_LAB_API_PORT"], "14000")


if __name__ == "__main__":
    unittest.main()
