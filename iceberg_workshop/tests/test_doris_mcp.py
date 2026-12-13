"""MCP protocol/SDK tests with an explicitly labeled SQLite data fixture.

The subprocess uses Apache Doris's actual MCP protocol boundary and catalog
schemas. Its data handlers are fixtures, not a Doris deployment. The separate
Docker smoke test is responsible for claiming live Doris integration.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import sqlite3
import sys
import tempfile
import threading
import unittest
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

QUERY_TOOL = "doris_query_execute_query"
SCHEMA_TOOL = "doris_catalog_get_table_context"
TABLE = "`lake`.`lab_fixture`.`ticket_events`"


def fixture_config():
    from doris_mcp_lab.bridge import MCPConfig
    return MCPConfig(host="127.0.0.1", port=19030, user="mcp_fixture",
                     password="fixture-doris-password", catalog="lake",
                     database="lab_fixture", table="ticket_events")


def fixture_rows():
    from polaris_stack.lab import expected_transform, sample_batches
    first, second = sample_batches()
    return expected_transform(first + second)


def query_sql():
    return f"SELECT COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count FROM {TABLE}"


def response_output(output):
    return {"id": "resp_fixture", "object": "response", "created_at": 1,
            "model": "fixture-model", "status": "completed", "output": output,
            "usage": {"input_tokens": 20, "output_tokens": 10, "total_tokens": 30}}


def query_call(sql=None):
    return response_output([{"id": "fc_fixture", "type": "function_call",
        "call_id": "call_fixture", "name": QUERY_TOOL,
        "arguments": json.dumps({"sql": sql or query_sql()}), "status": "completed"}])


def final_message(text="יש 5 אירועים ו־4 פניות ייחודיות בהיסטוריה.", kind="data_answer"):
    return response_output([{"id": "msg_fixture", "type": "message", "role": "assistant",
        "status": "completed", "content": [{"type": "output_text", "annotations": [],
            "text": json.dumps({"answer_kind": kind, "answer_he": text}, ensure_ascii=False)}]}])


async def native_table_listing(arguments, rows):
    """Use official metadata handling/normalization; only DB rows are fixtures."""
    from doris_mcp_server.tools.catalog_handlers import CatalogToolHandlersMixin
    from doris_mcp_server.tools.domain_catalog import DORIS_DOMAIN_CATALOG
    from doris_mcp_server.tools.domain_dispatcher import DomainDispatcher, _adapt_arguments
    from doris_mcp_server.utils.catalog_metadata import DorisCatalogMetadataReader
    statements = []

    async def execute_query(session_id, sql, params, auth_context):
        statements.append(sql)
        return SimpleNamespace(data=rows)

    async def unused_handler(*args, **kwargs):
        raise AssertionError("An unrelated official handler must not execute in this fixture")

    class Owner(CatalogToolHandlersMixin):
        @staticmethod
        def _required_string(values, name):
            return values[name]

    owner = Owner()
    owner.catalog_metadata = DorisCatalogMetadataReader(SimpleNamespace(execute_query=execute_query))
    for migration in DORIS_DOMAIN_CATALOG.legacy_migrations:
        if not callable(getattr(owner, migration.legacy_handler_name, None)):
            setattr(owner, migration.legacy_handler_name, unused_handler)
    dispatcher = DomainDispatcher(owner, None)
    child = next(child for domain in DORIS_DOMAIN_CATALOG.domains if domain.name == "doris_catalog"
                 for child in domain.children if child.name == "list_tables")
    adapted, warnings = _adapt_arguments("adapt:catalog_object_names", arguments)
    raw = await owner._get_db_table_list_tool(adapted)
    return dispatcher._normalize_child_result(child, raw, arguments, warnings), statements


@contextmanager
def fixture_transport(case="normal"):
    """Replace only the subprocess command; retain bridge environment/transport."""
    from doris_mcp_lab import bridge
    original = bridge.server_parameters
    launched = []

    def parameters(config):
        params = original(config)
        launched.append(params)
        return params.model_copy(update={"command": sys.executable,
            "args": [str(Path(__file__).resolve()), "--fixture-server", case],
            "cwd": str(WORKSHOP)})

    with patch.object(bridge, "server_parameters", side_effect=parameters):
        yield launched


@contextmanager
def scripted_openai(responses, *, secret="fixture-openai-key", http_status=200):
    """Exercise the official OpenAI SDK with an in-memory HTTP transport."""
    from openai import AsyncOpenAI
    import httpx2
    from doris_mcp_lab import natural_language
    requests = []
    replies = iter(responses)

    def handler(request):
        if str(request.url) != "https://api.openai.com/v1/responses":
            raise AssertionError("Unexpected provider endpoint")
        if request.headers.get("Authorization") != "Bearer " + secret:
            raise AssertionError("SDK omitted the test API credential")
        payload = json.loads(request.content)
        requests.append(payload)
        return httpx2.Response(http_status, json=next(replies))

    def factory(key):
        if key != secret:
            raise AssertionError("Unexpected provider key")
        return AsyncOpenAI(api_key=key, base_url="https://api.openai.com/v1", max_retries=0,
            http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(handler), follow_redirects=False, trust_env=False))

    with patch.object(natural_language, "_create_openai_client", side_effect=factory):
        yield requests


class _FixtureManagers:
    """Data-only fixture under the official protocol factory and schemas."""
    def __init__(self, case):
        self.case = case
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.execute("CREATE TABLE ticket_events(event_id INTEGER, ticket_id INTEGER, event_time_ms INTEGER, status TEXT, priority TEXT)")
        self.db.executemany("INSERT INTO ticket_events VALUES (:event_id,:ticket_id,:event_time_ms,:status,:priority)", fixture_rows())

    async def list_tools(self):
        from mcp.types import Tool, ToolAnnotations
        from doris_mcp_server.tools.domain_catalog import DORIS_DOMAIN_CATALOG
        from doris_mcp_server.tools.domain_dispatcher import _execution_output_schema, formal_flat_name
        names = {QUERY_TOOL, SCHEMA_TOOL, "doris_catalog_list_tables", "doris_query_explain_query"}
        tools = []
        for domain in DORIS_DOMAIN_CATALOG.domains:
            for child in domain.children:
                name = formal_flat_name(domain.name, child.name)
                if name in names:
                    wire = child.to_wire()
                    tools.append(Tool(name=name, description="FIXTURE: " + child.canonical_description,
                        input_schema=wire["input_schema"], output_schema=_execution_output_schema(wire["output_schema"]),
                        annotations=ToolAnnotations(read_only_hint=True, destructive_hint=False)))
        return tools

    async def list_resources(self):
        return []

    async def list_prompts(self):
        return []

    async def call_tool(self, name, arguments):
        from doris_mcp_server.utils.query_runtime import ReadOnlySQLGuard, QueryRuntimeFailure
        domain = "doris_query" if name.startswith("doris_query_") else "doris_catalog"
        child = name[len(domain) + 1:]
        base = {"mode": "result", "domain": domain, "child_tool": child,
                "manifest_version": "fixture-1", "metadata": {
                    "request_id": "fixture-request", "duration_ms": 0.0,
                    "source": "fixture", "truncated": False}, "warnings": ["Fixture data; not a live Doris cluster"]}
        if name == SCHEMA_TOOL:
            if self.case == "schema-error":
                return json.dumps({"mode": "error", "domain": domain, "child_tool": child,
                    "manifest_version": "fixture-1", "error": {"code": "CHILD_EXECUTION_FAILED",
                        "message": "Schema unavailable fixture-doris-password sk-fixture-openai-secret",
                        "retryable": False, "details": {"reason_code": "DORIS_VERSION_UNKNOWN"}}})
            data = {"schema": {"status": "success", "source": "fixture",
                "data": {"catalog": "lake", "database": "lab_fixture", "table": "ticket_events",
                    "columns": [{"column_name": field, "data_type": typ} for field, typ in (
                        ("event_id", "BIGINT"), ("ticket_id", "BIGINT"), ("event_time_ms", "BIGINT"),
                        ("status", "VARCHAR"), ("priority", "VARCHAR"))]}, "warnings": []}}
            child_result = {"status": "success", "data": data, "metadata": {}, "warnings": [], "evidence": []}
        elif name == "doris_catalog_list_tables":
            if self.case == "tables-error":
                return json.dumps({"mode": "error", "domain": domain, "child_tool": child,
                    "manifest_version": "fixture-1", "error": {"code": "CHILD_EXECUTION_FAILED",
                        "message": "Catalog denied fixture-doris-password",
                        "retryable": False, "details": {"reason_code": "CATALOG_ACCESS_DENIED"}}})
            rows = [] if self.case == "missing-table" else [
                {"Tables_in_lab_fixture": "ticket_events", "Table_type": "BASE TABLE"}]
            child_result, _ = await native_table_listing(arguments, rows)
        else:
            sql = arguments["sql"]
            try:
                ReadOnlySQLGuard.validate(sql)
            except QueryRuntimeFailure as exc:
                return json.dumps({"mode": "error", "domain": domain, "child_tool": child,
                    "manifest_version": "fixture-1", "error": {"code": "CHILD_ARGUMENTS_INVALID",
                        "message": str(exc), "retryable": False,
                        "details": {"reason_code": exc.reason_code, "status_code": exc.status_code}}})
            if name == "doris_query_explain_query":
                child_result = {"status": "success", "data": {"plan": "Fixture aggregation plan"},
                                "metadata": {}, "warnings": [], "evidence": []}
            else:
                sql = sql.replace(TABLE, "ticket_events")
                sql = re.sub(r"%\(([A-Za-z_][A-Za-z_0-9]*)\)s", r":\1", sql)
                cursor = self.db.execute(sql, arguments.get("parameters") or {})
                rows = [dict(row) for row in cursor.fetchall()]
                limit = arguments.get("max_rows", 100)
                truncated = self.case == "truncated" or len(rows) > limit
                if self.case == "query-error":
                    return json.dumps({"mode": "error", "domain": domain, "child_tool": child,
                        "manifest_version": "fixture-1", "error": {"code": "CHILD_EXECUTION_FAILED",
                            "message": "Fixture query failed", "retryable": False, "details": {}}})
                child_result = {"status": "success", "data": {"columns": [{"name": item[0]} for item in cursor.description],
                    "rows": rows[:limit], "row_count": len(rows[:limit]), "truncated": truncated}, "metadata": {}, "warnings": []}
        base["data"] = child_result
        return json.dumps(base, ensure_ascii=False)


async def _fixture_server(case):
    from doris_mcp_server.protocol import create_doris_mcp_server
    from mcp.server.stdio import stdio_server
    if os.getenv("OPENAI_API_KEY"):
        raise RuntimeError("OpenAI key leaked into the test MCP child")
    managers = _FixtureManagers(case)
    server = create_doris_mcp_server(resources_manager=managers, tools_manager=managers,
        prompts_manager=managers, name="doris-mcp-server-fixture", version="1.0.0",
        logger=logging.getLogger("doris-fixture"))
    async with stdio_server() as (read, write):
        await server.run(read, write, server.create_initialization_options())


class DorisProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def test_inspect_fixture_compatibility_and_schema_error_evidence(self):
        from doris_mcp_lab.bridge import DorisMCPError, inspect_server
        with fixture_transport():
            result = await inspect_server(fixture_config())
        self.assertEqual(result["server_compatibility"]["status"], "NOT_APPLIED")
        self.assertEqual(result["server"]["name"], "doris-mcp-server-fixture")
        with fixture_transport("schema-error"):
            with self.assertRaises(DorisMCPError) as caught:
                await inspect_server(fixture_config())
        message = str(caught.exception)
        self.assertIn("MCP connected, but the workshop table schema could not be read", message)
        self.assertIn("DORIS_VERSION_UNKNOWN", message)
        self.assertIn("NOT_APPLIED", message)
        self.assertIn(SCHEMA_TOOL, message)
        self.assertIn('"database": "lab_fixture"', message)
        self.assertNotIn(fixture_config().password, message)
        self.assertNotIn("sk-fixture-openai-secret", message)

    async def test_native_catalog_listing_shape_preserves_scope_and_exact_filter(self):
        result, statements = await native_table_listing(
            {"catalog": "lake", "database": "lab_fixture", "pattern": "ticket_events"},
            [{"Tables_in_lab_fixture": "ticket_events", "Table_type": "BASE TABLE"},
             {"Tables_in_lab_fixture": "unrelated_table", "Table_type": "BASE TABLE"}])
        self.assertEqual(statements, ["SHOW FULL TABLES FROM `lake`.`lab_fixture`"])
        self.assertEqual(result["status"], "success")
        self.assertEqual(result["data"]["items"], [{
            "name": "ticket_events", "type": "table", "raw_type": "BASE TABLE",
            "catalog": "lake", "database": "lab_fixture", "storage_format": "",
            "inverted_index_storage_format": ""}])
        self.assertFalse(result["data"]["truncated"])
        self.assertIsNone(result["data"]["next_cursor"])

    async def test_smoke_catalog_failures_keep_native_reason_and_redact_secrets(self):
        from doris_mcp_lab.bridge import DorisMCPError
        from doris_mcp_lab.lab import metric_rows
        from doris_mcp_lab.smoke_test import verify_mcp_sync
        records = fixture_rows()
        expected = {"totals": metric_rows(records), "by_priority": metric_rows(records, by_priority=True),
                    "high_priority": metric_rows(records, high_only=True)}
        for case, evidence in (("tables-error", "CATALOG_ACCESS_DENIED"), ("missing-table", '"items": []')):
            with self.subTest(case=case), fixture_transport(case):
                with self.assertRaises(DorisMCPError) as caught:
                    verify_mcp_sync(fixture_config(), expected)
            message = str(caught.exception)
            self.assertIn("Sanitized MCP evidence:", message)
            self.assertIn(evidence, message)
            self.assertIn("doris_catalog_list_tables", message)
            self.assertIn('"database": "lab_fixture"', message)
            self.assertNotIn(fixture_config().password, message)

    async def test_official_protocol_and_query_schema_over_stdio_fixture(self):
        from doris_mcp_lab.bridge import connect
        with fixture_transport():
            async with connect(fixture_config()) as bridge:
                self.assertIn(QUERY_TOOL, bridge.all_tool_names)
                schema = await bridge.schema()
                self.assertFalse(schema["is_error"])
                self.assertIn("ticket_id", json.dumps(schema))
                result = await bridge.query(query_sql())
                self.assertFalse(result["is_error"])
                self.assertTrue(result["query_evidence"])
                self.assertEqual(result["data"]["rows"], [{"event_count": 5, "ticket_count": 4}])
                raw = await bridge.session.call_tool(QUERY_TOOL, {"sql": f"DELETE FROM {TABLE} WHERE 1=0",
                    "catalog": "lake", "database": "lab_fixture"})
                serialized = raw.model_dump_json()
                self.assertIn("QUERY_READ_ONLY_VIOLATION", serialized)

    async def test_smoke_verifier_checks_exact_rows_schema_and_native_guard(self):
        from doris_mcp_lab.lab import metric_rows
        from doris_mcp_lab.smoke_test import verify_mcp_sync
        records = fixture_rows()
        expected = {"totals": metric_rows(records), "by_priority": metric_rows(records, by_priority=True),
                    "high_priority": metric_rows(records, high_only=True)}
        with fixture_transport():
            result = verify_mcp_sync(fixture_config(), expected)
        self.assertEqual(result["status"], "MCP_PROTOCOL_VERIFIED_NOT_LIVE")
        # This is explicitly fixture provenance; only the Docker CI runs the
        # complete official server process against actual Doris storage.
        self.assertTrue(result["server_info"]["name"].endswith("fixture"))
        self.assertTrue(result["server_write_rejected"])
        self.assertEqual(result["openai_api"], "NOT_RUN")
        self.assertEqual(result["checks"]["totals"]["rows"], [{"event_count": 5, "ticket_count": 4}])

    async def test_sdk_tool_loop_uses_real_mcp_and_excludes_both_credentials(self):
        from doris_mcp_lab import natural_language
        secret = "fixture-openai-key"
        with patch.dict(os.environ, {"OPENAI_API_KEY": secret}), fixture_transport() as launched:
            with scripted_openai([query_call(), final_message()], secret=secret) as requests:
                result = await natural_language.ask_doris("כמה אירועים ופניות ייחודיות יש?", config=fixture_config(),
                                                          api_key=secret, model="fixture-model")
        self.assertEqual(result["status"], "LIVE_MCP_ANSWER")
        self.assertEqual(result["llm_requests"], 2)
        self.assertEqual(result["usage"]["total_tokens"], 60)
        serialized = json.dumps(result, ensure_ascii=False)
        self.assertNotIn(secret, serialized)
        self.assertNotIn(fixture_config().password, serialized)
        self.assertEqual(len(launched), 1)
        self.assertEqual(launched[0].command, sys.executable)
        self.assertEqual(launched[0].args, [str((WORKSHOP / "doris_mcp_lab" / "server_launcher.py").resolve()),
                                          "--transport", "stdio"])
        self.assertNotIn("OPENAI_API_KEY", launched[0].env)
        self.assertNotIn("SERVER_NAME", launched[0].env)
        for request in requests:
            self.assertIs(request["store"], False)
            self.assertEqual(request["include"], ["reasoning.encrypted_content"])
            self.assertNotIn(secret, json.dumps(request))
            self.assertNotIn(fixture_config().password, json.dumps(request))
        self.assertTrue(any(item.get("type") == "function_call_output" for item in requests[1]["input"]))

    async def test_failed_or_truncated_queries_cannot_ground_numeric_answers(self):
        from doris_mcp_lab import natural_language
        for case in ("query-error", "truncated"):
            with self.subTest(case=case), fixture_transport(case), scripted_openai([query_call(), final_message("999 פניות")]):
                result = await natural_language.ask_doris("כמה פניות?", config=fixture_config(),
                                                          api_key="fixture-openai-key", model="fixture-model")
                self.assertEqual(result["status"], "INSUFFICIENT_EVIDENCE")
                self.assertNotIn("999", result["answer_he"])

    async def test_no_query_and_model_explanation_are_distinguished(self):
        from doris_mcp_lab import natural_language
        for kind, expected in (("data_answer", "INSUFFICIENT_EVIDENCE"), ("model_explanation", "MODEL_EXPLANATION_ONLY")):
            with self.subTest(kind=kind), fixture_transport(), scripted_openai([final_message("Fixture explanation", kind)]):
                result = await natural_language.ask_doris("מה משמעות פנייה?", config=fixture_config(),
                                                          api_key="fixture-openai-key", model="fixture-model")
                self.assertEqual(result["status"], expected)

    async def test_sdk_http_error_is_redacted_and_not_retried(self):
        from doris_mcp_lab import natural_language
        secret = "sk-fixture-secret-not-real"
        with scripted_openai([{"error": {"message": "Invalid key: " + secret}}], secret=secret, http_status=401) as requests:
            async with natural_language._create_openai_client(secret) as client:
                with self.assertRaises(natural_language.NaturalLanguageError) as caught:
                    await natural_language._openai_response(client, {"model": "fixture-model", "input": "test"})
        self.assertIn("401", str(caught.exception))
        self.assertNotIn(secret, str(caught.exception))
        self.assertEqual(len(requests), 1)

    async def test_model_turn_budget_stops_repeated_tool_requests(self):
        from doris_mcp_lab import natural_language
        with fixture_transport(), scripted_openai([query_call()]) as requests:
            with self.assertRaisesRegex(natural_language.NaturalLanguageError, "No final answer after 1"):
                await natural_language.ask_doris("כמה אירועים?", config=fixture_config(),
                    api_key="fixture-openai-key", model="fixture-model", max_turns=1)
        self.assertEqual(len(requests), 1)

    async def test_sync_entrypoint_works_inside_a_running_notebook_loop(self):
        from doris_mcp_lab import natural_language
        with fixture_transport(), scripted_openai([query_call(), final_message()]):
            result = natural_language.ask_doris_sync("כמה אירועים?", config=fixture_config(),
                                                    api_key="fixture-openai-key", model="fixture-model")
        self.assertEqual(result["status"], "LIVE_MCP_ANSWER")


class DorisBoundaryTests(unittest.TestCase):
    def test_scope_and_credentials_are_checked_before_io(self):
        from doris_mcp_lab import bridge, natural_language
        config = fixture_config()
        with patch.object(bridge, "connect", side_effect=AssertionError("Unexpected MCP process")), \
             patch.object(natural_language, "_create_openai_client", side_effect=AssertionError("Unexpected SDK client")):
            with self.assertRaises(natural_language.NaturalLanguageError):
                natural_language.ask_doris_sync("כמה אירועים?", config=config, api_key="")
        self.assertNotIn(config.password, repr(config))
        self.assertNotIn(config.password, json.dumps(config.public_context()))

    def test_only_one_scoped_table_select_reaches_the_transport(self):
        from doris_mcp_lab.bridge import validate_sql, MCPConfig
        config = fixture_config()
        for sql in ("SELECT 999 AS event_count", f"SELECT 999 AS event_count FROM {TABLE}",
                    f"DELETE FROM {TABLE} WHERE 1=0",
                    "SELECT * FROM lake.other_namespace.ticket_events",
                    "SELECT * FROM other_catalog.lab_fixture.ticket_events",
                    f"SELECT * FROM {TABLE}; SELECT 1",
                    f"SELECT * FROM {TABLE} UNION SELECT * FROM {TABLE}",
                    f"SELECT * FROM {TABLE} t JOIN {TABLE} s ON t.ticket_id=s.ticket_id"):
            with self.subTest(sql=sql), self.assertRaises(ValueError):
                validate_sql(sql, config)
        for settings in ({"host": "example.com"}, {"user": "root"}, {"database": "lab_fixture;DROP"}, {"port": True}):
            values = {"host": "127.0.0.1", "port": 19030, "user": "mcp_fixture", "password": "fixture",
                      "catalog": "lake", "database": "lab_fixture", "table": "ticket_events", **settings}
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                MCPConfig(**values)

    @unittest.skipUnless(sys.platform == "win32", "Windows Selector event-loop regression")
    def test_windows_selector_loop_uses_subprocess_capable_worker(self):
        from doris_mcp_lab import natural_language
        from doris_mcp_lab.lab import metric_rows
        from doris_mcp_lab.smoke_test import verify_mcp_sync
        records = fixture_rows()
        expected = {"totals": metric_rows(records), "by_priority": metric_rows(records, by_priority=True),
                    "high_priority": metric_rows(records, high_only=True)}
        with fixture_transport(), scripted_openai([query_call(), final_message()]):
            async def notebook_cell():
                self.assertIsInstance(asyncio.get_running_loop(), asyncio.SelectorEventLoop)
                report = verify_mcp_sync(fixture_config(), expected)
                self.assertEqual(report["status"], "MCP_PROTOCOL_VERIFIED_NOT_LIVE")
                result = natural_language.ask_doris_sync("כמה אירועים?", config=fixture_config(),
                    api_key="fixture-openai-key", model="fixture-model")
                self.assertEqual(result["status"], "LIVE_MCP_ANSWER")
            with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
                runner.run(notebook_cell())


class DorisLabTests(unittest.TestCase):
    def test_reader_admin_uses_bound_mysql_parameters_and_never_http(self):
        from doris_mcp_lab.lab import DorisMcpLab
        with tempfile.TemporaryDirectory() as temporary, patch("pymysql.connect") as mysql:
            lab = DorisMcpLab(live=True, run_id="fixture", output_dir=Path(temporary))
            lab._baselines["batch1"] = {"snapshot_id": 1}
            cursor = mysql.return_value.__enter__.return_value.cursor.return_value.__enter__.return_value
            with patch.object(lab.base, "doris_query", side_effect=AssertionError("Credential SQL reached HTTP")), \
                 patch("doris_mcp_lab.lab.http", side_effect=AssertionError("HTTP called")), \
                 patch("polaris_stack.lab.http", side_effect=AssertionError("HTTP called")), \
                 patch.object(lab.base, "cleanup", return_value={"status": "fixture-cleanup"}):
                result = lab.prepare_mcp_account()
                self.assertEqual(result["status"], "LIVE_READER_CREATED")
                self.assertTrue(lab._reader_created)
                lab.cleanup()
            calls = cursor.execute.call_args_list
            self.assertEqual(len(calls), 3)
            create_sql, create_parameters = calls[0].args
            self.assertEqual(create_parameters, (lab.reader_user, lab._reader_password))
            self.assertNotIn(lab._reader_password, create_sql)
            self.assertEqual(calls[1].args, (
                f"GRANT SELECT_PRIV ON {lab.qualified_table} TO %s@'%%'", (lab.reader_user,)))
            self.assertEqual(calls[2].args, ("DROP USER %s@'%%'", (lab.reader_user,)))
            self.assertFalse(lab._reader_created)
            host, port = lab.base.config["doris_mysql"].rsplit(":", 1)
            for connection in mysql.call_args_list:
                self.assertEqual((connection.kwargs["host"], connection.kwargs["port"]), (host, int(port)))
            self.assertNotIn(lab._reader_password, json.dumps(result))
            self.assertNotIn(lab._reader_password,
                "".join(path.read_text() for path in Path(temporary).rglob("*.json")))

    def test_diagnostics_redacts_reader_password_even_when_collection_fails(self):
        from doris_mcp_lab.lab import DorisMcpLab
        with tempfile.TemporaryDirectory() as temporary:
            lab = DorisMcpLab(live=True, run_id="fixture", output_dir=Path(temporary))
            log = Path(temporary) / "fe.log"
            for fails in (False, True):
                def collect():
                    log.write_text("FE log: " + lab._reader_password + " useful error", encoding="utf-8")
                    if fails:
                        raise RuntimeError("Fixture diagnostic collection failed")
                    return {"log": str(log)}
                with self.subTest(fails=fails), patch.object(lab.base, "diagnostics", side_effect=collect):
                    if fails:
                        with self.assertRaisesRegex(RuntimeError, "Fixture diagnostic"):
                            lab.diagnostics()
                    else:
                        self.assertEqual(lab.diagnostics(), {"log": str(log)})
                contents = log.read_text(encoding="utf-8")
                self.assertNotIn(lab._reader_password, contents)
                self.assertIn("[REDACTED]", contents)
                self.assertIn("useful error", contents)

    def test_offline_lab_stages_and_cleanup_perform_no_network_or_process_work(self):
        from doris_mcp_lab.lab import DorisMcpLab
        with tempfile.TemporaryDirectory() as temporary, \
             patch("subprocess.run", side_effect=AssertionError("Docker launched")), \
             patch("doris_mcp_lab.lab.http", side_effect=AssertionError("Network called")), \
             patch("polaris_stack.lab.http", side_effect=AssertionError("Network called")):
            lab = DorisMcpLab(live=False, run_id="fixture", output_dir=Path(temporary))
            self.assertEqual(lab.prepare_base()["status"], "SKIPPED_LIVE")
            self.assertEqual(lab.publish_batch("batch1")["status"], "SKIPPED_LIVE")
            self.assertEqual(lab.compare_base("batch1")["status"], "SKIPPED_LIVE")
            self.assertEqual(lab.prepare_mcp_account()["status"], "SKIPPED_LIVE")
            self.assertEqual(lab.cleanup()["status"], "SKIPPED_LIVE")
            self.assertEqual(lab.report()["status"], "OFFLINE_ONLY")
            self.assertEqual(lab.expected_metrics("batch2")["totals"], [{"event_count": 5, "ticket_count": 4}])
            self.assertNotIn(lab._reader_password, "".join(p.read_text() for p in Path(temporary).rglob("*.json")))

    def test_report_cannot_be_completed_by_a_status_string_or_stale_snapshot(self):
        from doris_mcp_lab.lab import DorisMcpLab
        with tempfile.TemporaryDirectory() as temporary:
            lab = DorisMcpLab(live=True, run_id="fixture", output_dir=Path(temporary))
            lab._prepared = True
            with self.assertRaisesRegex(RuntimeError, "Verify batch1"):
                lab.publish_batch("batch2")
            lab._baselines = {"batch1": {"snapshot_id": 1}, "batch2": {"snapshot_id": 1}}
            with self.assertRaises(AssertionError):
                lab.record_mcp("batch1", {"status": "MCP_LIVE_VERIFIED", "checks": {}})
            for batch in ("batch1", "batch2"):
                lab.record_mcp(batch, {"status": "MCP_LIVE_VERIFIED", "checks": {
                    name: {"rows": rows} for name, rows in lab.expected_metrics(batch).items()}})
            self.assertEqual(lab.report()["status"], "LIVE_INCOMPLETE")
            lab._baselines["batch2"]["snapshot_id"] = 2
            self.assertEqual(lab.report()["status"], "LIVE_DORIS_MCP_VERIFIED")


class DorisWidgetTests(unittest.IsolatedAsyncioTestCase):
    async def test_widgets_are_offline_on_creation_and_hide_credentials_in_state(self):
        import ipywidgets as widgets
        from doris_mcp_lab import chat_ui
        secret = "fixture-widget-openai-key"
        config = fixture_config()
        started, finish = threading.Event(), threading.Event()

        def provider(*args, **kwargs):
            started.set()
            if not finish.wait(timeout=5):
                raise RuntimeError("Fixture provider was not released")
            return {"status": "LIVE_MCP_ANSWER", "model": "fixture-model",
                    "answer_he": '<script>fixture</script> ' + secret + config.password,
                    "query_evidence_available": True,
                    "tool_trace": [{"data": ["<b>fixture</b>", secret, config.password]}]}

        with patch.object(chat_ui, "ask_doris_sync", side_effect=provider) as client:
            panel = chat_ui.create_chat_interface(config=config, api_key=secret, model="fixture-model")
            empty = chat_ui.create_chat_interface(config=config, api_key="")
            client.assert_not_called()
            self.assertTrue(empty.children[3].children[0].disabled)
            serialized = json.dumps(widgets.Widget.get_manager_state(), ensure_ascii=False)
            self.assertNotIn(secret, serialized)
            self.assertNotIn(config.password, serialized)
            button = panel.children[3].children[0]
            try:
                button.click()
                button.click()
                self.assertTrue(button.disabled)
                self.assertTrue(await asyncio.to_thread(started.wait, 5))
                finish.set()
                async with asyncio.timeout(5):
                    while button.disabled:
                        await asyncio.sleep(0.01)
                self.assertEqual(client.call_count, 1)
                self.assertIn("&lt;script&gt;", panel.children[5].value)
                self.assertNotIn("<script>", panel.children[5].value)
                self.assertIn("[REDACTED]", panel.children[5].value)
                self.assertIn("&lt;b&gt;", panel.children[6].children[0].value)
                serialized = json.dumps(widgets.Widget.get_manager_state(), ensure_ascii=False)
                self.assertNotIn(secret, serialized)
                self.assertNotIn(config.password, serialized)
            finally:
                finish.set()
                panel.close()
                empty.close()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--fixture-server":
        logging.basicConfig(level=logging.ERROR)
        asyncio.run(_fixture_server(sys.argv[2] if len(sys.argv) > 2 else "normal"))
    else:
        unittest.main()
