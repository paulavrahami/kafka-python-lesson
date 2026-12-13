"""Verify the official Doris MCP server against live workshop data.

No OpenAI request is made here. The CLI is offline unless --live is passed.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))


def metric_queries(config):
    measures = "COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count"
    return {
        "totals": f"SELECT {measures} FROM {config.qualified_table}",
        "by_priority": f"SELECT priority, {measures} FROM {config.qualified_table} GROUP BY priority ORDER BY priority",
        "high_priority": f"SELECT {measures} FROM {config.qualified_table} WHERE priority = 'high'",
    }


def _metric_rows(data, *, grouped=False):
    if (not isinstance(data, dict) or data.get("truncated") is not False
            or not isinstance(data.get("rows"), list)):
        raise AssertionError("MCP did not return complete metric rows")
    rows = data["rows"]
    if data.get("row_count") != len(rows) or not grouped and len(rows) != 1:
        raise AssertionError("MCP metric row count is inconsistent")
    fields = {"event_count", "ticket_count"} | ({"priority"} if grouped else set())
    normalized = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != fields:
            raise AssertionError("MCP metric result has unexpected columns")
        clean = {}
        for member in ("event_count", "ticket_count"):
            value = row[member]
            if not (type(value) is int and value >= 0 or
                    isinstance(value, str) and value.isascii() and value.isdigit()):
                raise AssertionError("MCP counts must be exact non-negative integers")
            clean[member] = int(value)
        if grouped:
            if row["priority"] not in {"low", "medium", "high"}:
                raise AssertionError("MCP returned an unknown priority")
            clean["priority"] = row["priority"]
        normalized.append(clean)
    if grouped:
        if len({row["priority"] for row in normalized}) != len(normalized):
            raise AssertionError("MCP returned duplicate aggregate groups")
        normalized.sort(key=lambda row: row["priority"])
    return normalized


def _verification_failure(config, message, **evidence):
    """Keep native tool errors reviewable without printing connection secrets."""
    from doris_mcp_lab.bridge import redact
    details = {"configuration": config.public_context(), **evidence}
    serialized = json.dumps(redact(details, config), ensure_ascii=False, default=str)
    if os.getenv("OPENAI_API_KEY"):
        serialized = serialized.replace(os.environ["OPENAI_API_KEY"], "[REDACTED]")
    if len(serialized) > 12_000:
        serialized = serialized[:12_000] + "... [diagnostic payload truncated]"
    return AssertionError(message + "\nSanitized MCP evidence: " + serialized)


async def verify_mcp(config, expected_metrics):
    """Initialize official stdio, discover the table and verify three queries."""
    from doris_mcp_lab.bridge import ALLOWED_TOOLS, EXPLAIN_TOOL, QUERY_TOOL, TABLES_TOOL, connect
    if set(expected_metrics) != {"totals", "by_priority", "high_priority"}:
        raise ValueError("Supply independent expected metrics for all three workshop queries")
    checks = {}
    async with connect(config) as bridge:
        if {tool.name for tool in bridge.tools} != ALLOWED_TOOLS:
            raise AssertionError("MCP did not discover the required read-only workshop tools")
        if any(not tool.annotations or not tool.annotations.read_only_hint for tool in bridge.tools):
            raise AssertionError("The discovered workshop tools must be annotated read-only")
        tables = await bridge.call_tool(TABLES_TOOL, {})
        items = tables.get("data", {}).get("items")
        if (tables["is_error"] or tables.get("status") != "success"
                or tables.get("data", {}).get("truncated") is not False
                or not isinstance(items, list)
                or not any(isinstance(item, dict) and item.get("name") == config.table
                    and item.get("catalog") == config.catalog
                    and item.get("database") == config.database
                    and item.get("type") == "table" for item in items)):
            raise _verification_failure(config,
                "The official MCP server could not discover the workshop table",
                server_info=bridge.server_info, tool_result=tables)
        schema = await bridge.schema()
        section = schema.get("data", {}).get("schema", {})
        columns = section.get("data", {}).get("columns", [])
        if (schema["is_error"] or section.get("status") != "success"
                or {column.get("column_name") for column in columns} !=
                {"event_id", "ticket_id", "event_time_ms", "status", "priority"}):
            raise _verification_failure(config,
                "MCP did not return the exact live workshop table schema",
                server_info=bridge.server_info, tool_result=schema)
        queries = metric_queries(config)
        for name, sql in queries.items():
            result = await bridge.query(sql)
            if result["is_error"] or not result["query_evidence"]:
                raise _verification_failure(config, f"MCP query did not complete for {name}",
                    server_info=bridge.server_info, tool_result=result)
            try:
                rows = _metric_rows(result["data"], grouped=name == "by_priority")
            except AssertionError as exc:
                raise _verification_failure(config, str(exc),
                    server_info=bridge.server_info, tool_result=result) from None
            if rows != expected_metrics[name]:
                raise _verification_failure(config, f"MCP mismatch for {name}",
                    server_info=bridge.server_info, expected=expected_metrics[name], tool_result=result)
            checks[name] = {"sql": sql, "rows": rows, "truncated": False}
        explained = await bridge.call_tool(EXPLAIN_TOOL, {"sql": queries["high_priority"]})
        if explained["is_error"] or not explained["data"]:
            raise _verification_failure(config, "MCP could not return the actual Doris query plan",
                server_info=bridge.server_info, tool_result=explained)

        # Bypass the notebook's SELECT-only client gate deliberately to prove
        # the official server rejects writes. WHERE 1=0 and the SELECT-only DB
        # account provide independent protection for this negative test.
        rejected = await bridge.session.call_tool(QUERY_TOOL, {
            "sql": f"DELETE FROM {config.qualified_table} WHERE 1=0",
            "catalog": config.catalog, "database": config.database,
            "max_rows": 1, "timeout_ms": 1000,
        })
        payload = rejected.structured_content
        if not isinstance(payload, dict):
            payload = json.loads("\n".join(part.text for part in rejected.content
                                            if getattr(part, "type", None) == "text"))
        reason = payload.get("error", {}).get("details", {}).get("reason_code")
        if not rejected.is_error or payload.get("mode") != "error" or reason != "QUERY_READ_ONLY_VIOLATION":
            raise _verification_failure(config, "The server did not prove its own read-only SQL rejection",
                server_info=bridge.server_info, tool_result=payload)
        server_info, protocol = bridge.server_info, bridge.protocol_version
        all_names = bridge.all_tool_names
    # Tests replace only the subprocess command with an explicitly named
    # protocol fixture. Its correct rows must never produce a live-DB claim.
    official_identity = server_info.get("name") == "doris-mcp-server"
    status = "MCP_LIVE_VERIFIED" if official_identity else "MCP_PROTOCOL_VERIFIED_NOT_LIVE"
    return {"status": status,
            "mcp_server": "official apache/doris-mcp-server" if official_identity else "protocol fixture; not live Doris",
            "server_info": server_info, "protocol_version": protocol, "mcp_transport": "stdio",
            "discovered_tool_count": len(all_names), "allowed_tools": sorted(ALLOWED_TOOLS),
            "table": config.qualified_table, "schema_columns": columns,
            "checks": checks, "query_plan": explained["data"],
            "server_write_rejected": True, "server_rejection_reason": reason,
            "openai_api": "NOT_RUN"}


def _run_verification(config, expected_metrics):
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.ProactorEventLoop) as runner:
            return runner.run(verify_mcp(config, expected_metrics))
    return asyncio.run(verify_mcp(config, expected_metrics))


def verify_mcp_sync(config, expected_metrics):
    """Run MCP subprocesses safely from a Jupyter kernel, including Windows."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return _run_verification(config, expected_metrics)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="doris-mcp-check") as executor:
        return executor.submit(_run_verification, config, expected_metrics).result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--fresh-start", action="store_true")
    parser.add_argument("--output-dir", type=Path)
    args = parser.parse_args()
    from doris_mcp_lab.lab import DorisMcpLab
    if args.live:
        from doris_mcp_lab.bridge import check_dependencies
        check_dependencies()
    if args.fresh_start:
        from polaris_stack.startup import prepare_restart
        startup = prepare_restart(live=args.live, restart=True,
            output_dir=args.output_dir / "startup" if args.output_dir else None)
        print("startup", json.dumps(startup), flush=True)
    lab = DorisMcpLab(live=args.live, output_dir=args.output_dir)
    try:
        print("plan", json.dumps(lab.plan()), flush=True)
        if args.live:
            print("base", json.dumps(lab.prepare_base(build=not args.no_build)), flush=True)
            for batch in ("batch1", "batch2"):
                print("publish", batch, json.dumps(lab.ensure_batch_published(batch)), flush=True)
                reused = lab.ensure_batch_published(batch)
                if reused.get("status") != "LIVE_KAFKA_ALREADY_PUBLISHED" or reused.get("messages_sent") != 0:
                    raise AssertionError("Repeating the batch step must recheck delivery without producing again")
                print("repeat_without_resend", batch, json.dumps(reused), flush=True)
                print("baseline", batch, json.dumps(lab.compare_base(batch)), flush=True)
                if batch == "batch1":
                    print("reader", json.dumps(lab.prepare_mcp_account()), flush=True)
                result = verify_mcp_sync(lab.mcp_config, lab.expected_metrics(batch))
                lab.record_mcp(batch, result)
                print("MCP", batch, json.dumps(result, ensure_ascii=False), flush=True)
        report = lab.report()
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        if args.live and report["status"] != "LIVE_DORIS_MCP_VERIFIED":
            raise AssertionError("The full live Doris MCP experiment did not complete")
    except BaseException:
        if args.live:
            print("Diagnostics:", lab.diagnostics(), flush=True)
        raise
    finally:
        if args.live:
            print("Cleanup:", json.dumps(lab.cleanup()), flush=True)


if __name__ == "__main__":
    main()
