"""Verify actual MCP transport against a running Cube lab (no LLM calls)."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryFile

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

from cube_stack.lab import BUSINESS_TITLES, MEASURES, metric_rows, normalize_metrics
from polaris_stack.lab import expected_transform, sample_batches


def tool_data(result):
    """Decode actual SDK tool output; tool failures never become empty successes."""
    if result.isError:
        messages = [part.text for part in result.content if getattr(part, "type", None) == "text"]
        raise RuntimeError("MCP tool failed: " + "\n".join(messages))
    data = result.structuredContent
    if not isinstance(data, dict):
        messages = [part.text for part in result.content if getattr(part, "type", None) == "text"]
        if len(messages) != 1:
            raise RuntimeError("MCP tool omitted one structured JSON result")
        data = json.loads(messages[0])
    if not isinstance(data, dict):
        raise RuntimeError("MCP tool returned a non-object result")
    return data


def semantic_queries():
    return {
        "totals": {"measures": list(MEASURES), "limit": 100},
        "by_priority": {"measures": list(MEASURES), "dimensions": ["TicketEvents.priority"],
                        "order": {"TicketEvents.priority": "asc"}, "limit": 100},
        "high_priority": {"measures": list(MEASURES), "filters": [
            {"member": "TicketEvents.priority", "operator": "equals", "values": ["high"]}],
            "limit": 100},
    }


async def verify_mcp(cube_url, expected_metrics):
    """Verify metadata, all three business queries and SQL through MCP stdio.

    ``expected_metrics`` has totals/by_priority/high_priority from the existing
    ``CubeDorisLab.expected_metrics(batch)``. This function tests the bridge; it
    never claims to have exercised the OpenAI API or natural-language inference.
    """
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    env = {name: value for name, value in os.environ.items() if name != "OPENAI_API_KEY"}
    env.update(CUBE_MCP_URL=cube_url, PYTHONUNBUFFERED="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8")
    params = StdioServerParameters(command=sys.executable,
                                  args=["-m", "cube_stack.mcp_server"],
                                  cwd=str(WORKSHOP), env=env)
    checks = {}
    # Jupyter's stderr may not have fileno(); the child needs a real OS file.
    # Keep diagnostics separate from JSON-RPC stdout and close them after shutdown.
    with TemporaryFile(mode="w+", encoding="utf-8") as errlog:
        async with stdio_client(params, errlog=errlog) as (read, write):
            async with ClientSession(read, write, read_timeout_seconds=timedelta(seconds=180)) as session:
                initialized = await session.initialize()
                tools = (await session.list_tools()).tools
                names = {tool.name for tool in tools}
                required = {"get_semantic_model", "query_metrics", "explain_query"}
                if names != required:
                    raise AssertionError(f"Unexpected MCP tool surface: {sorted(names)}")
                if any(not tool.annotations or not tool.annotations.readOnlyHint for tool in tools):
                    raise AssertionError("Every exposed MCP tool must be annotated read-only")
                metadata = tool_data(await session.call_tool("get_semantic_model", {}))
                serialized = json.dumps(metadata, ensure_ascii=False)
                for title in BUSINESS_TITLES.values():
                    if title not in serialized:
                        raise AssertionError(f"MCP metadata omitted the business title: {title}")
                queries = semantic_queries()
                for name, query in queries.items():
                    observed = tool_data(await session.call_tool("query_metrics", {"query": query}))
                    rows = normalize_metrics(observed["data"], cube=True, by_priority=name == "by_priority")
                    if rows != expected_metrics[name]:
                        raise AssertionError(f"MCP semantic mismatch for {name}: {rows!r} != {expected_metrics[name]!r}")
                    if observed.get("cache_policy") != "no-cache":
                        raise AssertionError("MCP queries must request fresh Cube data")
                    checks[name] = {"query": observed["query"], "rows": rows,
                                    "cache_policy": observed["cache_policy"]}
                sql = tool_data(await session.call_tool("explain_query", {"query": queries["high_priority"]}))
                if not isinstance(sql.get("sql"), str) or not isinstance(sql.get("parameters"), list):
                    raise AssertionError("MCP SQL explanation must retain parameterized SQL")
                rejected = await session.call_tool("query_metrics", {"query": {"sql": "DROP TABLE ticket_events"}})
                if not rejected.isError:
                    raise AssertionError("MCP accepted an arbitrary SQL request")
    return {"status": "MCP_LIVE_VERIFIED", "mcp_transport": "stdio",
            "server": initialized.serverInfo.name, "tool_names": sorted(names),
            "checks": checks, "generated_sql": sql,
            "unknown_query_rejected": True, "openai_api": "NOT_RUN"}


def _run_verification(cube_url, expected_metrics):
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.ProactorEventLoop) as runner:
            return runner.run(verify_mcp(cube_url, expected_metrics))
    return asyncio.run(verify_mcp(cube_url, expected_metrics))


def verify_mcp_sync(cube_url, expected_metrics):
    """Notebook bridge that keeps subprocesses off an existing Jupyter loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return _run_verification(cube_url, expected_metrics)
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="cube-mcp-check") as executor:
        return executor.submit(_run_verification, cube_url, expected_metrics).result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cube-url", required=True)
    parser.add_argument("--batch", choices=("batch1", "batch2"), default="batch2")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    first, second = sample_batches()
    records = expected_transform(first if args.batch == "batch1" else first + second)
    expected = {"totals": metric_rows(records), "by_priority": metric_rows(records, by_priority=True),
                "high_priority": metric_rows(records, high_only=True)}
    report = verify_mcp_sync(args.cube_url, expected)
    output = json.dumps(report, ensure_ascii=False, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(output, encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
