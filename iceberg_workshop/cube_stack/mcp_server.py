"""Official MCP stdio endpoint for the local Cube workshop's semantic tools.

Run from iceberg_workshop: python -m cube_stack.mcp_server
The LLM runs in the client; this process needs no OpenAI API key.
"""
from __future__ import annotations

from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from .mcp_tools import CubeReadTools

READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False,
                            idempotentHint=True, openWorldHint=False)
mcp = FastMCP(
    "Cube Workshop Semantic Metrics",
    instructions=("Discover the semantic model before querying. Use only the supplied "
                  "measures and dimensions. Distinguish events from distinct tickets "
                  "in event history. Never interpret event status as a ticket's current state. "
                  "This endpoint supports aggregate reads only and has no SQL execution tool."),
    log_level="WARNING",
)


@mcp.tool(annotations=READ_ONLY, structured_output=True)
def get_semantic_model() -> dict[str, Any]:
    """Read the live Cube business vocabulary, measures, dimensions and query constraints."""
    return CubeReadTools().get_semantic_model()


@mcp.tool(annotations=READ_ONLY, structured_output=True)
def query_metrics(query: dict[str, Any]) -> dict[str, Any]:
    """Execute a live aggregate Cube semantic query with fresh data.

    query requires measures (TicketEvents.event_count and/or TicketEvents.ticket_count).
    Optional dimensions: TicketEvents.priority, TicketEvents.status. Optional filters
    contain member, operator (equals/notEquals), and values. order maps selected
    members to asc/desc. limit is 1..100. No SQL, IDs, raw events or time filters.
    Inspect limit_reached before claiming the result includes every group.
    """
    return CubeReadTools().query_metrics(query)


@mcp.tool(annotations=READ_ONLY, structured_output=True)
def explain_query(query: dict[str, Any]) -> dict[str, Any]:
    """Show the parameterized SQL Cube generates for a supported aggregate query."""
    return CubeReadTools().explain_query(query)


if __name__ == "__main__":
    # FastMCP owns stdout for JSON-RPC; diagnostics are sent to stderr.
    mcp.run(transport="stdio")
