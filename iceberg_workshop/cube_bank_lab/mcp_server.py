"""Local read-only MCP endpoint; identity is bound to a parent-issued session JWT."""
from typing import Any
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from .mcp_tools import BankReadTools

READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
mcp = FastMCP("Bank Workshop Data Products", log_level="WARNING",
              instructions="Discover authorized products and members. Identity is fixed by the server session; tools cannot change roles or branches.")

@mcp.tool(annotations=READ_ONLY, structured_output=True)
def list_data_products() -> dict[str, Any]:
    """List only semantic products exposed by Cube for this authenticated session."""
    return BankReadTools().list_data_products()

@mcp.tool(annotations=READ_ONLY, structured_output=True)
def get_semantic_model(product: str) -> dict[str, Any]:
    """Describe authorized measures and dimensions of one discovered data product."""
    return BankReadTools().get_semantic_model(product)

@mcp.tool(annotations=READ_ONLY, structured_output=True)
def query_metrics(product: str, query: dict[str, Any]) -> dict[str, Any]:
    """Run a bounded semantic aggregate query using authorized members only.

    query: measures required; dimensions, simple filters, order, limit 1..100 and
    ISO dateRange filters optional. No SQL or identity fields. Server-enforced
    row/member policies always apply, including when filtering another branch.
    """
    return BankReadTools().query_metrics(product, query)

@mcp.tool(annotations=READ_ONLY, structured_output=True)
def explain_query(product: str, query: dict[str, Any]) -> dict[str, Any]:
    """Show Cube-generated parameterized SQL; this does not execute that SQL."""
    return BankReadTools().explain_query(product, query)

if __name__ == "__main__":
    mcp.run(transport="stdio")
