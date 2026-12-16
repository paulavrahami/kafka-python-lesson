"""Exercise real bank data, Cube authorization and MCP without a model call.

Run from iceberg_workshop:
  python -m cube_bank_lab.smoke_test --live --no-build
Each mode has its own Compose projects and cleanup; unrelated labs are untouched.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from .data import PRODUCTS, expected_metrics
from .lab import BankLab, assert_metrics
from .natural_language import call_bank_tool, get_bank_catalog


async def verify_mcp(lab, username):
    config = lab.client_for(username)
    catalog = await get_bank_catalog(config=config)
    if {p["name"] for p in catalog["products"]} != set(PRODUCTS):
        raise AssertionError("MCP did not expose the seven authorized products")
    observed = {}
    for product, metrics in expected_metrics(config.branch_id).items():
        query = {"measures": [product + "." + name for name in metrics], "limit": 100}
        result = await call_bank_tool("query_metrics", {"product": product, "query": query}, config=config)
        if result["is_error"] or result["mcp_transport"] != "stdio":
            raise AssertionError("The live MCP query failed")
        rows = result["result"]["data"]
        if len(rows) != 1:
            raise AssertionError("MCP totals must return one row")
        assert_metrics(rows[0], metrics, product + ".")
        observed[product] = rows[0]
    rejected = []
    if config.restricted:
        other = "C002" if config.branch_id == "101" else "C001"
        for product in ("Customers", "Service", "Customer360"):
            query = {"measures": [product + "." + PRODUCTS[product]["measures"][0]],
                     "dimensions": [product + ".customer_id"],
                     "filters": [{"member": product + ".customer_id", "operator": "equals", "values": [other]}],
                     "limit": 100}
            result = await call_bank_tool("query_metrics", {"product": product, "query": query}, config=config)
            if result["is_error"] or result["result"]["data"] != []:
                raise AssertionError("MCP did not preserve Cube's branch scope")
            rejected.append(product)
    return {"identity": config.public_context(), "products": observed,
            "foreign_customer_returned_no_rows": rejected, "mcp_transport": "stdio"}


async def all_principals(lab):
    users = ["manager_101", "manager_202"] if lab.restricted else [None]
    # Two actual stdio sessions query one Cube concurrently under different JWTs.
    return await asyncio.gather(*(verify_mcp(lab, user) for user in users))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--mode", choices=("open", "restricted", "both"), default="both")
    parser.add_argument("--output-dir", default="outputs/bank_ci")
    args = parser.parse_args()
    if not args.live:
        print(json.dumps({"status": "PLAN_ONLY", "modes": args.mode,
                          "instruction": "Use --live to start isolated Docker labs; this made no network call."}))
        return 0
    output = Path(args.output_dir).resolve()
    modes = (False, True) if args.mode == "both" else (args.mode == "restricted",)
    summaries = []
    for restricted in modes:
        mode = "restricted" if restricted else "open"
        lab = BankLab(live=True, restricted=restricted, output_dir=output / mode)
        try:
            print(json.dumps({"stage": "prepare", "mode": mode, "run_id": lab.run_id}), flush=True)
            lab.prepare(build=not args.no_build)
            lab.start_cube()
            verification = lab.verify()
            mcp = asyncio.run(all_principals(lab))
            lab._record("mcp_verification", {"status": "LIVE_BANK_MCP_VERIFIED", "principals": mcp,
                                            "no_openai_calls": True})
            summaries.append({"mode": mode, "status": verification["status"], "mcp": "LIVE_BANK_MCP_VERIFIED"})
            print(json.dumps(summaries[-1]), flush=True)
        finally:
            original_failure = sys.exc_info()[1]
            # Capture diagnostic service logs before cleanup, never docker inspect
            # environment output. _command redacts this run's private credentials.
            if lab._owns_base:
                try:
                    lab._command(lab.base.compose + ["logs", "--no-color", "--tail", "500"], "bank_base_diagnostics", 60)
                except Exception as exc:
                    print("Diagnostic capture failed:", type(exc).__name__, file=sys.stderr)
            if lab._owns_cube:
                try:
                    lab._command(lab._cube_compose() + ["logs", "--no-color", "--tail", "500"], "bank_cube_diagnostics", 60)
                except Exception as exc:
                    print("Cube diagnostic capture failed:", type(exc).__name__, file=sys.stderr)
            try:
                lab.cleanup()
            except Exception as cleanup_error:
                if original_failure is None:
                    raise
                print("Scoped cleanup also failed:", str(cleanup_error), file=sys.stderr)
    (output / "summary.json").write_text(json.dumps({"status": "LIVE_BANK_MODES_VERIFIED", "modes": summaries}, indent=2), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
