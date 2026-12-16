"""Balance chart arithmetic, provenance and real MCP session boundaries.

The HTTP fixture below is a local signed-JWT test double, not live Cube/Doris.
Its balances intentionally differ from the offline teaching fixtures.
"""
from __future__ import annotations

import copy
import json
import sys
import unittest
import xml.etree.ElementTree as ET
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from cube_bank_lab import branch_comparison as chart
from cube_bank_lab import natural_language as nl
import test_cube_bank_mcp as fixture


def result_for(branch="101", *, deposits="20000.00", loans="35000.00"):
    return {
        "status": "LIVE_CUBE_QUERY", "product": "Customer360", "query": chart.branch_balance_query(),
        "returned_rows": 1, "limit_reached": False,
        "data": [{"Customer360.branch_id": branch, "Customer360.snapshot_date": "2026-12-15T00:00:00.000",
                  "Customer360.currency": "ILS", "Customer360.total_deposits": deposits,
                  "Customer360.total_loans": loans}],
    }


class BranchChartTests(unittest.TestCase):
    def test_offline_chart_and_evidence_table_are_explicitly_synthetic(self):
        with patch.object(nl, "call_bank_tool_sync", side_effect=AssertionError("MCP called offline")):
            report = chart.offline_branch_comparison()
            svg = chart.branch_comparison_svg(report)
            table = chart.comparison_table_rows(report)
        self.assertEqual(report["status"], "OFFLINE_SYNTHETIC_PREVIEW")
        self.assertEqual([(r["branch_id"], r["total_deposits"], r["total_loans"]) for r in report["rows"]],
                         [("101", "20000.00", "35000.00"), ("202", "40000.00", "60000.00")])
        self.assertTrue(all(r["מקור"] == report["status"] and r["זהות המקור"] == "synthetic_fixture" for r in table))
        root = ET.fromstring(svg)
        text = " ".join(root.itertext())
        for label in ("OFFLINE", "SYNTHETIC PREVIEW", "20,000", "35,000", "40,000", "60,000", "15.12.2026", "ILS"):
            self.assertIn(label, text)
        self.assertNotIn("<script", svg)
        self.assertNotIn("http://127.0.0.1", svg)

    def test_live_reads_use_two_separate_managers_and_keep_exact_cents(self):
        calls = []
        def mcp_call(name, arguments, username):
            calls.append((name, copy.deepcopy(arguments), username))
            return result_for(username.removeprefix("manager_"), deposits="17.23", loans="0.00")
        report = chart.collect_branch_comparison(mcp_call)
        self.assertEqual([c[2] for c in calls], ["manager_101", "manager_202"])
        for name, arguments, _ in calls:
            self.assertEqual((name, arguments["product"]), ("query_metrics", "Customer360"))
            self.assertEqual(arguments["query"]["filters"], [
                {"member": "Customer360.snapshot_date", "operator": "equals", "values": ["2026-12-15"]},
                {"member": "Customer360.currency", "operator": "equals", "values": ["ILS"]}])
            self.assertFalse(any(f["member"].endswith("branch_id") for f in arguments["query"]["filters"]))
            self.assertNotIn("securityContext", arguments["query"])
        self.assertEqual([r["total_deposits"] for r in report["rows"]], ["17.23", "17.23"])
        self.assertEqual([r["source_identity"] for r in report["rows"]], ["manager_101", "manager_202"])
        self.assertIn("LIVE · MCP", chart.branch_comparison_svg(report))

    def test_wrong_branch_or_snapshot_or_currency_never_produces_comparison(self):
        for member, value in (("branch_id", "202"), ("snapshot_date", "2026-12-16"),
                              ("snapshot_date", "2026-12-15T13:00:00"), ("currency", "USD")):
            response = result_for()
            response["data"][0]["Customer360." + member] = value
            with self.subTest(member=member, value=value), self.assertRaises(ValueError):
                chart.collect_branch_comparison(lambda *args: response)

    def test_empty_truncated_malformed_and_failed_results_are_rejected(self):
        cases = []
        for change in ({"data": [], "returned_rows": 0}, {"limit_reached": True},
                       {"returned_rows": True}, {"status": "SKIPPED_LIVE"}, {"product": "Loans"},
                       {"query": {"measures": ["Customer360.total_deposits"]}}, {"data": None}):
            cases.append({**result_for(), **change})
        duplicate = result_for()
        duplicate["data"] *= 2
        duplicate["returned_rows"] = 2
        cases.append(duplicate)
        missing = result_for()
        del missing["data"][0]["Customer360.total_loans"]
        cases.extend([missing, None, {"is_error": True, "result": "failed"}])
        for response in cases:
            with self.subTest(response=response), self.assertRaises(ValueError):
                chart.collect_branch_comparison(lambda *args: response)

    def test_invalid_financial_values_are_not_drawn_as_zero(self):
        for value in (None, True, False, "NaN", "Infinity", "-1", float("inf"), "12.345", "not a balance"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                chart.validate_branch_result(result_for(deposits=value), branch_id="101", principal="manager_101")

    def test_second_session_failure_does_not_fall_back_to_preview_or_partial_report(self):
        calls = []
        def mcp_call(name, arguments, username):
            calls.append(username)
            if username == "manager_202":
                raise PermissionError("Session expired")
            return result_for()
        with patch.object(chart, "offline_branch_comparison", side_effect=AssertionError("Preview used after live failure")):
            with self.assertRaises(PermissionError):
                chart.collect_branch_comparison(mcp_call)
        self.assertEqual(calls, ["manager_101", "manager_202"])

    def test_zero_balances_have_zero_height_and_still_show_both_categories(self):
        report = chart.collect_branch_comparison(
            lambda name, arguments, username: result_for(username.removeprefix("manager_"), deposits="0", loans="0"))
        root = ET.fromstring(chart.branch_comparison_svg(report))
        bars = [e for e in root if e.tag.endswith("rect") and e.get("width") == "90"]
        self.assertEqual(len(bars), 4)
        self.assertTrue(all(Decimal(e.get("height")) == 0 for e in bars))
        self.assertTrue(all(Decimal(e.get("y")) == 505 for e in bars))

    def test_real_mcp_reads_signed_sessions_and_preserves_fixture_results(self):
        provider = AsyncMock(side_effect=AssertionError("The chart must not call OpenAI"))
        product = fixture.PRODUCTS["Customer360"]
        complete_product = (product[0], product[1] + ["snapshot_date", "currency"])
        with patch.dict(fixture.PRODUCTS, {"Customer360": complete_product}), fixture.BankHTTPFixture() as cube, \
             patch.object(nl, "_openai_response", provider):
            def mcp_call(name, arguments, username):
                response = nl.call_bank_tool_sync(name, arguments, config=cube.issuer.session_for(username))
                if response.get("is_error"):
                    raise RuntimeError("MCP fixture query failed")
                return response["result"]
            report = chart.collect_branch_comparison(mcp_call)
            # The same authenticated route also rejects a requested foreign branch.
            foreign_query = chart.branch_balance_query()
            foreign_query["filters"].append({"member": "Customer360.branch_id", "operator": "equals", "values": ["202"]})
            denied = mcp_call("query_metrics", {"product": "Customer360", "query": foreign_query}, "manager_101")
            # Independent HTTP fixture filtering confirms the snapshot and currency scope.
            for member, wrong_value in (("snapshot_date", "2026-12-16"), ("currency", "USD")):
                wrong_query = chart.branch_balance_query()
                for condition in wrong_query["filters"]:
                    if condition["member"] == "Customer360." + member:
                        condition["values"] = [wrong_value]
                empty = mcp_call("query_metrics", {"product": "Customer360", "query": wrong_query}, "manager_101")
                self.assertEqual(empty["data"], [])
        self.assertEqual([(r["branch_id"], r["total_deposits"], r["total_loans"]) for r in report["rows"]],
                         [("101", "1000.50", "400.25"), ("202", "2200.75", "500.00")])
        self.assertEqual(denied["data"], [])
        loads = [call for call in cube.calls if call["method"] == "POST"]
        self.assertEqual([c["principal"] for c in loads[:2]], ["manager_101", "manager_202"])
        self.assertTrue(all(c["body"]["cache"] == "no-cache" for c in loads))
        self.assertNotIn("demo_all", {c["principal"] for c in cube.calls})
        self.assertNotIn("token", json.dumps(report).lower())
        provider.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
