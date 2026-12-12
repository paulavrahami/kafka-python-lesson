"""Behavioral safeguards for the saved-chart and nonadditive-metric experiment."""
import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSHOP))
from superset_stack import lab as module


class SupersetLabTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.lab = module.SupersetCubeLab(live=False, run_id="unit_test", output_dir=self.temp.name)
        self.identity = {"id": "a" * 64, "started_at": "2026-12-12T12:00:00Z", "running": True,
                         "restart_count": 0, "run_id": "unit_test"}

    def ready(self):
        self.lab.live = self.lab.cube.live = self.lab.base.live = True
        self.lab._superset_started = True
        self.lab._sql_probe = {"status": "LIVE_SQL_AUTH_AND_QUERY_VERIFIED"}
        self.lab._dashboard = {"id": 7, "dataset_id": 12}
        self.lab.cube._instance = self.identity
        self.lab.cube._baselines = {"batch1": {"snapshot_id": 101}, "batch2": {"snapshot_id": 202}}
        for i, (name, spec) in enumerate(module.chart_specs().items(), 1):
            _, context = self.lab._chart_configuration(spec, 12, i)
            self.lab._charts[name] = {"id": i, "spec": spec, "context": context}

    def verify(self, batch, *, corrupt=None, order=None):
        expected = self.lab.cube.expected_metrics(batch)
        def chart(name):
            if order is not None:
                order.append("chart:" + name)
            spec = self.lab._charts[name]["spec"]
            keys = spec["metrics"] + spec["columns"]
            rows = [{key: r[key] for key in keys} for r in expected[spec["case"]]]
            if name == corrupt:
                rows[0][spec["metrics"][0]] += 1
            return {"rows": rows}
        def cube(which):
            if order is not None:
                order.append("cube")
            return {"snapshot_id": self.lab.cube._baselines[which]["snapshot_id"],
                    "cases": {name: {"cube_rows": rows, "doris_rows": rows} for name, rows in expected.items()}}
        with patch.object(self.lab, "_query_saved_chart", side_effect=chart), \
             patch.object(self.lab, "_request", return_value={"result": {"position_json": json.dumps(self.lab._dashboard_layout())}}), \
             patch.object(self.lab.cube, "_identity", return_value=self.identity), \
             patch.object(self.lab.cube, "verify_cube", side_effect=cube):
            return self.lab.verify_dashboard(batch)

    def test_offline_all_stages_have_no_process_or_network_side_effects(self):
        with patch.object(module, "build_opener", side_effect=AssertionError("Network setup called")), \
             patch.object(self.lab.base, "_command", side_effect=AssertionError("Process called")):
            results = [self.lab.prepare_base(), self.lab.publish_batch("batch1"), self.lab.compare_base("batch1"),
                       self.lab.start_cube(), self.lab.start_superset(), self.lab.create_dashboard(),
                       self.lab.verify_dashboard("batch1"), self.lab.verify_dashboard("batch2"),
                       self.lab.diagnostics(), self.lab.cleanup()]
            self.assertTrue(all(r["status"] == "SKIPPED_LIVE" for r in results))
            self.assertEqual(self.lab.report()["status"], "LIVE_INTEGRATION_SKIPPED")
            with self.assertRaisesRegex(RuntimeError, "offline"):
                self.lab._request("GET", "/health")

    def test_total_distinct_card_requeries_cube_without_grouping(self):
        specs = module.chart_specs()
        _, total = self.lab._chart_configuration(specs["tickets"], 12)
        self.assertEqual(total["queries"][0]["columns"], [])
        self.assertEqual(total["queries"][0]["metrics"], ["ticket_count"])
        self.assertEqual(module.METRIC_EXPRESSIONS["ticket_count"], 'MEASURE("ticket_count")')
        expected = self.lab.cube.expected_metrics("batch2")
        self.assertEqual(expected["totals"][0]["ticket_count"], 4)
        self.assertEqual(sum(r["ticket_count"] for r in expected["by_priority"]), 5)

    def test_exact_chart_counts_reject_lost_precision_and_duplicates(self):
        spec = module.chart_specs()["tickets"]
        self.assertEqual(module.normalize_chart_rows([{"ticket_count": 4.0}], spec), [{"ticket_count": 4}])
        for value in [True, -1, 4.5, float("nan"), float(2**53), "4.5"]:
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                module.normalize_chart_rows([{"ticket_count": value}], spec)
        with self.assertRaisesRegex(RuntimeError, "Duplicate"):
            module.normalize_chart_rows([{"priority": "high", "event_count": 3, "ticket_count": 3}] * 2,
                                        module.chart_specs()["by_priority"])

    def test_complete_report_requires_both_batches_and_charts_before_rest(self):
        self.ready()
        order = []
        self.verify("batch1", order=order)
        self.assertEqual(order[-1], "cube")
        self.assertEqual(len(order), 5)
        self.assertEqual(self.lab.report()["status"], "LIVE_INCOMPLETE")
        self.verify("batch2")
        self.assertEqual(self.lab.report()["status"], "LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED")

    def test_incorrect_priority_chart_invalidates_previous_success(self):
        self.ready()
        self.verify("batch1")
        self.verify("batch2")
        with self.assertRaisesRegex(AssertionError, "differs from Python"):
            self.verify("batch2", corrupt="by_priority")
        self.assertEqual(self.lab.report()["status"], "LIVE_INCOMPLETE")

    def test_missing_chart_and_reused_snapshot_cannot_claim_success(self):
        self.ready()
        self.verify("batch1")
        self.lab.cube._baselines["batch2"]["snapshot_id"] = 101
        with self.assertRaisesRegex(AssertionError, "new snapshot"):
            self.verify("batch2")
        self.lab._charts.pop("tickets")
        with self.assertRaisesRegex(AssertionError, "all four"):
            self.lab.verify_dashboard("batch2")

    def test_saved_query_is_read_back_and_actual_sql_must_use_measure(self):
        self.ready()
        saved = {"datasource_id": 12, "dashboards": [{"id": 7}],
                 "query_context": json.dumps(self.lab._charts["tickets"]["context"])}
        response = {"result": [{"status": "success", "is_cached": False,
                                "query": 'SELECT SUM("ticket_count") AS ticket_count FROM public."TicketEvents"',
                                "data": [{"ticket_count": 4}]}]}
        with patch.object(self.lab, "_request", side_effect=[{"result": saved}, response]), \
             self.assertRaisesRegex(AssertionError, "did not delegate"):
            self.lab._query_saved_chart("tickets")
        response["result"][0]["query"] = 'SELECT MEASURE("ticket_count") AS ticket_count FROM public."TicketEvents"'
        with patch.object(self.lab, "_request", side_effect=[{"result": saved}, response]):
            self.assertEqual(self.lab._query_saved_chart("tickets")["rows"], [{"ticket_count": 4}])

    def test_saved_chart_cache_and_detached_chart_are_rejected(self):
        self.ready()
        saved = {"datasource_id": 12, "dashboards": [],
                 "query_context": json.dumps(self.lab._charts["tickets"]["context"])}
        with patch.object(self.lab, "_request", return_value={"result": saved}), \
             self.assertRaisesRegex(AssertionError, "attached"):
            self.lab._query_saved_chart("tickets")
        saved["dashboards"] = [{"id": 7}]
        with patch.object(self.lab, "_request", side_effect=[{"result": saved}, {"result": [{"status": "success", "is_cached": True}]}]), \
             self.assertRaisesRegex(RuntimeError, "cached"):
            self.lab._query_saved_chart("tickets")

    def test_foreign_project_is_not_removed_but_our_flink_job_is_released(self):
        self.lab.live = True
        with patch.object(self.lab, "_assert_project_ownership", side_effect=RuntimeError("Another run owns a service")), \
             patch.object(self.lab.cube, "cleanup") as cube, patch.object(self.lab.base, "cleanup") as base, \
             self.assertRaisesRegex(RuntimeError, "Another run"):
            self.lab.cleanup()
        cube.assert_not_called()
        base.assert_called_once_with(stop_stack=False)

    def test_batch2_requires_verified_saved_charts_not_just_cube(self):
        self.lab.live = True
        with patch.object(self.lab.cube, "publish_batch") as publish, \
             self.assertRaisesRegex(RuntimeError, "first saved Superset"):
            self.lab.publish_batch("batch2")
        publish.assert_not_called()


if __name__ == "__main__":
    unittest.main()
