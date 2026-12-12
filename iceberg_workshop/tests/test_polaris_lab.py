"""Behavioral checks for offline safety, result integrity and fail-closed RBAC."""
import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

MODULE = Path(__file__).resolve().parents[1] / "polaris_stack" / "lab.py"
spec = importlib.util.spec_from_file_location("polaris_lab", MODULE)
lab_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab_module)


class PolarisLabTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.lab = lab_module.PolarisLab(live=False, run_id="unit_test", output_dir=self.temp.name)

    def test_offline_stages_never_touch_docker_or_network(self):
        with patch.object(lab_module, "http", side_effect=AssertionError("network was used")), \
             patch.object(self.lab, "_command", side_effect=AssertionError("Docker was used")):
            results = [self.lab.start(), self.lab.wait_ready(), self.lab.bootstrap(), self.lab.create_pipeline(),
                       self.lab.publish_batch("batch1"), self.lab.compare_engines(self.lab.expected1),
                       self.lab.inspect_table(), self.lab.time_travel(1, self.lab.expected1),
                       self.lab.check_readonly(), self.lab.diagnostics(), self.lab.cleanup()]
            self.assertTrue(all(r["status"] == "SKIPPED_LIVE" for r in results))
            self.assertEqual(self.lab.report()["status"], "LIVE_INTEGRATION_SKIPPED")
            with self.assertRaisesRegex(RuntimeError, "live operation"):
                self.lab.doris_query("SELECT 1")

    def test_results_do_not_hide_duplicate_events(self):
        row = self.lab.expected1[0]
        with self.assertRaisesRegex(AssertionError, "Duplicate"):
            lab_module.canonical_rows([row, row])

    def test_expected_data_filters_invalid_events_and_retains_late_event(self):
        self.assertEqual([r["event_id"] for r in self.lab.expected1], ["e1", "e2"])
        self.assertEqual([r["event_id"] for r in self.lab.expected_all], ["e1", "e2", "e3", "e4", "e5"])
        self.assertEqual(self.lab.expected1[1]["priority"], "high")
        self.assertLess(self.lab.batch2[0]["event_time_ms"], self.lab.batch1[1]["event_time_ms"])

    def test_same_service_pagination_blocks_external_host(self):
        with self.assertRaisesRegex(RuntimeError, "changed service"):
            lab_module.same_service_url("http://127.0.0.1:18083", "https://unexpected.example/results")
        self.assertEqual(lab_module.same_service_url("http://127.0.0.1:18083", "/v1/sessions/example"),
                         "http://127.0.0.1:18083/v1/sessions/example")

    def _readonly_probe(self, denied_status):
        self.lab.live = True
        def fake_api(method, path, payload=None, token=None):
            if path.endswith("/principals"):
                return {"credentials": {"clientId": "test", "clientSecret": "test"}}
            if "/tables/" in path and method == "GET":
                return {"metadata": {"current-snapshot-id": 9}}
            if "/tables/" in path and method == "POST":
                if denied_status:
                    raise lab_module.LabHTTPError(denied_status, method, "http://localhost" + path, "synthetic response")
                return {}
            return {}
        with patch.object(self.lab, "_api", side_effect=fake_api), \
             patch.object(self.lab, "_token", return_value="synthetic-token"), \
             patch.object(self.lab, "inspect_table", return_value={"snapshot_id": 9}):
            return self.lab.check_readonly()

    def test_rbac_requires_exact_authorization_denial(self):
        result = self._readonly_probe(403)
        self.assertEqual(result["status"], "LIVE_CATALOG_RBAC_VERIFIED")
        for status in [401, 404, 500, None]:
            with self.subTest(status=status), self.assertRaises(AssertionError):
                self._readonly_probe(status)

    def test_partial_live_run_is_never_reported_as_verified(self):
        self.lab.live = True
        self.assertEqual(self.lab.report()["status"], "LIVE_INCOMPLETE")

    def test_doris_http_preserves_bigint_and_requires_buffered_complete_results(self):
        self.lab.live = True
        response = {"code": 0, "msg": "success", "data": {"type": "result_set",
                    "meta": [{"name": "snapshot_id", "type": "BIGINT"},
                             {"name": "optional_value", "type": "VARCHAR"}],
                    "data": [["9007199254740993", None]]}}
        with patch.object(lab_module, "http", return_value=response) as request:
            rows = self.lab.doris_query("SELECT snapshot_id, optional_value", timeout=42)
        self.assertEqual(rows, [{"snapshot_id": 9007199254740993, "optional_value": None}])
        args, kwargs = request.call_args
        self.assertEqual(args, ("POST", self.lab.config["doris_url"] + "/api/query/default_cluster/information_schema"))
        self.assertEqual(kwargs["headers"]["X-Doris-Stream"], "false")
        self.assertEqual(kwargs["headers"]["Authorization"], "Basic cm9vdDo=")
        self.assertTrue(kwargs["payload"]["is_sync"])
        self.assertEqual(kwargs["payload"]["limit"], lab_module.DORIS_HTTP_ROW_LIMIT)
        self.assertEqual(kwargs["timeout"], 42)

    def test_doris_http200_sql_error_is_not_treated_as_success(self):
        self.lab.live = True
        response = {"code": 1, "msg": "Failed to execute sql", "data": None}
        with patch.object(lab_module, "http", return_value=response), \
             self.assertRaisesRegex(RuntimeError, "Doris SQL failed"):
            self.lab.doris_query("SELECT missing_column")
        self.assertEqual(lab_module.doris_result_rows({"code": 0, "data": {"type": "exec_status"}}), [])

    def test_doris_results_reject_malformed_ambiguous_and_truncated_rows(self):
        def response(meta, data):
            return {"code": 0, "data": {"type": "result_set", "meta": meta, "data": data}}
        one_column = [{"name": "id", "type": "BIGINT"}]
        bad_results = [response(one_column, [[1, 2]]),
                       response(one_column * 2, [[1, 2]]),
                       response(one_column, [[1.5]]),
                       response(one_column, [[True]]),
                       response(one_column, None),
                       {"code": 0, "data": {"type": "unexpected"}}]
        for result in bad_results:
            with self.subTest(result=result), self.assertRaises(RuntimeError):
                lab_module.doris_result_rows(result)
        with self.assertRaisesRegex(RuntimeError, "completeness cannot be verified"):
            lab_module.doris_result_rows(response(one_column, [[1], [2]]), row_limit=2)
        self.assertEqual(lab_module.doris_result_rows(response(one_column, [])), [])

    def _compare_with_doris_rows(self, rows):
        self.lab.live, self.lab.job_id = True, "a" * 32
        self.lab.read_session = Mock()
        self.lab.read_session.execute.return_value = {"rows": self.lab.expected1}
        def query(sql, timeout=180):
            return [] if sql.startswith("REFRESH TABLE ") else rows
        metadata = {"format_version": 2, "snapshot_id": 123, "table_uuid": "same-table",
                    "metadata_location": "s3://polaris-warehouse/metadata/v2.json"}
        with patch.object(self.lab, "doris_query", side_effect=query) as doris, \
             patch.object(self.lab, "_job_state", return_value="RUNNING"), \
             patch.object(self.lab, "inspect_table", return_value=metadata), \
             patch.object(lab_module, "http", return_value={"counts": {"completed": 1}}):
            result = self.lab.compare_engines(self.lab.expected1)
        return result, doris.call_args_list

    def test_two_engine_comparison_refreshes_metadata_and_compares_every_field(self):
        result, calls = self._compare_with_doris_rows(self.lab.expected1)
        self.assertTrue(calls[0].args[0].startswith("REFRESH TABLE lake."))
        self.assertEqual(result["doris_rows"], self.lab.expected1)
        self.assertEqual(result["flink_rows"], result["doris_rows"])
        self.assertEqual(result["snapshot_id"], 123)
        self.assertEqual(result["completed_checkpoints"], 1)

    def test_equal_row_counts_do_not_hide_incorrect_doris_content(self):
        wrong = [dict(row) for row in self.lab.expected1]
        wrong[0]["priority"] = "high"
        with self.assertRaisesRegex(AssertionError, "Unexpected committed data"):
            self._compare_with_doris_rows(wrong)

    def test_doris_time_travel_refreshes_and_checks_the_requested_snapshot(self):
        self.lab.live = True
        with patch.object(self.lab, "doris_query", side_effect=[[], self.lab.expected1]) as query:
            result = self.lab.time_travel(9007199254740993, self.lab.expected1)
        self.assertTrue(query.call_args_list[0].args[0].startswith("REFRESH TABLE lake."))
        self.assertIn("FOR VERSION AS OF 9007199254740993", query.call_args_list[1].args[0])
        self.assertEqual(result["doris_rows"], self.lab.expected1)
        self.assertEqual(result["snapshot_id"], 9007199254740993)
        self.assertEqual(result["status"], "LIVE_TIME_TRAVEL_VERIFIED")

    def test_duplicate_send_is_refused_before_subprocess(self):
        self.lab.live, self.lab.job_id = True, "a" * 32
        self.lab._sent["batch1"] = "ATTEMPTED_OR_UNCERTAIN"
        with patch.object(self.lab, "_command", side_effect=AssertionError("must not produce")):
            with self.assertRaisesRegex(RuntimeError, "already attempted"):
                self.lab.publish_batch("batch1")

    def test_identifiers_cannot_inject_sql_or_paths(self):
        with self.assertRaises(ValueError):
            lab_module.PolarisLab(run_id="bad';drop table", output_dir=self.temp.name)


if __name__ == "__main__":
    unittest.main()
