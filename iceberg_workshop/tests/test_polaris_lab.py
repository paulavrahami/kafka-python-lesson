"""Behavioral checks for offline safety, result integrity and fail-closed RBAC."""
import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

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
            lab_module.same_service_url("http://127.0.0.1:18080", "https://unexpected.example/results")
        self.assertEqual(lab_module.same_service_url("http://127.0.0.1:18080", "http://trino:8080/v1/x", internal_host="trino:8080"),
                         "http://127.0.0.1:18080/v1/x")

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
