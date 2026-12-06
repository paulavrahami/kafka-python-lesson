"""Offline regressions for notebook 03's actual Flink statement helper cell.

Only synthetic configuration and mocked HTTP responses are used. Both the
requests entry point and Session fallback are blocked from reaching a network.
"""

from __future__ import annotations

import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import traceback
import unittest
from unittest.mock import Mock, patch
from urllib.parse import quote, urljoin, urlparse

import requests


NOTEBOOK = Path(__file__).resolve().parents[1] / "03_confluent_kafka_flink_iceberg_HE.ipynb"
NAME = "flinklab-iceberg3-synthetic-create-raw"
SQL = "CREATE TABLE `Synthetic Environment`.`Synthetic Cluster`.`synthetic_raw` (event_id STRING);"
BODY_MARKER = "TEST_ONLY_RESPONSE_BODY_MUST_NEVER_BE_DISPLAYED"


def helper_source():
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    cells = [
        "".join(cell["source"])
        for cell in notebook["cells"]
        if cell["cell_type"] == "code" and "class CloudHTTPError" in "".join(cell["source"])
    ]
    if len(cells) != 1:
        raise AssertionError("Expected one notebook cell defining the Flink HTTP helpers.")
    return cells[0]


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, delay):
        if not 0 <= delay <= 60:
            raise AssertionError("Unexpected unbounded reconciliation delay.")
        self.sleeps.append(delay)
        self.now += delay
        if len(self.sleeps) > 40:
            raise AssertionError("Reconciliation did not stop within a bounded number of sleeps.")


def response(status, body=None, *, malformed_json=False):
    result = Mock(name=f"synthetic_http_{status}")
    result.status_code = status
    result.content = b"synthetic response"
    result.text = BODY_MARKER
    result.headers = {}
    if malformed_json:
        result.json.side_effect = ValueError(BODY_MARKER)
    else:
        result.json.return_value = copy.deepcopy(body if body is not None else {"message": BODY_MARKER})
    return result


class FlinkStatementTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.output = io.StringIO()
        self.error_output = io.StringIO()
        self.stdout_context = contextlib.redirect_stdout(self.output)
        self.stdout_context.__enter__()
        self.addCleanup(self.stdout_context.__exit__, None, None, None)
        self.stderr_context = contextlib.redirect_stderr(self.error_output)
        self.stderr_context.__enter__()
        self.addCleanup(self.stderr_context.__exit__, None, None, None)
        self.http = Mock(side_effect=AssertionError("Unplanned HTTP request in an offline test."))
        request_patch = patch.object(requests, "request", self.http)
        request_patch.start()
        self.addCleanup(request_patch.stop)
        fallback_patch = patch.object(
            requests.sessions.Session,
            "request",
            side_effect=AssertionError("A real requests.Session must never run in this test."),
        )
        fallback_patch.start()
        self.addCleanup(fallback_patch.stop)
        self.cfg = {
            "CONFLUENT_CLOUD": "gcp",
            "CONFLUENT_REGION": "us-east1",
            "CONFLUENT_ORG_ID": "11111111-2222-4333-8444-555555555555",
            "CONFLUENT_ENV_ID": "env-synthetic123",
            "FLINK_COMPUTE_POOL_ID": "lfcp-synthetic123",
            "FLINK_API_KEY": "TEST_ONLY_FLINK_KEY",
            "FLINK_API_SECRET": "TEST_ONLY_FLINK_SECRET",
        }
        self.ns = {
            "CFG": self.cfg,
            "STATE": {},
            "RUN_LIVE_CLOUD": True,
            "HTTP_TIMEOUT": (5, 20),
            "STATEMENT_TIMEOUT_SECONDS": 30,
            "sql_catalog": "Synthetic Environment",
            "sql_database": "Synthetic Cluster",
            "requests": requests,
            "time": self.clock,
            "hashlib": hashlib,
            "json": json,
            "quote": quote,
            "urljoin": urljoin,
            "urlparse": urlparse,
        }
        exec(compile(helper_source(), str(NOTEBOOK) + ":flink_helpers", "exec"), self.ns)
        self.http.assert_not_called()

    def statement(self):
        return {
            "name": NAME,
            "organization_id": self.cfg["CONFLUENT_ORG_ID"],
            "environment_id": self.cfg["CONFLUENT_ENV_ID"],
            "metadata": {"uid": "synthetic-statement-uid-1"},
            "spec": {
                "statement": SQL,
                "compute_pool_id": self.cfg["FLINK_COMPUTE_POOL_ID"],
                "properties": {
                    "sql.current-catalog": self.ns["sql_catalog"],
                    "sql.current-database": self.ns["sql_database"],
                },
                "stopped": False,
            },
            "status": {"phase": "COMPLETED"},
        }

    def methods(self):
        return [call.args[0].upper() for call in self.http.call_args_list]

    def fresh_run(self):
        self.ns["STATE"] = {}
        exec(compile(helper_source(), str(NOTEBOOK) + ":flink_helpers", "exec"), self.ns)

    def assert_safe_diagnostic(self, exc):
        shown = "".join(traceback.format_exception(exc)) + self.output.getvalue() + self.error_output.getvalue()
        for forbidden in (BODY_MARKER, self.cfg["FLINK_API_KEY"], self.cfg["FLINK_API_SECRET"]):
            self.assertNotIn(forbidden, shown)

    def assert_same_statement_reads(self, start=0):
        expected_url = self.ns["FLINK_URL"] + "/" + quote(NAME, safe="")
        for call in self.http.call_args_list[start:]:
            self.assertEqual(call.args[0].upper(), "GET")
            self.assertEqual(call.args[1], expected_url)

    def install_unresolved_transport(self, first_post, get_status=404):
        def transport(method, url, **kwargs):
            if self.http.call_count > 35:
                raise AssertionError("Unbounded network retry loop.")
            if method.upper() == "POST":
                if isinstance(first_post, BaseException):
                    raise first_post
                return response(first_post)
            if isinstance(get_status, BaseException):
                raise get_status
            return response(get_status)
        self.http.side_effect = transport

    def test_first_attempt_posts_without_a_preflight_get_and_preserves_scope(self):
        observed = self.statement()
        self.http.side_effect = [response(201, observed)]
        returned = self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(returned, observed)
        self.assertEqual(self.methods(), ["POST"])
        call = self.http.call_args
        self.assertEqual(call.args[1], self.ns["FLINK_URL"])
        payload = call.kwargs["json"]
        self.assertEqual(payload["name"], NAME)
        self.assertEqual(payload["spec"]["statement"], SQL)
        self.assertEqual(payload["spec"]["compute_pool_id"], self.cfg["FLINK_COMPUTE_POOL_ID"])
        self.assertEqual(payload["spec"]["properties"], observed["spec"]["properties"])
        self.assertEqual(call.kwargs["auth"], (self.cfg["FLINK_API_KEY"], self.cfg["FLINK_API_SECRET"]))
        self.assertFalse(call.kwargs["allow_redirects"])

    def test_conflict_reads_the_same_name_and_accepts_additional_server_properties(self):
        observed = self.statement()
        observed["spec"]["properties"]["server-added-property"] = "allowed"
        self.http.side_effect = [response(409), response(200, observed)]
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.methods(), ["POST", "GET"])
        self.assert_same_statement_reads(1)

    def test_conflict_rejects_missing_or_mismatched_observed_identity_and_sql(self):
        mutations = {
            "name": lambda s: s.update(name="another-statement"),
            "missing_name": lambda s: s.pop("name"),
            "missing_spec": lambda s: s.pop("spec"),
            "sql": lambda s: s["spec"].update(statement="SELECT 1;"),
            "missing_sql": lambda s: s["spec"].pop("statement"),
            "pool": lambda s: s["spec"].update(compute_pool_id="lfcp-other123"),
            "missing_pool": lambda s: s["spec"].pop("compute_pool_id"),
            "catalog": lambda s: s["spec"]["properties"].update({"sql.current-catalog": "Other"}),
            "database": lambda s: s["spec"]["properties"].update({"sql.current-database": "Other"}),
            "missing_properties": lambda s: s["spec"].pop("properties"),
        }
        for label, change in mutations.items():
            with self.subTest(label=label):
                self.fresh_run()
                self.http.reset_mock()
                observed = self.statement()
                change(observed)
                self.http.side_effect = [response(409), response(200, observed)]
                with self.assertRaises((RuntimeError, ValueError)) as raised:
                    self.ns["ensure_statement"](NAME, SQL)
                self.assertEqual(self.methods(), ["POST", "GET"])
                self.assert_safe_diagnostic(raised.exception)

    def test_success_response_with_incomplete_spec_is_not_reported_as_observed(self):
        self.http.side_effect = lambda method, *args, **kwargs: (
            response(201, {"name": NAME}) if method == "POST" else response(404)
        )
        with self.assertRaises(self.ns["StatementOutcomeUncertain"]):
            self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(self.methods().count("POST"), 1)
        self.assertGreater(self.http.call_count, 1)
        self.assert_same_statement_reads(1)

    def test_post_403_propagates_without_attempting_a_read_or_changing_scope(self):
        before = copy.deepcopy(self.cfg)
        self.http.side_effect = [response(403)]
        with self.assertRaises(self.ns["CloudHTTPError"]) as raised:
            self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(raised.exception.status, 403)
        self.assertEqual(self.methods(), ["POST"])
        self.assertEqual(self.cfg, before)
        self.assert_safe_diagnostic(raised.exception)

    def test_explicit_rerun_after_rejected_post_can_try_the_same_name(self):
        self.http.side_effect = [response(403), response(201, self.statement())]
        with self.assertRaises(self.ns["CloudHTTPError"]):
            self.ns["ensure_statement"](NAME, SQL)
        # Model a deliberate retry after correcting credentials; no broadening
        # of the target pool or environment is needed or permitted by the helper.
        self.cfg["FLINK_API_SECRET"] = "TEST_ONLY_CORRECTED_FLINK_SECRET"
        returned = self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(returned["name"], NAME)
        self.assertEqual(self.methods(), ["POST", "POST"])
        self.assertEqual([c.kwargs["json"]["name"] for c in self.http.call_args_list], [NAME, NAME])

    def test_observed_statement_reruns_read_only(self):
        observed = self.statement()
        self.http.side_effect = [response(201, observed), response(200, observed)]
        self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.methods(), ["POST", "GET"])
        self.assert_same_statement_reads(1)

    def test_observed_statement_disappearing_never_causes_recreation(self):
        observed = self.statement()
        self.http.side_effect = [response(201, observed)]
        self.ns["ensure_statement"](NAME, SQL)
        self.http.side_effect = lambda *args, **kwargs: response(404)
        with self.assertRaises((RuntimeError, ValueError)):
            self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(self.methods().count("POST"), 1)
        self.assert_same_statement_reads(1)

    def test_observed_uid_change_is_rejected_even_if_name_and_sql_match(self):
        original = self.statement()
        replacement = self.statement()
        replacement["metadata"]["uid"] = "synthetic-replacement-uid"
        self.http.side_effect = [response(201, original), response(200, replacement)]
        self.ns["ensure_statement"](NAME, SQL)
        with self.assertRaises((RuntimeError, ValueError)):
            self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(self.methods(), ["POST", "GET"])

    def test_timeout_and_server_errors_reconcile_without_resubmitting(self):
        for failure in (requests.Timeout(BODY_MARKER), 408, 500, 503, 507):
            with self.subTest(failure=type(failure).__name__ if isinstance(failure, BaseException) else failure):
                self.fresh_run()
                self.http.reset_mock()
                self.clock.sleeps.clear()
                self.clock.now = 0
                self.install_unresolved_transport(failure)
                with self.assertRaises(self.ns["StatementOutcomeUncertain"]) as first:
                    self.ns["ensure_statement"](NAME, SQL)
                self.assertRegex(str(first.exception).lower(), "uncertain|unresolved|unknown")
                self.assert_safe_diagnostic(first.exception)
                first_calls = self.http.call_count
                self.assertGreater(first_calls, 1)
                self.assertLessEqual(first_calls, 12)
                self.assertLessEqual(self.clock.now, 60)
                self.assertEqual(self.methods()[0], "POST")
                self.assert_same_statement_reads(1)
                with self.assertRaises(self.ns["StatementOutcomeUncertain"]) as second:
                    self.ns["ensure_statement"](NAME, SQL)
                self.assertRegex(str(second.exception).lower(), "uncertain|unresolved|unknown")
                self.assertGreater(self.http.call_count, first_calls)
                self.assertLessEqual(self.http.call_count - first_calls, 12)
                self.assertEqual(self.methods().count("POST"), 1)
                self.assert_same_statement_reads(first_calls)
                self.assert_safe_diagnostic(second.exception)

    def test_failed_reads_after_uncertain_post_do_not_authorize_another_post(self):
        for read_failure in (403, requests.Timeout(BODY_MARKER)):
            with self.subTest(read_failure=type(read_failure).__name__ if isinstance(read_failure, BaseException) else read_failure):
                self.fresh_run()
                self.http.reset_mock()
                self.clock.sleeps.clear()
                self.clock.now = 0
                self.install_unresolved_transport(requests.Timeout(BODY_MARKER), read_failure)
                for _ in range(2):
                    with self.assertRaises(self.ns["StatementOutcomeUncertain"]) as raised:
                        self.ns["ensure_statement"](NAME, SQL)
                    self.assertRegex(str(raised.exception).lower(), "uncertain|unresolved|unknown")
                    self.assert_safe_diagnostic(raised.exception)
                self.assertEqual(self.methods().count("POST"), 1)
                self.assert_same_statement_reads(1)

    def test_uncertain_post_can_be_confirmed_by_a_later_read_then_remains_read_only(self):
        observed = self.statement()
        self.http.side_effect = [requests.Timeout(BODY_MARKER), response(200, observed), response(200, observed)]
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.methods(), ["POST", "GET", "GET"])
        self.assert_same_statement_reads(1)

    def test_keyboard_interrupt_after_post_starts_leaves_a_read_only_pending_attempt(self):
        observed = self.statement()
        self.http.side_effect = [KeyboardInterrupt(), response(200, observed)]
        with self.assertRaises(KeyboardInterrupt):
            self.ns["ensure_statement"](NAME, SQL)
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.methods(), ["POST", "GET"])
        self.assert_same_statement_reads(1)

    def test_malformed_post_response_is_reconciled_without_another_create(self):
        observed = self.statement()
        self.http.side_effect = [response(201, malformed_json=True), response(200, observed)]
        self.assertEqual(self.ns["ensure_statement"](NAME, SQL), observed)
        self.assertEqual(self.methods(), ["POST", "GET"])
        self.assertNotIn(BODY_MARKER, self.output.getvalue() + self.error_output.getvalue())

    def test_request_json_keeps_http_method_status_and_hides_response_and_credentials(self):
        for method in ("GET", "POST"):
            with self.subTest(method=method):
                self.http.reset_mock()
                denied = response(403)
                self.http.side_effect = [denied]
                with self.assertRaises(self.ns["CloudHTTPError"]) as raised:
                    self.ns["request_json"](
                        method,
                        self.ns["FLINK_URL"],
                        auth=(self.cfg["FLINK_API_KEY"], self.cfg["FLINK_API_SECRET"]),
                        operation="Synthetic Flink request",
                    )
                self.assertEqual(raised.exception.status, 403)
                self.assertEqual(raised.exception.method, method)
                self.assertIn(method, str(raised.exception))
                self.assertIn("403", str(raised.exception))
                self.assertEqual(self.methods(), [method])
                self.assert_safe_diagnostic(raised.exception)


if __name__ == "__main__":
    unittest.main()
