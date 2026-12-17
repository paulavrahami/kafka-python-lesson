"""Ontop UI checks with explicit mocks; no model, database or listening socket."""
from __future__ import annotations

import html
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

import gradio as gr

from ontop_bank_poc import chat_ui


class FixtureLab:
    """Only local metadata/lifecycle; never represents a real endpoint."""

    def __init__(self, *, live=True, endpoint_ready=True):
        self.live = live
        self.closed = False
        self.cleanup_started = False
        self.endpoint_ready = endpoint_ready
        self.model_reads = 0

    @property
    def state(self):
        return {"live": self.live, "closed": self.closed, "cleanup_started": self.cleanup_started,
                "endpoint_ready": self.endpoint_ready}

    @property
    def ontology(self):
        self.model_reads += 1
        return "@prefix bank: <https://example.org/bank/> .\nbank:Employee a owl:Class ."

    @property
    def mapping(self):
        self.model_reads += 1
        return "[MappingDeclaration] @collection [[\nsource SELECT person_name FROM fixture_schema.employees\n]]"


def component(demo, elem_id):
    return next(block for block in demo.blocks.values() if getattr(block, "elem_id", None) == elem_id)


def fixture_result(**changes):
    """Deliberately labeled, mocked evidence for UI behavior only."""
    result = {
        "status": "LIVE_ONTOP_ANSWER", "answer_he": "תוצאת בדיקה מדומה בלבד: נמצאו עובדים.",
        "sparql": "PREFIX bank: <https://example.org/bank/>\nSELECT ?name WHERE { ?p a bank:Employee; bank:personName ?name } LIMIT 10",
        "columns": ["name", "balance"],
        "rows": [{"name": "שם בדיקה", "balance": "9007199254740993.01"}, {"name": "עוד שם", "balance": None}],
        "sql": "SELECT person_name, balance FROM fixture_only.employees",
        "warnings": [], "usage": {"input_tokens": 24, "output_tokens": 12, "total_tokens": 36},
        "evidence": {"query_executed": True, "row_count": 2, "truncated": False, "source": "MOCK_ONLY"},
    }
    result.update(changes)
    return result


class OntopGradioTests(unittest.TestCase):
    def setUp(self):
        self.lab = FixtureLab()
        self.key = "fixture-ontop-openai-secret"
        self.apps = []

    def tearDown(self):
        for demo in self.apps:
            chat_ui.close_chat_interface(demo)

    def create(self, **kwargs):
        demo = chat_ui.create_chat_interface(lab=kwargs.pop("lab", self.lab),
                                             api_key=kwargs.pop("api_key", self.key), **kwargs)
        self.apps.append(demo)
        return demo

    def test_construction_is_offline_and_credentials_are_not_serialized(self):
        with patch.object(chat_ui, "ask_ontop_sync") as backend, \
                patch("httpx.Client.request", side_effect=AssertionError("network during construction")), \
                patch("subprocess.run", side_effect=AssertionError("subprocess during construction")):
            demo = self.create(model="fixture-model")
        backend.assert_not_called()
        self.assertEqual(self.lab.model_reads, 0)
        self.assertFalse(demo.is_running)
        self.assertFalse(demo.analytics_enabled)
        serialized = json.dumps(demo.config, ensure_ascii=False)
        self.assertNotIn(self.key, serialized)
        self.assertFalse(any(c["type"] == "state" for c in demo.config["components"]))
        self.assertTrue(component(demo, "ontop-chat").rtl)
        self.assertTrue(component(demo, "ontop-question").rtl)
        self.assertEqual(component(demo, "ontop-question").text_align, "right")
        self.assertFalse(component(demo, "ontop-chat").render_markdown)
        self.assertTrue(component(demo, "ontop-chat").sanitize_html)
        self.assertFalse(component(demo, "ontop-chat").allow_tags)
        self.assertEqual(component(demo, "ontop-ontology").value, "")

    def test_missing_key_blocks_model_requests_but_reads_actual_lab_metadata(self):
        demo = self.create(api_key="")
        self.assertFalse(component(demo, "ontop-ask").interactive)
        self.assertFalse(component(demo, "ontop-question").interactive)
        self.assertIn(".env", component(demo, "ontop-status").value)
        with patch.object(chat_ui, "ask_ontop_sync") as backend:
            rejected = demo.ontop_callbacks["ask"]("מי העובדים?")
            model = demo.ontop_callbacks["refresh_model"]()
        backend.assert_not_called()
        self.assertEqual(rejected["status"], "NO_API_KEY")
        self.assertFalse(rejected["evidence"]["query_executed"])
        self.assertEqual(model[1], self.lab.ontology)
        self.assertEqual(model[2], self.lab.mapping)
        self.assertFalse(model[5]["interactive"])

    def test_offline_and_not_ready_states_never_call_backend_or_show_live_rows(self):
        for live, ready, code in [(False, False, "OFFLINE_SKIPPED"), (True, False, "LAB_NOT_READY")]:
            with self.subTest(code=code):
                lab = FixtureLab(live=live, endpoint_ready=ready)
                demo = self.create(lab=lab)
                with patch.object(chat_ui, "ask_ontop_sync") as backend:
                    answer = demo.ontop_callbacks["ask"]("כמה לקוחות?")
                    shown = list(demo.ontop_callbacks["respond"]("כמה לקוחות?", [], "fixture-model", False))
                    metadata = demo.ontop_callbacks["refresh_model"]()
                backend.assert_not_called()
                self.assertEqual(answer["status"], code)
                self.assertEqual(len(shown), 1)
                self.assertEqual(shown[0][4], {"headers": [], "data": []})
                self.assertIn("bank:Employee", metadata[1])
                self.assertFalse(metadata[5]["interactive"])

    def test_each_request_rechecks_readiness_and_refresh_can_enable_started_lab(self):
        self.lab.endpoint_ready = False
        demo = self.create()
        self.lab.endpoint_ready = True
        self.assertTrue(demo.ontop_callbacks["refresh_model"]()[5]["interactive"])
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result()) as backend:
            self.assertEqual(demo.ontop_callbacks["ask"]("מי העובדים?")["status"], "LIVE_ONTOP_ANSWER")
            self.lab.cleanup_started = True
            rejected = demo.ontop_callbacks["ask"]("ומי הלקוחות?")
        self.assertEqual(backend.call_count, 1)
        self.assertEqual(rejected["status"], "LAB_CLOSED")
        self.assertEqual(rejected["rows"], [])
        self.assertEqual(demo.ontop_callbacks["refresh_model"]()[1:3], ("", ""))

    def test_progress_clears_previous_evidence_and_returns_exact_query_rows_and_sql(self):
        demo = self.create()
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result()) as backend:
            pending = demo.ontop_callbacks["respond"]("  מי העובדים?  ", [], "fixture-model", True)
            busy = next(pending)
            backend.assert_not_called()
            self.assertEqual(busy[3:8], ("", {"headers": [], "data": []}, "", "", ""))
            for index in (0, 8, 9, 10, 11, 12, 13):
                self.assertFalse(busy[index]["interactive"])
            done = next(pending)
            self.assertRaises(StopIteration, next, pending)
        backend.assert_called_once_with("מי העובדים?", lab=self.lab, api_key=self.key,
                                        model="fixture-model", include_sql=True)
        self.assertEqual(done[3], fixture_result()["sparql"])
        self.assertEqual(done[4]["headers"], ["name", "balance"])
        self.assertEqual(done[4]["data"], [["שם בדיקה", "9007199254740993.01"], ["עוד שם", None]])
        self.assertEqual(component(demo, "ontop-rows").postprocess(done[4]).data, done[4]["data"])
        self.assertEqual(done[5], fixture_result()["sql"])
        self.assertTrue(json.loads(done[6])["evidence"]["query_executed"])
        self.assertEqual(json.loads(done[7])["total_tokens"], 36)
        self.assertTrue(done[8]["interactive"])

    def test_api_uses_configured_model_and_sql_requires_explicit_checkbox(self):
        demo = self.create(model="configured-model")
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result()) as backend:
            answer = demo.ontop_callbacks["ask"]("מי העובדים?")
        self.assertEqual(backend.call_args.kwargs["model"], "configured-model")
        self.assertIs(backend.call_args.kwargs["include_sql"], False)
        self.assertEqual(answer["sql"], "")
        self.assertNotIn("history", backend.call_args.kwargs)

    def test_summary_failure_preserves_actual_rows_and_validated_sparql(self):
        demo = self.create()
        result = fixture_result(status="LIVE_ONTOP_ROWS_ONLY", answer_he="הניסוח לא הושלם; הנתונים זמינים בטבלה.",
                                warnings=["ניסוח התשובה נכשל."])
        with patch.object(chat_ui, "ask_ontop_sync", return_value=result):
            done = list(demo.ontop_callbacks["respond"]("מי העובדים?", [], "fixture-model", True))[-1]
        self.assertIn("LIVE_ONTOP_ROWS_ONLY", done[2])
        self.assertEqual(done[3], result["sparql"])
        self.assertEqual(done[4]["data"][0][1], "9007199254740993.01")
        self.assertEqual(done[5], result["sql"])
        self.assertEqual(json.loads(done[6])["warnings"], result["warnings"])

    def test_zero_rows_are_a_live_result_but_missing_execution_evidence_is_not(self):
        demo = self.create()
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result(
                rows=[], evidence={"query_executed": True, "row_count": 0, "truncated": False})):
            empty = demo.ontop_callbacks["ask"]("האם יש התאמות?")
        self.assertEqual(empty["status"], "LIVE_ONTOP_ANSWER")
        self.assertEqual(empty["rows"], [])
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result(evidence={"query_executed": False})):
            failed = demo.ontop_callbacks["ask"]("מי העובדים?")
        self.assertEqual(failed["status"], "REQUEST_FAILED")
        self.assertEqual(failed["rows"], [])
        self.assertEqual(failed["sparql"], "")

    def test_clarification_and_schema_explanations_clear_data_fields(self):
        demo = self.create()
        for code in ("CLARIFICATION_REQUIRED", "MODEL_EXPLANATION_ONLY", "OFFLINE_SKIPPED"):
            with self.subTest(status=code), patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result(status=code)):
                result = demo.ontop_callbacks["ask"]("מה אפשר לדעת?", include_sql=True)
            self.assertEqual(result["status"], code)
            self.assertEqual(result["rows"], [])
            self.assertEqual(result["sparql"], "")
            self.assertEqual(result["sql"], "")

    def test_hebrew_history_survives_gradio6_roundtrips_and_never_reaches_backend(self):
        demo = self.create()
        chat = component(demo, "ontop-chat")
        question = '<b>שאלה</b> &lt;literal&gt; & "quotes"'
        answer = '<script>alert(1)</script> <img src="https://example.invalid/"> &amp;'
        expected = [{"role": "user", "content": html.escape(question)},
                    {"role": "assistant", "content": html.escape(answer)}]
        with patch.object(chat_ui, "ask_ontop_sync", return_value=fixture_result(answer_he=answer)) as backend:
            history = list(demo.ontop_callbacks["respond"](question, [], "fixture-model", False))[-1][1]
            self.assertEqual(history, expected)
            for _ in range(2):
                incoming = chat.preprocess(chat.postprocess(history))
                history = list(demo.ontop_callbacks["respond"]("שאלה חדשה", incoming, "fixture-model", False))[-1][1]
                self.assertEqual(history[:2], expected)
        self.assertEqual(backend.call_args.args, ("שאלה חדשה",))
        self.assertNotIn("history", backend.call_args.kwargs)
        self.assertNotIn("<script>", history[-1]["content"])

    def test_secrets_are_redacted_in_answers_rows_sql_evidence_history_and_model_default(self):
        demo = self.create(model=self.key)
        raw = self.key + " sk-fixture_secret_123 eyJfixture.payload.signature <img src=x>"
        result = fixture_result(answer_he=raw, sparql="SELECT ?x WHERE {} # " + raw,
                                rows=[{"name": raw}], sql="SELECT '" + raw + "'", warnings=[raw],
                                evidence={"query_executed": True, "note": raw})
        with patch.object(chat_ui, "ask_ontop_sync", return_value=result):
            done = list(demo.ontop_callbacks["respond"]("שאלה", [{"role": "user", "content": raw}],
                                                      "fixture-model", True))[-1]
        rendered = json.dumps(done, ensure_ascii=False) + json.dumps(demo.config, ensure_ascii=False)
        for secret in (self.key, "sk-fixture_secret_123", "eyJfixture.payload.signature"):
            self.assertNotIn(secret, rendered)
        self.assertIn("[REDACTED]", rendered)
        self.assertIn("&lt;img", done[1][-1]["content"])
        self.assertNotIn("<img", done[1][0]["content"])

    def test_known_execution_error_keeps_only_safe_attempted_query_without_rows(self):
        demo = self.create()
        error = chat_ui.OntopNaturalLanguageError("בדיקת כשל " + self.key + " <b>טקסט</b>")
        error.sparql = fixture_result()["sparql"]
        error.evidence = {"query_attempted": True, "query_executed": False}
        with patch.object(chat_ui, "ask_ontop_sync", side_effect=error):
            done = list(demo.ontop_callbacks["respond"]("מי העובדים?", [], "fixture-model", True))[-1]
        self.assertIn("REQUEST_FAILED", done[2])
        self.assertEqual(done[3], error.sparql)
        self.assertEqual(done[4], {"headers": [], "data": []})
        self.assertEqual(done[5], "")
        self.assertFalse(json.loads(done[6])["evidence"]["query_executed"])
        self.assertIn("&lt;b&gt;", done[1][-1]["content"])
        self.assertNotIn(self.key, json.dumps(done, ensure_ascii=False))

    def test_unknown_errors_are_safe_and_do_not_retain_previous_results(self):
        demo = self.create()
        with patch.object(chat_ui, "ask_ontop_sync", side_effect=RuntimeError("private-database-password " + self.key)):
            done = list(demo.ontop_callbacks["respond"]("מי העובדים?", [], "fixture-model", True))[-1]
        serialized = json.dumps(done, ensure_ascii=False)
        self.assertNotIn("private-database-password", serialized)
        self.assertNotIn(self.key, serialized)
        self.assertEqual(done[3:6], ("", {"headers": [], "data": []}, ""))
        self.assertTrue(done[8]["interactive"])

    def test_cleanup_between_yields_or_during_backend_prevents_late_live_display(self):
        demo = self.create()
        pending = demo.ontop_callbacks["respond"]("מי העובדים?", [], "fixture-model", True)
        next(pending)
        self.lab.cleanup_started = True
        with patch.object(chat_ui, "ask_ontop_sync") as backend:
            done = next(pending)
        backend.assert_not_called()
        self.assertIn("LAB_CLOSED", done[2])
        self.assertEqual(done[4]["data"], [])
        self.lab.cleanup_started = False

        def cleanup_during_call(*args, **kwargs):
            self.lab.closed = True
            return fixture_result()

        with patch.object(chat_ui, "ask_ontop_sync", side_effect=cleanup_during_call):
            result = demo.ontop_callbacks["ask"]("מי העובדים?")
        self.assertEqual(result["status"], "LAB_CLOSED")
        self.assertEqual(result["rows"], [])

    def test_bad_inputs_do_not_call_backend_and_clear_removes_transcript_and_details(self):
        demo = self.create()
        with patch.object(chat_ui, "ask_ontop_sync") as backend:
            for question, model, include_sql in [("", "fixture-model", False), ("א" * 4001, "fixture-model", False),
                                                  ("שאלה", "", False), ("שאלה", "fixture-model", "false")]:
                result = demo.ontop_callbacks["ask"](question, model, include_sql)
                self.assertEqual(result["status"], "INVALID_REQUEST")
        backend.assert_not_called()
        cleared = demo.ontop_callbacks["clear"]()
        self.assertEqual(cleared[1], [])
        self.assertEqual(cleared[3:8], ("", {"headers": [], "data": []}, "", "", ""))

    def test_one_queue_group_serializes_ui_and_stable_local_api_without_history_or_key_input(self):
        demo = self.create()
        api = next(dep for dep in demo.config["dependencies"] if dep["api_name"] == "ask")
        self.assertEqual(api["api_visibility"], "undocumented")
        self.assertEqual(len(api["inputs"]), 3)
        for function in demo.fns.values():
            if function.fn.__name__ in {"respond", "ask_api", "refresh_model", "clear_chat"}:
                self.assertEqual(function.concurrency_limit, 1)
                self.assertEqual(function.concurrency_id, "ontop-lab")
        ui = next(dep for dep in demo.config["dependencies"] if len(dep["targets"]) == 2)
        self.assertEqual({target[1] for target in ui["targets"]}, {"click", "submit"})
        self.assertEqual(ui["trigger_mode"], "once")
        self.assertEqual(ui["api_visibility"], "private")

    def test_launch_is_loopback_nonblocking_bounded_and_closes_previous_without_backend_calls(self):
        previous = self.create()
        environment = {"NO_PROXY": "existing.example,localhost", "no_proxy": "other.example", "HTTP_PROXY": "http://proxy.invalid"}
        with patch.dict(os.environ, environment, clear=True), patch.object(gr.Blocks, "launch") as launch, \
                patch.object(gr.Blocks, "queue", autospec=True, wraps=gr.Blocks.queue) as queue, \
                patch.object(chat_ui, "ask_ontop_sync") as backend:
            # Windows folds environment-variable names to uppercase. Capture
            # the effective values after patching, before the launcher merges
            # them, instead of assuming both differently cased keys survive.
            existing_hosts = {host for name in ("NO_PROXY", "no_proxy")
                              for host in os.environ.get(name, "").split(",") if host}
            demo = chat_ui.launch_chat_interface(lab=self.lab, api_key=self.key, model="fixture-model",
                                                 previous=previous, inline=False)
            self.apps.append(demo)
            self.assertEqual(os.environ["HTTP_PROXY"], "http://proxy.invalid")
            for name in ("NO_PROXY", "no_proxy"):
                for host in existing_hosts | {"localhost", "127.0.0.1", "::1"}:
                    self.assertIn(host, os.environ[name].split(","))
        backend.assert_not_called()
        kwargs = launch.call_args.kwargs
        self.assertEqual(kwargs["server_name"], "127.0.0.1")
        self.assertIsNone(kwargs["server_port"])
        self.assertFalse(kwargs["share"])
        self.assertFalse(kwargs["mcp_server"])
        self.assertFalse(kwargs["run_history"])
        self.assertFalse(kwargs["inbrowser"])
        self.assertFalse(kwargs["inline"])
        self.assertTrue(kwargs["prevent_thread_lock"])
        self.assertEqual(kwargs["blocked_paths"], [str(Path(__file__).resolve().parents[2])])
        self.assertEqual(queue.call_args.kwargs, {"default_concurrency_limit": 1, "max_size": 8, "api_open": False})
        self.assertEqual(previous.ontop_callbacks["ask"]("שאלה")["status"], "UI_CLOSED")

    def test_closed_lab_cannot_launch_and_failed_launch_invalidates_callbacks(self):
        self.lab.cleanup_started = True
        with patch.object(gr.Blocks, "launch") as launch:
            with self.assertRaisesRegex(RuntimeError, "המעבדה נסגרה"):
                chat_ui.launch_chat_interface(lab=self.lab, api_key=self.key)
        launch.assert_not_called()
        self.lab.cleanup_started = False
        demo = self.create()
        with patch.object(chat_ui, "create_chat_interface", return_value=demo), \
                patch.object(gr.Blocks, "launch", side_effect=OSError("fixture launch failed")):
            with self.assertRaisesRegex(OSError, "fixture launch failed"):
                chat_ui.launch_chat_interface(lab=self.lab, api_key=self.key)
        self.assertEqual(demo.ontop_callbacks["ask"]("שאלה")["status"], "UI_CLOSED")
        self.assertFalse(self.lab.closed)
        chat_ui.close_chat_interface(demo)
        chat_ui.close_chat_interface(None)


if __name__ == "__main__":
    unittest.main()
