"""Gradio behavior checks with labeled fixtures, never a paid model or live Cube."""
from __future__ import annotations

import html
import json
import socket
import unittest
from urllib.request import urlopen
from unittest.mock import patch

from cube_stack import chat_ui


def callback(app, name="respond"):
    return next(function.fn for function in app.fns.values() if function.fn.__name__ == name)


def component(app, elem_id):
    return next(block for block in app.blocks.values() if getattr(block, "elem_id", None) == elem_id)


def catalog_result():
    model = {
        "cube": {"name": "TicketEvents", "title": "אירועי פניות", "description": "היסטוריית אירועים לבדיקה"},
        "measures": [{"name": "TicketEvents.event_count", "title": "מספר אירועים",
                      "description": "אירועים תקינים", "type": "number"}],
        "dimensions": [{"name": "TicketEvents.priority", "title": "עדיפות בעת האירוע",
                        "description": "ערך היסטורי, לא מצב נוכחי", "type": "string"}],
        "grain_note": "רשומה היא אירוע; המודל אינו מצב הפנייה הנוכחי.",
    }
    return {"status": "LIVE_MCP_CATALOG", "model": model, "mcp_transport": "stdio",
            "tool_trace": [{"name": "get_semantic_model", "arguments": {}, "result": model, "is_error": False}]}


class CubeGradioTests(unittest.TestCase):
    def setUp(self):
        self.key = "fixture-openai-secret"
        self.cube_url = "http://127.0.0.1:14000"
        self.apps = []

    def tearDown(self):
        for app in self.apps:
            app.close()

    def create(self, **kwargs):
        app = chat_ui.create_chat_interface(cube_url=self.cube_url,
                                            api_key=kwargs.pop("api_key", self.key), **kwargs)
        self.apps.append(app)
        return app

    def answer(self, **overrides):
        query = {"measures": ["TicketEvents.event_count"],
                 "filters": [{"member": "TicketEvents.priority", "operator": "equals", "values": ["high"]}]}
        result = {
            "status": "LIVE_MCP_ANSWER", "model": "fixture-model",
            "answer_he": "נמצאו 3 אירועים בהיסטוריית האירועים.",
            "query_evidence_available": True,
            "usage": {"input_tokens": 30, "output_tokens": 20, "total_tokens": 50}, "llm_requests": 2,
            "tool_trace": [
                {"name": "query_metrics", "arguments": {"query": {"unvalidated": True}},
                 "result": {"status": "LIVE_CUBE_QUERY", "query": query,
                            "data": [{"TicketEvents.event_count": "3"}]}, "is_error": False},
                {"name": "explain_query", "arguments": {"sql": "MODEL_SQL_MUST_NOT_BE_DISPLAYED"},
                 "result": {"query": query, "sql": "SELECT COUNT(*) FROM events WHERE priority = ?",
                            "parameters": ["high"]}, "is_error": False},
            ],
        }
        result.update(overrides)
        return result

    def test_construction_is_offline_and_key_not_in_serializable_config(self):
        with patch.object(chat_ui, "ask_cube_sync") as ask, patch.object(chat_ui, "get_cube_catalog_sync") as catalog:
            app = self.create(model="fixture-model")
            ask.assert_not_called()
            catalog.assert_not_called()
        self.assertNotIn(self.key, json.dumps(app.config, ensure_ascii=False))
        self.assertFalse(app.is_running)
        self.assertFalse(app.analytics_enabled)
        self.assertTrue(component(app, "cube-chat").rtl)
        self.assertTrue(component(app, "cube-question").rtl)
        self.assertEqual(component(app, "cube-question").text_align, "right")
        self.assertFalse(component(app, "cube-chat").render_markdown)
        self.assertTrue(component(app, "cube-chat").sanitize_html)
        self.assertEqual(component(app, "cube-catalog").value, "")

    def test_missing_key_blocks_chat_but_catalog_stays_available(self):
        app = self.create(api_key="")
        self.assertFalse(component(app, "cube-ask").interactive)
        self.assertFalse(component(app, "cube-question").interactive)
        self.assertIn(".env", component(app, "cube-status").value)
        with patch.object(chat_ui, "ask_cube_sync") as ask:
            result = list(callback(app)("כמה אירועים?", [], "fixture-model"))
            ask.assert_not_called()
        self.assertEqual(len(result), 1)
        self.assertFalse(result[-1][8]["interactive"])
        with patch.object(chat_ui, "get_cube_catalog_sync", return_value=catalog_result()) as catalog:
            values = list(callback(app, "refresh_catalog")())
        catalog.assert_called_once_with(cube_url=self.cube_url)
        self.assertIn("TicketEvents.event_count", values[-1][1])
        self.assertFalse(values[-1][4]["interactive"])
        self.assertTrue(values[-1][3]["interactive"])

    def test_chat_progress_blocks_controls_and_uses_returned_query_sql_parameters(self):
        app = self.create()
        with patch.object(chat_ui, "ask_cube_sync", return_value=self.answer()) as ask:
            pending = callback(app)("  כמה אירועים?  ", [], "fixture-model")
            busy = next(pending)
            ask.assert_not_called()
            for index in (0, 8, 9, 10, 11, 12):
                self.assertFalse(busy[index]["interactive"])
            self.assertEqual(busy[3:8], ("", "", "", "", ""))
            done = next(pending)
            self.assertRaises(StopIteration, next, pending)
        ask.assert_called_once_with("כמה אירועים?", cube_url=self.cube_url,
                                    api_key=self.key, model="fixture-model")
        self.assertIn("3 אירועים", done[1][-1]["content"])
        self.assertEqual(json.loads(done[3])[0]["measures"], ["TicketEvents.event_count"])
        self.assertNotIn("unvalidated", done[3])
        self.assertIn("SELECT COUNT(*)", done[4])
        self.assertNotIn("MODEL_SQL_MUST_NOT_BE_DISPLAYED", done[4])
        self.assertEqual(json.loads(done[5])[0]["parameters"], ["high"])
        self.assertEqual(json.loads(done[6])["usage"]["total_tokens"], 50)
        self.assertIn("50", done[7])
        for index in (0, 8, 9, 10, 11, 12):
            self.assertTrue(done[index]["interactive"])

    def test_failed_or_missing_explain_query_does_not_invent_sql(self):
        app = self.create()
        trace = self.answer()["tool_trace"]
        trace[1]["is_error"] = True
        trace[1]["result"] = {"sql": "UNSUCCESSFUL_SQL", "parameters": [], "error": "fixture failure"}
        with patch.object(chat_ui, "ask_cube_sync", return_value=self.answer(tool_trace=trace)):
            done = list(callback(app)("כמה אירועים?", [], "fixture-model"))[-1]
        self.assertEqual(done[4:6], ("", ""))
        self.assertIn("לא הוחזר SQL", done[7])
        self.assertIn("UNSUCCESSFUL_SQL", done[6])  # visible as the failed raw MCP output

    def test_display_history_survives_gradio6_roundtrip_but_is_not_sent_to_backend(self):
        app = self.create()
        chat = component(app, "cube-chat")
        previous = [{"role": "user", "content": "שאלה קודמת"},
                    {"role": "assistant", "content": "תשובה קודמת"}]
        incoming = chat.preprocess(chat.postprocess(previous))
        self.assertIsInstance(incoming[0]["content"], list)
        with patch.object(chat_ui, "ask_cube_sync", return_value=self.answer()) as ask:
            done = list(callback(app)("שאלה חדשה", incoming, "fixture-model"))[-1]
        self.assertEqual(done[1][:2], previous)
        self.assertEqual(len(done[1]), 4)
        self.assertEqual(ask.call_args.args, ("שאלה חדשה",))
        self.assertNotIn("history", ask.call_args.kwargs)

    def test_answer_evidence_history_and_errors_redact_and_escape(self):
        app = self.create()
        raw = f'<img src="https://example.invalid/image"> {self.key} sk-othersecret123 eyJfixture.payload.signature'
        result = self.answer(answer_he=raw, tool_trace=[{
            "name": "explain_query", "arguments": {}, "is_error": False,
            "result": {"query": {"note": raw}, "sql": raw, "parameters": [raw]},
        }])
        with patch.object(chat_ui, "ask_cube_sync", return_value=result):
            done = list(callback(app)("שאלה", [{"role": "user", "content": raw}], "fixture-model"))[-1]
        serialized = json.dumps(done, ensure_ascii=False)
        for secret in (self.key, "sk-othersecret123", "eyJfixture.payload.signature"):
            self.assertNotIn(secret, serialized)
        self.assertIn("[REDACTED]", serialized)
        for message in done[1]:
            self.assertNotIn("<img", message["content"])
        self.assertIn("&lt;img", done[1][-1]["content"])
        with patch.object(chat_ui, "ask_cube_sync", side_effect=RuntimeError(raw)):
            failed = list(callback(app)("שאלה", [], "fixture-model"))[-1]
        self.assertNotIn(self.key, json.dumps(failed, ensure_ascii=False))
        self.assertIn("&lt;img", failed[1][-1]["content"])
        self.assertEqual(failed[3:8], ("", "", "", "", ""))
        self.assertTrue(failed[8]["interactive"])

    def test_literal_html_escaping_is_stable_across_history_roundtrips(self):
        app = self.create()
        chat = component(app, "cube-chat")
        question = '<b>שאלה</b> &lt;literal&gt; & "quotes"'
        answer = "<i>תשובה</i> &amp;"
        with patch.object(chat_ui, "ask_cube_sync", return_value=self.answer(answer_he=answer)):
            first = list(callback(app)(question, [], "fixture-model"))[-1]
            expected = [{"role": "user", "content": html.escape(question)},
                        {"role": "assistant", "content": html.escape(answer)}]
            self.assertEqual(first[1], expected)
            history = first[1]
            for _ in range(2):
                history = chat.preprocess(chat.postprocess(history))
                history = list(callback(app)("עוד שאלה", history, "fixture-model"))[-1][1]
                self.assertEqual(history[:2], expected)

    def test_catalog_success_shows_members_grain_and_redacted_raw_evidence(self):
        app = self.create()
        fixture = catalog_result()
        fixture["model"]["cube"]["description"] = "<script>alert(1)</script> " + self.key
        with patch.object(chat_ui, "ask_cube_sync") as ask, patch.object(
                chat_ui, "get_cube_catalog_sync", return_value=fixture) as catalog:
            pending = callback(app, "refresh_catalog")()
            busy = next(pending)
            catalog.assert_not_called()
            self.assertEqual(busy[1:3], ("", ""))
            for update in busy[3:]:
                self.assertFalse(update["interactive"])
            done = next(pending)
            self.assertRaises(StopIteration, next, pending)
            ask.assert_not_called()
        catalog.assert_called_once_with(cube_url=self.cube_url)
        self.assertIn("מספר אירועים", done[1])
        self.assertIn("TicketEvents.priority", done[1])
        self.assertIn("רשומה היא אירוע", done[1])
        self.assertIn("טיפוס", done[1])
        self.assertIn("dir=\"ltr\"", done[1])
        self.assertNotIn("<script>", done[1])
        self.assertIn("&lt;script&gt;", done[1])
        self.assertNotIn(self.key, json.dumps(done, ensure_ascii=False))
        self.assertEqual(json.loads(done[2])["status"], "LIVE_MCP_CATALOG")
        self.assertTrue(all(update["interactive"] for update in done[3:]))

    def test_catalog_failure_clears_previous_success_including_raw_json(self):
        app = self.create()
        refresh = callback(app, "refresh_catalog")
        with patch.object(chat_ui, "get_cube_catalog_sync", return_value=catalog_result()):
            success = list(refresh())[-1]
        self.assertIn("TicketEvents", success[1])
        with patch.object(chat_ui, "get_cube_catalog_sync", side_effect=RuntimeError("offline " + self.key)):
            failed = list(refresh())
        for state in failed:
            self.assertEqual(state[1:3], ("", ""))
            self.assertNotIn("TicketEvents", state[1])
            self.assertNotIn(self.key, json.dumps(state, ensure_ascii=False))
        self.assertIn("נכשלה", failed[-1][0])
        self.assertTrue(failed[-1][3]["interactive"])

    def test_malformed_catalog_and_bad_questions_do_not_appear_successful(self):
        app = self.create()
        with patch.object(chat_ui, "get_cube_catalog_sync", return_value={"status": "CACHED", "model": {}}):
            done = list(callback(app, "refresh_catalog")())[-1]
        self.assertEqual(done[1:3], ("", ""))
        self.assertIn("נכשלה", done[0])
        with patch.object(chat_ui, "ask_cube_sync") as ask:
            for question, model in [("", "fixture-model"), ("שאלה", ""), ("א" * 4001, "fixture-model")]:
                outputs = list(callback(app)(question, [], model))
                self.assertEqual(len(outputs), 1)
            ask.assert_not_called()

    def test_click_enter_and_catalog_share_serial_private_queue(self):
        app = self.create()
        dependency = next(d for d in app.config["dependencies"] if d["api_name"] == "ask_cube")
        self.assertEqual({target[1] for target in dependency["targets"]}, {"click", "submit"})
        self.assertEqual(dependency["trigger_mode"], "once")
        for name in ("respond", "refresh_catalog"):
            function = next(f for f in app.fns.values() if f.fn.__name__ == name)
            self.assertEqual(function.concurrency_limit, 1)
            self.assertEqual(function.concurrency_id, "cube-mcp")
        self.assertTrue(all(d["api_visibility"] == "private" for d in app.config["dependencies"]))

    def test_local_nonblocking_launch_replaces_previous_and_never_calls_backends(self):
        with patch.object(chat_ui, "ask_cube_sync") as ask, patch.object(chat_ui, "get_cube_catalog_sync") as catalog:
            first = chat_ui.launch_chat_interface(cube_url=self.cube_url, api_key=self.key,
                                                 model="fixture-model", inline=False)
            self.apps.append(first)
            self.assertTrue(first.is_running)
            self.assertTrue(first.local_url.startswith("http://127.0.0.1:"))
            self.assertFalse(first.share)
            self.assertFalse(first.mcp_server)
            with urlopen(first.local_url + "config", timeout=10) as response:
                config = response.read().decode()
            self.assertNotIn(self.key, config)
            self.assertIn("cube-catalog-refresh", config)
            second = chat_ui.launch_chat_interface(cube_url=self.cube_url, api_key=self.key,
                                                  model="fixture-model", previous=first, inline=False)
            self.apps.append(second)
            self.assertFalse(first.is_running)
            self.assertTrue(second.is_running)
            with urlopen(second.local_url, timeout=10) as response:
                self.assertEqual(response.status, 200)
            port = second.server_port
            second.close()
            self.assertFalse(second.is_running)
            with socket.socket() as probe:
                self.assertNotEqual(probe.connect_ex(("127.0.0.1", port)), 0)
            ask.assert_not_called()
            catalog.assert_not_called()


if __name__ == "__main__":
    unittest.main()
