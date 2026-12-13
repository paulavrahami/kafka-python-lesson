"""Gradio UI checks without a paid model call or a live database."""
from __future__ import annotations

import html
import json
import os
import socket
import unittest
from urllib.request import urlopen
from unittest.mock import patch

from doris_mcp_lab import chat_ui
from doris_mcp_lab.bridge import MCPConfig


def fixture_config():
    return MCPConfig(port=19030, user="gradio_reader", password="fixture-doris-password",
                     database="lab_gradio_test")


def registered_function(app, name="respond"):
    return next(function.fn for function in app.fns.values() if function.fn.__name__ == name)


def component(app, elem_id):
    return next(block for block in app.blocks.values() if getattr(block, "elem_id", None) == elem_id)


class DorisGradioTests(unittest.TestCase):
    def setUp(self):
        self.config = fixture_config()
        self.key = "fixture-openai-secret"
        self.apps = []

    def tearDown(self):
        for app in self.apps:
            app.close()

    def create(self, **kwargs):
        app = chat_ui.create_chat_interface(config=self.config, api_key=kwargs.pop("api_key", self.key), **kwargs)
        self.apps.append(app)
        return app

    def result(self, **overrides):
        result = {
            "status": "LIVE_MCP_ANSWER", "model": "fixture-model",
            "answer_he": "נמצאו 5 אירועים ו־4 פניות.",
            "query_evidence_available": True,
            "usage": {"input_tokens": 30, "output_tokens": 20, "total_tokens": 50},
            "llm_requests": 2,
            "tool_trace": [{"name": "doris_query_execute_query", "arguments": {
                "sql": "SELECT COUNT(*) FROM `lake`.`lab_gradio_test`.`ticket_events`"},
                "result": {"rows": [[5]], "truncated": False}}],
        }
        result.update(overrides)
        return result

    def test_constructing_interface_is_offline_and_credentials_are_not_serialized(self):
        with patch.object(chat_ui, "ask_doris_sync") as backend:
            app = self.create(model="fixture-model")
            backend.assert_not_called()
        serialized = json.dumps(app.config, ensure_ascii=False)
        self.assertNotIn(self.key, serialized)
        self.assertNotIn(self.config.password, serialized)
        self.assertFalse(app.is_running)
        self.assertFalse(app.analytics_enabled)
        self.assertTrue(component(app, "doris-chat").rtl)
        self.assertTrue(component(app, "doris-question").rtl)
        self.assertEqual(component(app, "doris-question").text_align, "right")
        self.assertFalse(component(app, "doris-chat").render_markdown)
        self.assertTrue(component(app, "doris-chat").sanitize_html)

    def test_missing_key_is_visible_and_cannot_invoke_backend(self):
        app = self.create(api_key="")
        self.assertFalse(component(app, "doris-ask").interactive)
        self.assertFalse(component(app, "doris-question").interactive)
        self.assertIn(".env", component(app, "doris-status").value)
        with patch.object(chat_ui, "ask_doris_sync") as backend:
            outputs = list(registered_function(app)("כמה אירועים?", [], "fixture-model"))
            backend.assert_not_called()
        self.assertEqual(len(outputs), 1)
        self.assertIn(".env", outputs[-1][2])
        self.assertFalse(outputs[-1][6]["interactive"])

    def test_question_progress_answer_and_evidence_use_existing_client(self):
        app = self.create(model="fixture-model")
        with patch.object(chat_ui, "ask_doris_sync", return_value=self.result()) as backend:
            request = registered_function(app)("  כמה אירועים?  ", [], "fixture-model")
            busy = next(request)
            backend.assert_not_called()
            self.assertFalse(busy[0]["interactive"])
            self.assertFalse(busy[6]["interactive"])
            self.assertEqual(busy[1], [{"role": "user", "content": "כמה אירועים?"}])
            done = next(request)
            self.assertRaises(StopIteration, next, request)
        backend.assert_called_once_with("כמה אירועים?", config=self.config, api_key=self.key, model="fixture-model")
        self.assertTrue(done[6]["interactive"])
        self.assertIn("5 אירועים", done[1][-1]["content"])
        self.assertIn("SELECT COUNT(*)", done[3])
        self.assertEqual(json.loads(done[4])["usage"]["total_tokens"], 50)
        self.assertIn("50", done[5])

    def test_gradio6_history_roundtrip_is_displayed_but_not_sent_to_model(self):
        app = self.create()
        chat = component(app, "doris-chat")
        previous = [{"role": "user", "content": "שאלה קודמת"},
                    {"role": "assistant", "content": "תשובה קודמת"}]
        actual_preprocessed = chat.preprocess(chat.postprocess(previous))
        self.assertIsInstance(actual_preprocessed[0]["content"], list)
        with patch.object(chat_ui, "ask_doris_sync", return_value=self.result()) as backend:
            done = list(registered_function(app)("שאלה חדשה", actual_preprocessed, "fixture-model"))[-1]
        self.assertEqual(len(done[1]), 4)
        self.assertEqual(done[1][:2], previous)
        self.assertEqual(backend.call_args.args, ("שאלה חדשה",))
        self.assertNotIn("history", backend.call_args.kwargs)

    def test_answer_trace_history_and_errors_redact_credentials(self):
        app = self.create()
        raw = f"<script>alert(1)</script> {self.key} {self.config.password}"
        result = self.result(answer_he=raw, tool_trace=[{"arguments": {"sql": raw}, "result": raw}])
        history = [{"role": "user", "content": raw}]
        with patch.object(chat_ui, "ask_doris_sync", return_value=result):
            done = list(registered_function(app)("שאלה", history, "fixture-model"))[-1]
        serialized = json.dumps(done, ensure_ascii=False)
        self.assertNotIn(self.key, serialized)
        self.assertNotIn(self.config.password, serialized)
        self.assertIn("[REDACTED]", serialized)
        # Gradio's sanitizer alone still renders permitted HTML. Chat messages
        # must be explicitly escaped; Code components receive their literal text.
        for message in done[1]:
            self.assertNotIn("<script>", message["content"])
        self.assertIn("&lt;script&gt;", done[1][-1]["content"])
        self.assertFalse(component(app, "doris-chat").render_markdown)
        self.assertTrue(component(app, "doris-chat").sanitize_html)
        with patch.object(chat_ui, "ask_doris_sync", side_effect=RuntimeError(raw)):
            failed = list(registered_function(app)("שאלה", [], "fixture-model"))[-1]
        serialized = json.dumps(failed, ensure_ascii=False)
        self.assertNotIn(self.key, serialized)
        self.assertNotIn(self.config.password, serialized)
        self.assertNotIn("<script>", failed[1][-1]["content"])
        self.assertIn("&lt;script&gt;", failed[1][-1]["content"])
        self.assertTrue(failed[6]["interactive"])

    def test_html_is_literal_and_history_escaping_is_idempotent(self):
        app = self.create()
        chat = component(app, "doris-chat")
        question = '<b>שאלה</b> &lt;literal&gt; & "quotes"'
        answer = '<img src="https://example.invalid/image"> &amp; <i>תשובה</i>'
        with patch.object(chat_ui, "ask_doris_sync", return_value=self.result(answer_he=answer)) as backend:
            first = list(registered_function(app)(question, [], "fixture-model"))[-1]
            expected = [{"role": "user", "content": html.escape(question)},
                        {"role": "assistant", "content": html.escape(answer)}]
            self.assertEqual(first[1], expected)
            self.assertEqual(html.unescape(first[1][0]["content"]), question)
            self.assertEqual(html.unescape(first[1][1]["content"]), answer)
            history = first[1]
            for _ in range(2):
                history = chat.preprocess(chat.postprocess(history))
                history = list(registered_function(app)("עוד שאלה", history, "fixture-model"))[-1][1]
                self.assertEqual(history[:2], expected)
            self.assertEqual(backend.call_args_list[0].args, (question,))

    def test_loopback_proxy_exclusions_merge_without_changing_proxy_settings(self):
        environment = {
            "NO_PROXY": "internal.example,127.0.0.1",
            "no_proxy": "localhost,.corp.example",
            "HTTP_PROXY": "http://proxy.example:8080",
            "HTTPS_PROXY": "http://proxy.example:8443",
            "http_proxy": "http://other-proxy.example:8080",
            "ALL_PROXY": "socks5://proxy.example:1080",
        }
        # Use an ordinary mapping: Windows os.environ folds key case and cannot
        # represent distinct uppercase/lowercase proxy settings for this check.
        with patch.object(chat_ui.os, "environ", dict(environment)):
            chat_ui._allow_loopback_without_proxy()
            expected = "internal.example,127.0.0.1,localhost,.corp.example,::1"
            self.assertEqual(os.environ["NO_PROXY"], expected)
            self.assertEqual(os.environ["no_proxy"], expected)
            for name, value in environment.items():
                if name not in {"NO_PROXY", "no_proxy"}:
                    self.assertEqual(os.environ[name], value)
            chat_ui._allow_loopback_without_proxy()
            self.assertEqual(os.environ["NO_PROXY"], expected)

    def test_bad_input_does_not_reach_backend(self):
        app = self.create()
        with patch.object(chat_ui, "ask_doris_sync") as backend:
            for question, model in [("", "fixture-model"), ("שאלה", ""), ("א" * 4001, "fixture-model")]:
                result = list(registered_function(app)(question, [], model))
                self.assertEqual(len(result), 1)
            backend.assert_not_called()

    def test_click_and_enter_share_a_single_serial_queue(self):
        app = self.create()
        dependency = next(d for d in app.config["dependencies"] if d["api_name"] == "ask_doris")
        self.assertEqual({target[1] for target in dependency["targets"]}, {"click", "submit"})
        self.assertEqual(dependency["trigger_mode"], "once")
        function = next(f for f in app.fns.values() if f.fn.__name__ == "respond")
        self.assertEqual(function.concurrency_limit, 1)
        self.assertEqual(function.concurrency_id, "doris-question")

    def test_local_launch_is_nonblocking_and_relaunch_closes_previous(self):
        with patch.object(chat_ui, "ask_doris_sync") as backend:
            first = chat_ui.launch_chat_interface(config=self.config, api_key=self.key,
                                                  model="fixture-model", inline=False)
            self.apps.append(first)
            self.assertTrue(first.is_running)
            self.assertTrue(first.local_url.startswith("http://127.0.0.1:"))
            self.assertFalse(first.share)
            self.assertFalse(first.mcp_server)
            with urlopen(first.local_url + "config", timeout=10) as response:
                config = response.read().decode()
            self.assertNotIn(self.key, config)
            self.assertNotIn(self.config.password, config)
            second = chat_ui.launch_chat_interface(config=self.config, api_key=self.key,
                                                   model="fixture-model", previous=first, inline=False)
            self.apps.append(second)
            self.assertFalse(first.is_running)
            self.assertTrue(second.is_running)
            self.assertFalse(second.share)
            with urlopen(second.local_url, timeout=10) as response:
                self.assertEqual(response.status, 200)
            port = second.server_port
            second.close()
            self.assertFalse(second.is_running)
            with socket.socket() as probe:
                self.assertNotEqual(probe.connect_ex(("127.0.0.1", port)), 0)
            backend.assert_not_called()


if __name__ == "__main__":
    unittest.main()
