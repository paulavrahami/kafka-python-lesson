"""Bounded OpenAI HTTP retries against MockTransport; no API or network calls."""
from __future__ import annotations

import asyncio
import copy
import io
import json
import sys
import traceback
import unittest
from contextlib import ExitStack, contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from unittest.mock import patch

import httpx

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from cube_stack import natural_language as nl

API_KEY = "sk-test-retry-secret-never-a-real-api-key"
RAW_ERROR = "private-provider-error-marker " + API_KEY
SUCCESS = {
    "id": "resp_mock_retry", "status": "completed",
    "output": [{"type": "message", "content": [{"type": "output_text", "text": json.dumps({
        "answer_kind": "model_explanation", "answer_he": "תשובת בדיקה ללא רשת"}, ensure_ascii=False)}]}],
    "usage": {"input_tokens": 10, "output_tokens": 7, "total_tokens": 17},
}


def payload():
    return {
        "model": "fixture-model", "store": False, "include": ["reasoning.encrypted_content"],
        "input": [{"role": "user", "content": "הסבר את המדד"},
                  {"type": "function_call_output", "call_id": "call_preserved", "output": '{"count": 2}'}],
        "tools": [{"type": "function", "name": "query_metrics", "parameters": {"type": "object"}}],
        "tool_choice": "none", "parallel_tool_calls": False,
        "max_output_tokens": 4000, "text": {"format": copy.deepcopy(nl.ANSWER_FORMAT)},
    }


@contextmanager
def mock_http(handler, *, sleep=None, skip_sleep=True):
    """Keep a real AsyncClient and only replace its transport and retry waits."""
    real_client = httpx.AsyncClient
    calls, clients, delays = [], [], []

    def recorded(request):
        calls.append(request)
        return handler(request)

    transport = httpx.MockTransport(recorded)

    def client_factory(*args, **kwargs):
        kwargs["transport"] = transport
        client = real_client(*args, **kwargs)
        clients.append(client)
        return client

    async def sleep_without_delay(delay):
        delays.append(delay)

    with ExitStack() as stack:
        stack.enter_context(patch("httpx.AsyncClient", side_effect=client_factory))
        if sleep is not None:
            stack.enter_context(patch.object(nl.asyncio, "sleep", side_effect=sleep))
        elif skip_sleep:
            stack.enter_context(patch.object(nl.asyncio, "sleep", side_effect=sleep_without_delay))
        yield calls, clients, delays


class OpenAIRetryTests(unittest.IsolatedAsyncioTestCase):
    def assert_safe_failure(self, error, output=""):
        rendered = "".join(traceback.format_exception(error)) + output
        self.assertNotIn(API_KEY, rendered)
        self.assertNotIn(RAW_ERROR, rendered)
        self.assertNotIn("private-provider-error-marker", rendered)

    def assert_backoff(self, delays):
        self.assertEqual(len(delays), 2)
        self.assertGreaterEqual(delays[0], 1.0)
        self.assertLessEqual(delays[0], 1.25)
        self.assertGreaterEqual(delays[1], 2.0)
        self.assertLessEqual(delays[1], 2.25)

    async def test_500_and_503_recover_without_changing_payload_key_model_or_turn(self):
        for sequence in ((500, 200), (503, 200), (500, 503, 200)):
            with self.subTest(sequence=sequence):
                statuses = iter(sequence)
                request_payload = payload()
                original = copy.deepcopy(request_payload)

                def handler(request):
                    status = next(statuses)
                    return httpx.Response(status, json=SUCCESS if status == 200 else {"error": RAW_ERROR})

                with mock_http(handler) as (calls, clients, delays):
                    result = await nl._openai_response(request_payload, api_key=API_KEY)
                self.assertEqual(result, SUCCESS)
                self.assertEqual(len(calls), len(sequence))
                self.assertEqual(len(clients), 1)
                self.assertTrue(clients[0].is_closed)
                self.assertEqual(request_payload, original)
                self.assertEqual(len(delays), len(sequence) - 1)
                for request in calls:
                    self.assertEqual(request.method, "POST")
                    self.assertEqual(str(request.url), nl.RESPONSES_URL)
                    self.assertEqual(request.headers["Authorization"], "Bearer " + API_KEY)
                    self.assertEqual(request.headers["Content-Type"], "application/json")
                    self.assertEqual(json.loads(request.content), original)
                    self.assertEqual(request.content, calls[0].content)
                if len(sequence) == 3:
                    self.assert_backoff(delays)

    async def test_persistent_5xx_stops_after_three_posts_and_never_exposes_body(self):
        captured = io.StringIO()
        with redirect_stdout(captured), redirect_stderr(captured), \
             mock_http(lambda request: httpx.Response(503, json={"error": RAW_ERROR})) as (calls, clients, delays):
            with self.assertRaises(nl.NaturalLanguageError) as caught:
                await nl._openai_response(payload(), api_key=API_KEY)
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(clients), 1)
        self.assert_backoff(delays)
        self.assertIn("503", str(caught.exception))
        self.assertIn("3 attempts", str(caught.exception))
        self.assert_safe_failure(caught.exception, captured.getvalue())

    async def test_400_401_403_404_and_429_are_not_retried_even_with_retry_after(self):
        for status in (400, 401, 403, 404, 429):
            with self.subTest(status=status), mock_http(
                lambda request: httpx.Response(status, headers={"Retry-After": "2"}, json={"error": RAW_ERROR})
            ) as (calls, clients, delays):
                with self.assertRaises(nl.NaturalLanguageError) as caught:
                    await nl._openai_response(payload(), api_key=API_KEY)
                self.assertEqual(len(calls), 1)
                self.assertEqual(delays, [])
                self.assertIn(str(status), str(caught.exception))
                self.assert_safe_failure(caught.exception)

    async def test_transient_transport_failures_recover(self):
        for kind in (httpx.ConnectError, httpx.ReadTimeout, httpx.RemoteProtocolError):
            first = True

            def handler(request):
                nonlocal first
                if first:
                    first = False
                    raise kind(RAW_ERROR, request=request)
                return httpx.Response(200, json=SUCCESS)

            with self.subTest(kind=kind.__name__), mock_http(handler) as (calls, clients, delays):
                result = await nl._openai_response(payload(), api_key=API_KEY)
                self.assertEqual(result, SUCCESS)
                self.assertEqual(len(calls), 2)
                self.assertEqual(len(delays), 1)

    async def test_persistent_transport_failure_is_capped_and_redacted(self):
        def handler(request):
            raise httpx.ConnectError(RAW_ERROR, request=request)

        with mock_http(handler) as (calls, clients, delays):
            with self.assertRaises(nl.NaturalLanguageError) as caught:
                await nl._openai_response(payload(), api_key=API_KEY)
        self.assertEqual(len(calls), 3)
        self.assert_backoff(delays)
        self.assert_safe_failure(caught.exception)

    async def test_numeric_retry_after_is_honored_without_early_retry(self):
        first = True

        def handler(request):
            nonlocal first
            if first:
                first = False
                return httpx.Response(503, headers={"Retry-After": "3.5"}, json={"error": RAW_ERROR})
            return httpx.Response(200, json=SUCCESS)

        with mock_http(handler) as (calls, clients, delays):
            self.assertEqual(await nl._openai_response(payload(), api_key=API_KEY), SUCCESS)
        self.assertEqual(len(calls), 2)
        self.assertEqual(delays, [3.5])

    async def test_http_date_retry_after_is_honored(self):
        retry_at = (datetime.now(timezone.utc) + timedelta(seconds=7)).replace(microsecond=0)
        first = True

        def handler(request):
            nonlocal first
            if first:
                first = False
                return httpx.Response(503, headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
                                      json={"error": RAW_ERROR})
            return httpx.Response(200, json=SUCCESS)

        upper = (retry_at - datetime.now(timezone.utc)).total_seconds()
        with mock_http(handler) as (calls, clients, delays):
            self.assertEqual(await nl._openai_response(payload(), api_key=API_KEY), SUCCESS)
        lower = (retry_at - datetime.now(timezone.utc)).total_seconds()
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(delays), 1)
        self.assertGreaterEqual(delays[0], lower - 0.01)
        self.assertLessEqual(delays[0], upper + 0.01)

    async def test_retry_after_beyond_automatic_wait_stops_instead_of_clamping(self):
        future = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=120), usegmt=True)
        for header in ("120", future):
            with self.subTest(header=header), mock_http(
                lambda request: httpx.Response(503, headers={"Retry-After": header}, json={"error": RAW_ERROR})
            ) as (calls, clients, delays):
                with self.assertRaises(nl.NaturalLanguageError) as caught:
                    await nl._openai_response(payload(), api_key=API_KEY)
                self.assertEqual(len(calls), 1)
                self.assertEqual(delays, [])
                self.assertIn("Retry-After", str(caught.exception))
                self.assertIn("later", str(caught.exception))
                self.assert_safe_failure(caught.exception)

    async def test_invalid_retry_after_uses_bounded_backoff(self):
        for header in ("not a delay", "-5", "NaN"):
            first = True

            def handler(request):
                nonlocal first
                if first:
                    first = False
                    return httpx.Response(503, headers={"Retry-After": header}, json={"error": RAW_ERROR})
                return httpx.Response(200, json=SUCCESS)

            with self.subTest(header=header), mock_http(handler) as (calls, clients, delays):
                self.assertEqual(await nl._openai_response(payload(), api_key=API_KEY), SUCCESS)
                self.assertEqual(len(calls), 2)
                self.assertEqual(len(delays), 1)
                self.assertGreaterEqual(delays[0], 1.0)
                self.assertLessEqual(delays[0], 1.25)

    async def test_retry_delay_that_cannot_fit_remaining_budget_is_not_started(self):
        with patch.object(nl, "OPENAI_REQUEST_TIMEOUT", 0.1), mock_http(
            lambda request: httpx.Response(503, headers={"Retry-After": "2"}, json={"error": RAW_ERROR})
        ) as (calls, clients, delays):
            with self.assertRaises(nl.NaturalLanguageError) as caught:
                await nl._openai_response(payload(), api_key=API_KEY)
        self.assertEqual(len(calls), 1)
        self.assertEqual(delays, [])
        self.assertIn("time budget", str(caught.exception))

    async def test_cancellation_during_post_propagates_without_a_retry(self):
        entered = asyncio.Event()

        async def handler(request):
            entered.set()
            await asyncio.Event().wait()

        with mock_http(handler, skip_sleep=False) as (calls, clients, delays):
            task = asyncio.create_task(nl._openai_response(payload(), api_key=API_KEY))
            await asyncio.wait_for(entered.wait(), timeout=1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(len(calls), 1)
        self.assertTrue(clients[0].is_closed)

    async def test_cancellation_during_backoff_propagates_without_another_post(self):
        sleeping = asyncio.Event()

        async def blocked_sleep(delay):
            sleeping.set()
            await asyncio.Event().wait()

        with mock_http(lambda request: httpx.Response(500, json={"error": RAW_ERROR}), sleep=blocked_sleep) as (calls, clients, delays):
            task = asyncio.create_task(nl._openai_response(payload(), api_key=API_KEY))
            await asyncio.wait_for(sleeping.wait(), timeout=1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(len(calls), 1)
        self.assertTrue(clients[0].is_closed)

    async def test_outer_deadline_still_interrupts_the_shared_http_helper(self):
        async def handler(request):
            await asyncio.Event().wait()

        with mock_http(handler, skip_sleep=False) as (calls, clients, delays):
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.02):
                    await nl._openai_response(payload(), api_key=API_KEY)
        self.assertEqual(len(calls), 1)
        self.assertTrue(clients[0].is_closed)

    async def test_helper_budget_terminates_a_stalled_post_with_safe_guidance(self):
        async def handler(request):
            await asyncio.Event().wait()

        with patch.object(nl, "OPENAI_REQUEST_TIMEOUT", 0.02), mock_http(handler, skip_sleep=False) as (calls, clients, delays):
            with self.assertRaises(nl.NaturalLanguageError) as caught:
                await nl._openai_response(payload(), api_key=API_KEY)
        self.assertEqual(len(calls), 1)
        self.assertIn("time budget", str(caught.exception))
        self.assert_safe_failure(caught.exception)
        self.assertTrue(clients[0].is_closed)

    async def test_invalid_or_unfinished_200_results_are_not_replayed(self):
        responses = [
            lambda: httpx.Response(200, text=RAW_ERROR),
            lambda: httpx.Response(200, json={"unexpected": RAW_ERROR}),
            lambda: httpx.Response(200, json={**SUCCESS, "status": "incomplete", "error": RAW_ERROR}),
        ]
        for response in responses:
            with self.subTest(response=response), mock_http(lambda request: response()) as (calls, clients, delays):
                with self.assertRaises(nl.NaturalLanguageError) as caught:
                    await nl._openai_response(payload(), api_key=API_KEY)
                self.assertEqual(len(calls), 1)
                self.assertEqual(delays, [])
                self.assert_safe_failure(caught.exception)


if __name__ == "__main__":
    unittest.main()
