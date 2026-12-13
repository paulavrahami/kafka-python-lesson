"""Retry batch checks with real publish logic and an in-memory Kafka transport."""
from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

from doris_mcp_lab import lab as doris_lab
from polaris_stack import lab as polaris_lab


class KafkaFixture:
    """Only the Docker command boundary is replaced; offsets and payloads are real inputs."""
    def __init__(self, topic):
        self.topic = topic
        self.offset = 0
        self.produced = []
        self.labels = []
        self.fail_after_produce = False
        self.extra_offset_after_produce = 0

    def command(self, args, label, timeout=90, input_text=None):
        self.labels.append(label)
        if any(str(arg).endswith("kafka-get-offsets.sh") for arg in args):
            return f"{self.topic}:0:{self.offset}\n"
        if any(str(arg).endswith("kafka-console-producer.sh") for arg in args):
            records = [json.loads(line) for line in input_text.splitlines() if line]
            self.produced.append((label, records))
            self.offset += len(records) + self.extra_offset_after_produce
            if self.fail_after_produce:
                raise RuntimeError("Fixture producer failed after Kafka accepted its records")
            return ""
        raise AssertionError(f"Unexpected external command in batch fixture: {label}")


class DorisBatchRetryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.lab = doris_lab.DorisMcpLab(live=False, run_id="batch_retry_fixture",
                                       output_dir=temporary.name)
        self.lab.live = self.lab.base.live = True
        self.lab._prepared = True
        self.lab.base.job_id = "a" * 32
        self.kafka = KafkaFixture(self.lab.base.topic)
        for module in (doris_lab, polaris_lab):
            patcher = patch.object(module, "http", side_effect=AssertionError("Network was used"))
            patcher.start()
            self.addCleanup(patcher.stop)
        transport = patch.object(self.lab.base, "_command", side_effect=self.kafka.command)
        self.command = transport.start()
        self.addCleanup(transport.stop)

    def test_first_publish_and_repeated_check_produce_exactly_one_batch(self):
        first = self.lab.ensure_batch_published("batch1")
        self.assertEqual(first["status"], "KAFKA_OFFSETS_VERIFIED_PENDING_TABLE_VERIFICATION")
        proof = copy.deepcopy(self.lab.base._kafka_batches)
        sent = dict(self.lab.base._sent)
        repeated = self.lab.ensure_batch_published("batch1")
        self.assertEqual(repeated["status"], "LIVE_KAFKA_ALREADY_PUBLISHED")
        self.assertEqual(repeated["messages_sent"], 0)
        self.assertEqual(repeated["source_records"], len(self.lab.base.batch1))
        self.assertEqual(repeated["start_offset"], 0)
        self.assertEqual(repeated["end_offset"], len(self.lab.base.batch1))
        self.assertEqual(repeated["current_end_offset"], len(self.lab.base.batch1))
        self.assertEqual(self.kafka.produced, [("publish_batch1", self.lab.base.batch1)])
        self.assertEqual(self.kafka.labels, ["offset_before_batch1", "publish_batch1",
                                            "offset_after_batch1", "offset_recheck_batch1"])
        self.assertEqual(self.lab.base._sent, sent)
        self.assertEqual(self.lab.base._kafka_batches, proof)
        self.assertEqual(self.lab._baselines, {})
        self.assertEqual(self.lab._mcp_verified, {})
        # The original send-once API remains strict; only the new check is repeatable.
        with self.assertRaisesRegex(RuntimeError, "already attempted"):
            self.lab.publish_batch("batch1")
        self.assertEqual(len(self.kafka.produced), 1)

    def test_table_comparison_can_retry_without_republishing(self):
        expected = {"status": "FIXTURE_TABLE_COMPARISON", "snapshot_id": 101}
        with patch.object(self.lab.base, "compare_engines", side_effect=[
                TimeoutError("Fixture checkpoint not committed yet"), expected]) as compare:
            self.lab.ensure_batch_published("batch1")
            with self.assertRaises(TimeoutError):
                self.lab.compare_base("batch1")
            self.assertNotIn("batch1", self.lab._baselines)
            self.assertEqual(self.lab.ensure_batch_published("batch1")["messages_sent"], 0)
            self.assertEqual(self.lab.compare_base("batch1"), expected)
        self.assertEqual(compare.call_count, 2)
        for call in compare.call_args_list:
            self.assertEqual(call.args, (self.lab.base.expected1,))
            self.assertEqual(call.kwargs, {"previous_snapshot": None})
        self.assertEqual(self.lab._baselines["batch1"], expected)
        self.assertEqual(self.lab._mcp_verified, {})
        self.assertEqual(len(self.kafka.produced), 1)

    def test_producer_error_after_acceptance_is_never_retried(self):
        self.kafka.fail_after_produce = True
        with self.assertRaisesRegex(RuntimeError, "Fixture producer failed"):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(self.kafka.offset, len(self.lab.base.batch1))
        self.assertEqual(self.lab.base._sent["batch1"], "ATTEMPTED_OR_UNCERTAIN")
        self.assertNotIn("batch1", self.lab.base._kafka_batches)
        calls = self.command.call_count
        self.kafka.fail_after_produce = False
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(self.command.call_count, calls)
        self.assertEqual(len(self.kafka.produced), 1)

    def test_uncertain_append_offset_is_never_retried(self):
        self.kafka.extra_offset_after_produce = 1
        with self.assertRaisesRegex(RuntimeError, "Kafka append uncertain"):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(self.lab.base._sent["batch1"], "ATTEMPTED_OR_UNCERTAIN")
        self.assertNotIn("batch1", self.lab.base._kafka_batches)
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(len(self.kafka.produced), 1)

    def test_missing_or_inconsistent_delivery_proof_refuses_reuse(self):
        self.lab.ensure_batch_published("batch1")
        proof = copy.deepcopy(self.lab.base._kafka_batches["batch1"])
        cases = [None, {}, {**proof, "status": "ATTEMPTED_OR_UNCERTAIN"},
                 {**proof, "batch": "batch2"}, {**proof, "source_records": 99},
                 {**proof, "start_offset": 1}, {**proof, "end_offset": 99},
                 {**proof, "start_offset": False}, {**proof, "end_offset": float(proof["end_offset"])}]
        for damaged in cases:
            with self.subTest(proof=damaged):
                if damaged is None:
                    self.lab.base._kafka_batches.pop("batch1", None)
                else:
                    self.lab.base._kafka_batches["batch1"] = damaged
                calls = self.command.call_count
                with self.assertRaises(RuntimeError):
                    self.lab.ensure_batch_published("batch1")
                self.assertEqual(self.command.call_count, calls)
        self.assertEqual(len(self.kafka.produced), 1)

    def test_orphaned_proof_cannot_trigger_a_new_send(self):
        self.lab.ensure_batch_published("batch1")
        self.lab.base._sent.pop("batch1")
        calls = self.command.call_count
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(self.command.call_count, calls)
        self.assertEqual(len(self.kafka.produced), 1)

    def test_changed_current_offset_refuses_reuse_and_preserves_proof(self):
        self.lab.ensure_batch_published("batch1")
        proof = copy.deepcopy(self.lab.base._kafka_batches)
        for offset in (len(self.lab.base.batch1) - 1, len(self.lab.base.batch1) + 1):
            with self.subTest(offset=offset):
                self.kafka.offset = offset
                with self.assertRaises(RuntimeError):
                    self.lab.ensure_batch_published("batch1")
                self.assertEqual(self.lab.base._kafka_batches, proof)
        self.assertEqual(len(self.kafka.produced), 1)

    def test_batch2_repeat_adds_no_records_and_batch1_cannot_reopen(self):
        self.lab.ensure_batch_published("batch1")
        # Fixture stands for the already-tested first-batch MCP prerequisite.
        self.lab._mcp_verified["batch1"] = {"status": "MCP_LIVE_VERIFIED"}
        first = self.lab.ensure_batch_published("batch2")
        repeated = self.lab.ensure_batch_published("batch2")
        self.assertEqual(first["source_records"], len(self.lab.base.batch2))
        self.assertEqual(repeated["status"], "LIVE_KAFKA_ALREADY_PUBLISHED")
        self.assertEqual(repeated["messages_sent"], 0)
        self.assertEqual(repeated["start_offset"], len(self.lab.base.batch1))
        self.assertEqual(repeated["end_offset"], len(self.lab.base.batch1 + self.lab.base.batch2))
        self.assertEqual(self.kafka.produced, [("publish_batch1", self.lab.base.batch1),
                                              ("publish_batch2", self.lab.base.batch2)])
        calls = self.command.call_count
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch1")
        self.assertEqual(self.command.call_count, calls)

    def test_batch1_cannot_reopen_after_any_batch2_attempt_marker(self):
        self.lab.ensure_batch_published("batch1")
        for state in (self.lab.base._sent, self.lab.base._kafka_batches):
            with self.subTest(state=state):
                state["batch2"] = "ATTEMPTED_OR_UNCERTAIN"
                calls = self.command.call_count
                with self.assertRaises(RuntimeError):
                    self.lab.ensure_batch_published("batch1")
                self.assertEqual(self.command.call_count, calls)
                state.pop("batch2")
        self.assertEqual(len(self.kafka.produced), 1)

    def test_prerequisites_and_batch_name_are_checked_before_transport(self):
        with self.assertRaises(ValueError):
            self.lab.ensure_batch_published("batch3")
        self.lab._prepared = False
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch1")
        self.lab._prepared = True
        with self.assertRaises(RuntimeError):
            self.lab.ensure_batch_published("batch2")
        self.command.assert_not_called()

    def test_offline_calls_do_not_touch_transport_or_change_publish_state(self):
        self.lab.live = self.lab.base.live = False
        self.lab._prepared = False
        for batch in ("batch1", "batch2"):
            result = self.lab.ensure_batch_published(batch)
            self.assertEqual(result["status"], "SKIPPED_LIVE")
        self.command.assert_not_called()
        self.assertEqual(self.lab.base._sent, {})
        self.assertEqual(self.lab.base._kafka_batches, {})


if __name__ == "__main__":
    unittest.main()
