"""Offline regression tests for NB2 Kafka readiness and delivery boundaries.

Only selected function definitions are executed from the notebook.  The Kafka
client, clock and output directory are replaced; notebook setup/live cells,
third-party imports and network operations are never executed.

Run from the workshop directory with:
    python -B -m unittest discover -s tests -p test_kafka_delivery.py -v
"""

import ast
from collections import deque
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest


NOTEBOOK = Path(__file__).resolve().parents[1] / "02_local_kafka_flink_iceberg_HE.ipynb"
DEFINITION_CELLS = (11, 21)  # zero-based indices; no live cell statements execute
FUNCTIONS = {
    "kafka_client_config", "kafka_error_details", "kafka_topic_observation",
    "wait_kafka_topic", "publish_batch",
}
TOPIC = "ticket_events_unit_test"


def notebook_definitions():
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    definitions = []
    for index in DEFINITION_CELLS:
        source = notebook["cells"][index]["source"]
        if not isinstance(source, str):
            source = "".join(source)
        tree = ast.parse(source, filename=f"{NOTEBOOK.name}:cell-{index}")
        definitions.extend(node for node in tree.body
                           if isinstance(node, ast.FunctionDef) and node.name in FUNCTIONS)
    found = {node.name for node in definitions}
    if found != FUNCTIONS or len(definitions) != len(FUNCTIONS):
        raise AssertionError(f"Expected notebook helper definitions were not found: {found}")
    module = ast.fix_missing_locations(ast.Module(body=definitions, type_ignores=[]))
    return compile(module, str(NOTEBOOK), "exec")


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        if seconds < 0:
            raise AssertionError("Negative sleep requested")
        self.now += seconds


class FakeKafkaError:
    def __init__(self, name="_MSG_TIMED_OUT", code=-192, *, retriable=False):
        self._name, self._code, self._retriable = name, code, retriable

    def name(self):
        return self._name

    def code(self):
        return self._code

    def fatal(self):
        return False

    def retriable(self):
        return self._retriable

    def __str__(self):
        return self._name


class FakeMessage:
    def __init__(self, offset):
        self._offset = offset

    def partition(self):
        return 0

    def offset(self):
        return self._offset


def metadata(*, absent=False, topic_error=None, leader=1, isrs=None,
             partition_error=None, no_partitions=False, no_brokers=False):
    partition = SimpleNamespace(leader=leader, replicas=[1],
                                isrs=[1] if isrs is None else isrs,
                                error=partition_error)
    return SimpleNamespace(
        brokers={} if no_brokers else {1: SimpleNamespace(host="localhost", port=29092)},
        topics={} if absent else {
            TOPIC: SimpleNamespace(error=topic_error,
                                   partitions={} if no_partitions else {0: partition})
        },
    )


class FakeProducer:
    """Script metadata, enqueue and completion independently, like the real API."""

    def __init__(self, config, *, metadata_responses=None, delivery_errors=None,
                 callback_count=None, remaining=0, broker_errors=(),
                 enqueue_failure=None, poll_failure_after_enqueue=None,
                 flush_failure=None):
        self.config = config
        self.metadata_responses = deque(metadata_responses or [metadata()])
        self.delivery_errors = delivery_errors
        self.callback_count = callback_count
        self.remaining = remaining
        self.broker_errors = list(broker_errors)
        self.enqueue_failure = enqueue_failure  # (one-based call number, exception)
        self.poll_failure_after_enqueue = poll_failure_after_enqueue
        self.flush_failure = flush_failure
        self.events = []
        self.metadata_calls = []
        self.produce_calls = []
        self.accepted = []
        self.flush_calls = []

    def list_topics(self, *args, **kwargs):
        self.metadata_calls.append((args, kwargs))
        response = self.metadata_responses[0]
        if len(self.metadata_responses) > 1:
            response = self.metadata_responses.popleft()
        self.events.append(("metadata", response))
        if isinstance(response, BaseException):
            raise response
        return response

    def poll(self, timeout):
        self.events.append(("poll", timeout))
        errors, self.broker_errors = self.broker_errors, []
        for error in errors:
            self.config["error_cb"](error)
        if self.accepted and self.poll_failure_after_enqueue is not None:
            error, self.poll_failure_after_enqueue = self.poll_failure_after_enqueue, None
            raise error
        return 0

    def produce(self, topic, *, key, value, on_delivery):
        record = {"topic": topic, "key": key, "value": value, "callback": on_delivery}
        self.produce_calls.append(record)
        self.events.append(("produce", len(self.produce_calls)))
        if self.enqueue_failure and len(self.produce_calls) == self.enqueue_failure[0]:
            raise self.enqueue_failure[1]
        self.accepted.append(record)

    def flush(self, timeout):
        self.flush_calls.append(timeout)
        self.events.append(("flush", timeout))
        if self.flush_failure is not None:
            raise self.flush_failure
        count = len(self.accepted) if self.callback_count is None else self.callback_count
        for index, record in enumerate(self.accepted[:count]):
            error = self.delivery_errors[index] if self.delivery_errors is not None else None
            record["callback"](error, FakeMessage(index))
        return self.remaining


class ProducerFactory:
    def __init__(self, **scenario):
        self.scenario = scenario
        self.instances = []

    def __call__(self, config):
        instance = FakeProducer(config, **self.scenario)
        self.instances.append(instance)
        return instance


class KafkaDeliveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.definitions = notebook_definitions()

    def setUp(self):
        self.temp = TemporaryDirectory(prefix="nb2-kafka-test-")
        self.addCleanup(self.temp.cleanup)
        self.clock = FakeClock()
        self.output = io.StringIO()
        self.factory = ProducerFactory()
        self.ns = {
            "json": json, "deque": deque, "time": self.clock,
            "OUT_DIR": Path(self.temp.name),
            "KAFKA_BOOTSTRAP": "127.0.0.1:29092", "TOPIC": TOPIC,
            "RUN_ID": "test_run", "SENT_BATCHES": {}, "Producer": self.factory,
            # These match the shapes of the pinned Python binding's APIs.
            "kafka_version": lambda: "2.16.2",
            "kafka_libversion": lambda: ("2.16.0", 0x021000FF),
        }
        exec(self.definitions, self.ns)
        self.records = [{"event_id": f"e{i}", "ticket_id": i, "priority": "HIGH"}
                        for i in range(1, 6)]

    def scenario(self, **kwargs):
        self.factory = ProducerFactory(**kwargs)
        self.ns["Producer"] = self.factory

    def publish(self, name="batch_1", records=None):
        with redirect_stdout(self.output):
            return self.ns["publish_batch"](name, self.records if records is None else records)

    def report(self, name="batch_1"):
        return json.loads((Path(self.temp.name) / f"kafka_{name}.json").read_text(encoding="utf-8"))

    def assert_retry_blocked(self):
        instances = len(self.factory.instances)
        calls = sum(len(client.produce_calls) for client in self.factory.instances)
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(len(self.factory.instances), instances)
        self.assertEqual(sum(len(client.produce_calls) for client in self.factory.instances), calls)

    def test_metadata_read_does_not_name_an_unknown_topic(self):
        client = FakeProducer({}, metadata_responses=[metadata(absent=True)])
        observation = self.ns["kafka_topic_observation"](client, TOPIC)
        self.assertFalse(observation["ready"])
        args, kwargs = client.metadata_calls[0]
        self.assertEqual(args, ())
        self.assertNotIn("topic", kwargs)
        self.assertGreater(kwargs["timeout"], 0)

    def test_unready_topic_never_enqueues_even_when_brokers_exist(self):
        cases = {
            "absent topic": metadata(absent=True),
            "topic error": metadata(topic_error=FakeKafkaError("LEADER_NOT_AVAILABLE")),
            "empty partitions": metadata(no_partitions=True),
            "unknown leader": metadata(leader=-1),
            "leader not advertised": metadata(leader=2, isrs=[2]),
            "empty ISR": metadata(isrs=[]),
            "leader outside ISR": metadata(isrs=[2]),
            "partition error": metadata(partition_error=FakeKafkaError("LEADER_NOT_AVAILABLE")),
            "no brokers": metadata(no_brokers=True),
            "metadata request fails": RuntimeError("metadata unavailable"),
        }
        for label, response in cases.items():
            with self.subTest(label=label):
                self.scenario(metadata_responses=[response])
                with self.assertRaises(RuntimeError):
                    self.publish()
                producer = self.factory.instances[0]
                self.assertEqual(producer.produce_calls, [])
                self.assertEqual(producer.flush_calls, [])
                self.assertNotIn("batch_1", self.ns["SENT_BATCHES"])
                self.assertEqual(self.report()["status"], "NOT_SENT")
                self.assertEqual(self.report()["queued"], 0)
                self.assertTrue((Path(self.temp.name) / "kafka_topic_not_ready.json").exists())
        self.assertNotIn("LIVE:", self.output.getvalue())

    def test_admin_readiness_does_not_bypass_same_producer_preflight(self):
        admin = FakeProducer({}, metadata_responses=[metadata()])
        self.ns["admin"] = admin
        self.assertTrue(self.ns["wait_kafka_topic"](admin, TOPIC)["ready"])
        self.scenario(metadata_responses=[metadata(leader=-1)])
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertGreater(len(self.factory.instances[0].metadata_calls), 0)
        self.assertEqual(self.factory.instances[0].produce_calls, [])
        self.assertEqual(self.ns["SENT_BATCHES"], {})

    def test_topic_becomes_ready_before_first_enqueue(self):
        self.scenario(metadata_responses=[metadata(leader=-1), metadata()])
        self.publish()
        events = self.factory.instances[0].events
        metadata_indexes = [i for i, event in enumerate(events) if event[0] == "metadata"]
        produce_indexes = [i for i, event in enumerate(events) if event[0] == "produce"]
        self.assertEqual(len(metadata_indexes), 2)
        self.assertGreater(min(produce_indexes), metadata_indexes[-1])
        self.assertEqual(len(self.factory.instances[0].accepted), len(self.records))
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "complete")

    def test_zero_remaining_with_all_delivery_timeouts_is_uncertain(self):
        self.scenario(delivery_errors=[FakeKafkaError() for _ in self.records], remaining=0)
        with self.assertRaises(RuntimeError):
            self.publish()
        report = self.report()
        self.assertEqual(report["remaining"], 0)
        self.assertEqual(report["delivered"], [])
        self.assertEqual(len(report["delivery_errors"]), len(self.records))
        self.assertEqual({e["key"] for e in report["delivery_errors"]}, {r["event_id"] for r in self.records})
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assertEqual(report["status"], "FAILED_OR_UNCERTAIN")
        self.assertNotIn("LIVE:", self.output.getvalue())
        self.assert_retry_blocked()

    def test_partial_delivery_failure_is_uncertain(self):
        self.scenario(delivery_errors=[None, None, FakeKafkaError(), None, None])
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(len(self.report()["delivered"]), 4)
        self.assertEqual(len(self.report()["delivery_errors"]), 1)
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")

    def test_missing_callback_with_empty_queue_is_not_success(self):
        self.scenario(callback_count=len(self.records) - 1, remaining=0)
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assertNotIn("LIVE:", self.output.getvalue())

    def test_remaining_queue_is_not_success(self):
        self.scenario(callback_count=4, remaining=1)
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(self.report()["remaining"], 1)
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")

    def test_transient_global_error_does_not_override_successful_deliveries(self):
        self.scenario(broker_errors=[FakeKafkaError("_ALL_BROKERS_DOWN", -187, retriable=True)])
        self.publish()
        report = self.report()
        self.assertEqual(len(report["broker_errors"]), 1)
        self.assertEqual(len(report["delivered"]), len(self.records))
        self.assertEqual(report["delivery_errors"], [])
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "complete")

    def test_serialization_failure_does_not_send_a_valid_prefix(self):
        invalid = [self.records[0], {"event_id": "bad", "not_json": object()}]
        with self.assertRaises(TypeError):
            self.publish(records=invalid)
        self.assertEqual(self.factory.instances, [])
        self.assertEqual(self.ns["SENT_BATCHES"], {})
        self.assertEqual(list(Path(self.temp.name).iterdir()), [])

    def test_empty_batch_is_not_marked_complete(self):
        with self.assertRaises(ValueError):
            self.publish(records=[])
        self.assertEqual(self.factory.instances, [])
        self.assertEqual(self.ns["SENT_BATCHES"], {})

    def test_partial_enqueue_exception_flushes_prefix_and_blocks_resend(self):
        self.scenario(enqueue_failure=(3, BufferError("queue full")))
        with self.assertRaises(BufferError):
            self.publish()
        producer, report = self.factory.instances[0], self.report()
        self.assertEqual(len(producer.accepted), 2)
        self.assertEqual(len(producer.flush_calls), 1)
        self.assertEqual(report["queued"], 2)
        self.assertEqual(len(report["delivered"]), 2)
        self.assertIn("enqueue_exception", report)
        self.assertEqual(report["status"], "FAILED_OR_UNCERTAIN")
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assert_retry_blocked()

    def test_flush_exception_preserves_uncertainty_and_report(self):
        self.scenario(flush_failure=RuntimeError("flush failed"))
        with self.assertRaises(RuntimeError):
            self.publish()
        self.assertEqual(self.report()["queued"], len(self.records))
        self.assertIn("flush_exception", self.report())
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assert_retry_blocked()

    def test_keyboard_interrupt_after_enqueue_flushes_and_remains_uncertain(self):
        self.scenario(poll_failure_after_enqueue=KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            self.publish()
        self.assertEqual(len(self.factory.instances[0].accepted), 1)
        self.assertEqual(len(self.factory.instances[0].flush_calls), 1)
        self.assertEqual(self.report()["queued"], 1)
        self.assertIn("enqueue_exception", self.report())
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assert_retry_blocked()

    def test_keyboard_interrupt_during_flush_preserves_guard(self):
        self.scenario(flush_failure=KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            self.publish()
        self.assertIn("flush_exception", self.report())
        self.assertEqual(self.report()["status"], "FAILED_OR_UNCERTAIN")
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "failed_or_uncertain")
        self.assert_retry_blocked()

    def test_keyboard_interrupt_before_enqueue_does_not_mark_batch_sent(self):
        self.scenario(metadata_responses=[KeyboardInterrupt()])
        with self.assertRaises(KeyboardInterrupt):
            self.publish()
        self.assertEqual(self.factory.instances[0].accepted, [])
        self.assertEqual(self.factory.instances[0].flush_calls, [])
        self.assertEqual(self.ns["SENT_BATCHES"], {})

    def test_all_acknowledgements_complete_once_and_keep_accurate_diagnostics(self):
        self.publish()
        report = self.report()
        self.assertEqual(report["status"], "COMPLETE")
        self.assertEqual(report["remaining"], 0)
        self.assertEqual(report["delivery_errors"], [])
        self.assertEqual(report["python_client"], "2.16.2")
        self.assertEqual(report["librdkafka"], "2.16.0")
        self.assertEqual([item["key"] for item in report["delivered"]], [r["event_id"] for r in self.records])
        self.assertEqual([item["offset"] for item in report["delivered"]], list(range(len(self.records))))
        self.assertEqual(self.ns["SENT_BATCHES"]["batch_1"], "complete")
        self.assertIn("LIVE:", self.output.getvalue())
        self.assert_retry_blocked()

    def test_producer_uses_shared_ipv4_connection_settings(self):
        shared = self.ns["kafka_client_config"]()
        self.publish()
        actual = self.factory.instances[0].config
        self.assertEqual(shared["broker.address.family"], "v4")
        self.assertEqual(actual["broker.address.family"], shared["broker.address.family"])
        self.assertEqual(actual["bootstrap.servers"], shared["bootstrap.servers"])


if __name__ == "__main__":
    unittest.main()
