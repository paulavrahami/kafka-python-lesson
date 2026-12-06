"""Exercise notebook 03's schema/run-order boundaries without cloud requests."""
from __future__ import annotations

import ast
import contextlib
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call


NOTEBOOK = Path(__file__).resolve().parents[1] / "03_confluent_kafka_flink_iceberg_HE.ipynb"
CELLS = json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"]
SOURCE = next(
    "".join(cell["source"]) for cell in CELLS
    if cell["cell_type"] == "code" and "def schema_failure(" in "".join(cell["source"])
)
TREE = ast.parse(SOURCE, filename=str(NOTEBOOK) + ":schema")
# Replace only external imports with test doubles. All notebook definitions,
# run-order guards and live execution branches remain the real source.
CELL_CODE = compile(
    ast.Module(body=[node for node in TREE.body if not isinstance(node, (ast.Import, ast.ImportFrom))],
               type_ignores=[]),
    str(NOTEBOOK) + ":schema", "exec",
)
DEFINITION_CODE = compile(
    ast.Module(body=[node for node in TREE.body if isinstance(node, ast.FunctionDef)], type_ignores=[]),
    str(NOTEBOOK) + ":schema-definitions", "exec",
)
FIELDS = ("event_id", "ticket_id", "event_time_ms", "status", "priority")
RAW_TOPIC = "flink_lab_test_raw"
CURATED_TOPIC = "flink_lab_test_curated"
SUBJECTS = [topic + "-" + kind for topic in (RAW_TOPIC, CURATED_TOPIC) for kind in ("key", "value")]
PRIVATE_MARKER = "SYNTHETIC_PRIVATE_RESPONSE_NEVER_LOG"


class FakeRegistryError(Exception):
    def __init__(self, status, error_code):
        self.http_status_code = status
        self.error_code = error_code
        super().__init__(PRIVATE_MARKER)


def schema_record(names, *, nullable=False):
    fields = []
    for name in names:
        primitive = "long" if name in {"ticket_id", "event_time_ms"} else "string"
        fields.append({"name": name, "type": ["null", primitive] if nullable else primitive})
    return {"type": "record", "name": "TestRecord", "fields": fields}


def registered(subject):
    names = ("event_id",) if subject.endswith("-key") else FIELDS
    return SimpleNamespace(
        schema=SimpleNamespace(schema_type="AVRO", schema_str=json.dumps(schema_record(names))),
        schema_id=101, version=1,
    )


class NotebookSchemaWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.get_latest_version.side_effect = registered
        self.client_factory = Mock(return_value=self.client)
        self.serializer_factory = Mock(side_effect=[object(), object()])
        self.clock = SimpleNamespace(sleep=Mock())

    def namespace(self, *, live=True, allow_create=True, ddl_completed=True):
        namespace = {
            "json": json, "time": self.clock,
            "RUN_LIVE_CLOUD": live, "ALLOW_CREATE_DEMO_TABLES": allow_create,
            "STATE": {"ddl_completed": ddl_completed},
            "SchemaRegistryClient": self.client_factory,
            "AvroSerializer": self.serializer_factory,
            "pd": SimpleNamespace(DataFrame=lambda rows: rows), "display": Mock(),
            "FIELDS": FIELDS, "RAW_TOPIC": RAW_TOPIC, "CURATED_TOPIC": CURATED_TOPIC,
            "CFG": {
                "SCHEMA_REGISTRY_URL": "https://psrc-test.us-east1.gcp.confluent.cloud",
                "SCHEMA_REGISTRY_API_KEY": "TEST_ONLY_SR_KEY",
                "SCHEMA_REGISTRY_API_SECRET": "TEST_ONLY_SR_SECRET",
            },
        }
        exec(DEFINITION_CODE, namespace)
        return namespace

    def execute(self, namespace):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            exec(CELL_CODE, namespace)
        return output.getvalue()

    def test_errors_identify_subject_status_and_code_without_raw_response(self):
        namespace = self.namespace()
        for status, code in ((404, 40401), (401, 40101), (403, 40301), (503, 50301)):
            with self.subTest(status=status):
                message = str(namespace["schema_failure"](SUBJECTS[2], FakeRegistryError(status, code)))
                self.assertIn(SUBJECTS[2], message)
                self.assertIn(f"HTTP={status}", message)
                self.assertIn(f"SR error_code={code}", message)
                self.assertNotIn(PRIVATE_MARKER, message)
                if status == 404:
                    self.assertIn("step 8", message)
                    self.assertIn("same DEMO_RUN", message)
                elif status in {401, 403}:
                    self.assertIn("SCHEMA_REGISTRY_API_KEY/SECRET", message)

    def test_avro_key_and_value_records_accept_nullable_primitive_forms(self):
        namespace = self.namespace()
        for names in (("event_id",), FIELDS):
            for nullable in (False, True):
                with self.subTest(names=names, nullable=nullable):
                    record = schema_record(names, nullable=nullable)
                    result = namespace["validate_generated_schema"](json.dumps(record), names)
                    self.assertEqual(result, record)
        self.assertEqual(namespace["avro_primitive"](["null", {"type": "string"}]), "string")

    def test_avro_validator_rejects_wrong_fields_types_and_ambiguous_unions(self):
        namespace = self.namespace()
        invalid = [
            ("string", FIELDS),
            ({"type": "array", "items": "string"}, FIELDS),
            (schema_record(FIELDS[:-1]), FIELDS),
            (schema_record((*FIELDS, "unexpected")), FIELDS),
            ({"type": "record", "name": "BadKey", "fields": [{"name": "event_id", "type": "long"}]}, ("event_id",)),
            ({"type": "record", "name": "BadKey", "fields": [
                {"name": "event_id", "type": "string"}, {"name": "event_id", "type": "string"}]}, ("event_id",)),
            ({"type": "record", "name": "BadKey", "fields": [
                {"name": "event_id", "type": ["null", "string", "long"]}]}, ("event_id",)),
            ({"type": "record", "name": "BadKey", "fields": [{"name": "event_id", "type": ["null"]}]}, ("event_id",)),
        ]
        for value, names in invalid:
            with self.subTest(schema=value), self.assertRaises(ValueError):
                namespace["validate_generated_schema"](json.dumps(value), names)
        value = schema_record(FIELDS)
        value["fields"][1]["type"] = "int"
        with self.assertRaises(ValueError):
            namespace["validate_generated_schema"](json.dumps(value), FIELDS)

    def test_completed_ddl_allows_bounded_missing_schema_visibility_retry(self):
        namespace = self.namespace(ddl_completed=True)
        expected = registered(SUBJECTS[0])
        self.client.get_latest_version.side_effect = [FakeRegistryError(404, 40401),
                                                    FakeRegistryError(404, 40401), expected]
        observed = namespace["get_registered_schema"](self.client, SUBJECTS[0])
        self.assertIs(observed, expected)
        self.assertEqual(self.client.get_latest_version.call_args_list, [call(SUBJECTS[0])] * 3)
        self.assertEqual(self.clock.sleep.call_args_list, [call(2), call(2)])

    def test_missing_schema_retry_exhaustion_is_bounded_and_sanitized(self):
        namespace = self.namespace(ddl_completed=True)
        self.client.get_latest_version.side_effect = FakeRegistryError(404, 40401)
        with self.assertRaises(RuntimeError) as raised:
            namespace["get_registered_schema"](self.client, SUBJECTS[0])
        self.assertEqual(self.client.get_latest_version.call_count, 3)
        self.assertEqual(self.clock.sleep.call_count, 2)
        self.assertIn("HTTP=404", str(raised.exception))
        self.assertNotIn(PRIVATE_MARKER, str(raised.exception))

    def test_missing_schema_without_confirmed_ddl_does_not_wait(self):
        namespace = self.namespace(ddl_completed=False)
        self.client.get_latest_version.side_effect = FakeRegistryError(404, 40401)
        with self.assertRaisesRegex(RuntimeError, "step 8"):
            namespace["get_registered_schema"](self.client, SUBJECTS[0])
        self.client.get_latest_version.assert_called_once_with(SUBJECTS[0])
        self.clock.sleep.assert_not_called()

    def test_authentication_and_permission_errors_do_not_retry(self):
        for status in (401, 403):
            with self.subTest(status=status):
                self.client.reset_mock()
                namespace = self.namespace(ddl_completed=True)
                self.client.get_latest_version.side_effect = FakeRegistryError(status, status * 100 + 1)
                with self.assertRaisesRegex(RuntimeError, f"HTTP={status}"):
                    namespace["get_registered_schema"](self.client, SUBJECTS[0])
                self.client.get_latest_version.assert_called_once_with(SUBJECTS[0])
                self.clock.sleep.assert_not_called()

    def test_automatic_creation_guard_blocks_before_registry_construction(self):
        namespace = self.namespace(allow_create=True, ddl_completed=False)
        namespace["STATE"]["schemas_ready"] = True
        with self.assertRaisesRegex(RuntimeError, "Step 8"):
            self.execute(namespace)
        self.assertFalse(namespace["STATE"]["schemas_ready"])
        self.client_factory.assert_not_called()
        self.client.get_latest_version.assert_not_called()
        self.serializer_factory.assert_not_called()

    def test_failed_ddl_rerun_invalidates_previous_schema_confirmation(self):
        source = next(
            "".join(cell["source"]) for cell in CELLS
            if cell["cell_type"] == "code" and 'ddl_results = STATE.setdefault(' in "".join(cell["source"])
        )
        ensure = Mock(side_effect=RuntimeError("SYNTHETIC_CREATE_DENIED"))
        wait = Mock()
        namespace = {
            "RUN_LIVE_CLOUD": True, "ALLOW_CREATE_DEMO_TABLES": True,
            "STATE": {"ddl_completed": True, "schemas_ready": True, "stream_running": True},
            "RAW_DDL": "CREATE TABLE raw (id STRING)",
            "CURATED_DDL": "CREATE TABLE curated (id STRING)",
            "STATEMENT_NAMES": {"raw": "test-create-raw", "curated": "test-create-curated"},
            "ensure_statement": ensure, "wait_statement": wait,
        }
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaisesRegex(RuntimeError, "SYNTHETIC_CREATE_DENIED"):
            exec(compile(source, str(NOTEBOOK) + ":create-tables", "exec"), namespace)
        self.assertFalse(namespace["STATE"]["ddl_completed"])
        self.assertFalse(namespace["STATE"]["schemas_ready"])
        ensure.assert_called_once_with("test-create-raw", namespace["RAW_DDL"])
        wait.assert_not_called()

    def assert_successful_verification(self, namespace):
        output = self.execute(namespace)
        self.assertTrue(namespace["STATE"]["schemas_ready"])
        self.assertEqual(self.client.get_latest_version.call_args_list, [call(subject) for subject in SUBJECTS])
        self.assertEqual(len(namespace["schema_summary"]), 4)
        self.assertEqual(self.serializer_factory.call_count, 2)
        for arguments in self.serializer_factory.call_args_list:
            self.assertIs(arguments.args[0], self.client)
            self.assertEqual(arguments.kwargs["conf"], {"auto.register.schemas": False})
        self.assertNotIn("TEST_ONLY_SR_SECRET", output)
        self.assertNotIn("TEST_ONLY_SR_KEY", output)
        return output

    def test_completed_ddl_validates_all_four_schemas_before_marking_ready(self):
        self.assert_successful_verification(self.namespace(allow_create=True, ddl_completed=True))

    def test_manual_ddl_path_still_validates_schemas_without_automatic_completion(self):
        self.assert_successful_verification(self.namespace(allow_create=False, ddl_completed=False))

    def test_partial_schema_failure_clears_stale_ready_state_and_blocks_serializers(self):
        namespace = self.namespace()
        namespace["STATE"]["schemas_ready"] = True
        self.client.get_latest_version.side_effect = [registered(SUBJECTS[0]), FakeRegistryError(403, 40301)]
        with self.assertRaises(RuntimeError) as raised:
            self.execute(namespace)
        self.assertIn(SUBJECTS[1], str(raised.exception))
        self.assertFalse(namespace["STATE"]["schemas_ready"])
        self.serializer_factory.assert_not_called()
        self.assertNotIn(PRIVATE_MARKER, str(raised.exception))

    def test_non_avro_schema_is_identified_and_does_not_enable_producer(self):
        namespace = self.namespace()
        bad = registered(SUBJECTS[0])
        bad.schema.schema_type = "JSON"
        self.client.get_latest_version.side_effect = [bad]
        with self.assertRaises(RuntimeError) as raised:
            self.execute(namespace)
        self.assertIn(SUBJECTS[0], str(raised.exception))
        self.assertIn("expected Avro", str(raised.exception))
        self.assertFalse(namespace["STATE"]["schemas_ready"])
        self.serializer_factory.assert_not_called()

    def test_serializer_failure_remains_not_ready_without_secret_output(self):
        namespace = self.namespace()
        self.serializer_factory.side_effect = ValueError(PRIVATE_MARKER)
        with self.assertRaisesRegex(RuntimeError, "no Kafka event was sent") as raised:
            self.execute(namespace)
        self.assertFalse(namespace["STATE"]["schemas_ready"])
        self.assertNotIn(PRIVATE_MARKER, str(raised.exception))

    def test_offline_mode_performs_no_registry_or_serializer_actions(self):
        namespace = self.namespace(live=False)
        output = self.execute(namespace)
        self.assertIn("SKIPPED", output)
        self.client_factory.assert_not_called()
        self.client.get_latest_version.assert_not_called()
        self.serializer_factory.assert_not_called()
        self.clock.sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
