"""Exercise notebook 03's actual GCP definitions without cloud or storage I/O."""

from __future__ import annotations

import ast
import contextlib
from datetime import datetime, timedelta, timezone
import io
import json
import os
from pathlib import Path
import re
import tempfile
import time
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlparse
import uuid

from dotenv import dotenv_values
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import PyArrowFileIO


NOTEBOOK = Path(__file__).resolve().parents[1] / "03_confluent_kafka_flink_iceberg_HE.ipynb"
ORG = "11111111-2222-4333-8444-555555555555"


def source_cell(index):
    return "".join(json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"][index]["source"])


def cloud_fixture(provider="gcp", region="us-east1"):
    values = {
        "CONFLUENT_CLOUD": provider, "CONFLUENT_REGION": region,
        "CONFLUENT_ORG_ID": ORG, "CONFLUENT_ENV_ID": "env-test123",
        "KAFKA_CLUSTER_ID": "lkc-test123",
        "KAFKA_BOOTSTRAP_SERVERS": f"pkc-test123.{region}.{provider}.confluent.cloud:9092",
        # Schema Registry is an environment service; it need not share the
        # selected Kafka/Flink cloud and region in the local shape validation.
        "SCHEMA_REGISTRY_URL": "https://psrc-test123.us-east-1.aws.confluent.cloud",
        "FLINK_COMPUTE_POOL_ID": "lfcp-test123",
        "FLINK_CATALOG": "Synthetic Environment", "FLINK_DATABASE": "Synthetic Cluster",
        "TABLEFLOW_REST_URI": (
            f"https://tableflow.{region}.{provider}.confluent.cloud/iceberg/catalog/organizations/"
            + ORG + "/environments/env-test123"
        ),
        "DEMO_TOPIC_PREFIX": "synthetic_gcp", "DEMO_RUN_ID": "test_run",
    }
    for service in ("KAFKA", "SCHEMA_REGISTRY", "FLINK", "TABLEFLOW"):
        values[service + "_API_KEY"] = "TEST_ONLY_" + service + "_KEY"
        values[service + "_API_SECRET"] = "TEST_ONLY_" + service + "_SECRET"
    return values


class NotebookGcpTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.token = "TEST_ONLY_VENDED_GCS_TOKEN_NEVER_REAL"
        self.expires_ms = int(time.time() * 1000) + 3_600_000

    def definitions(self):
        namespace = {
            "datetime": datetime, "timezone": timezone, "timedelta": timedelta,
            "time": time, "urlparse": urlparse, "HTTP_TIMEOUT": (5, 20),
        }
        parsed = ast.parse(source_cell(25), filename=str(NOTEBOOK) + ":cell25")
        # Import the actual classes, without executing observation/OAuth helpers
        # or any top-level live-mode code from the notebook.
        retained = [node for node in parsed.body if isinstance(node, (ast.Import, ast.ImportFrom, ast.ClassDef))]
        exec(compile(ast.Module(body=retained, type_ignores=[]), str(NOTEBOOK) + ":cell25:definitions", "exec"), namespace)
        self.assertIn("ManagedGcsFileIO", namespace, "Notebook GCP adapter has not been added yet")
        self.assertIn("BoundedRestCatalog", namespace)
        return namespace

    def config(self, values, *, live=True):
        selected = self.base / ".env.confluent"
        selected.write_text("".join(f"{key}='{value}'\n" for key, value in values.items()), encoding="utf-8")
        namespace = {
            "Path": Path, "os": os, "re": re, "datetime": datetime,
            "timezone": timezone, "uuid": uuid, "dotenv_values": dotenv_values,
            "urlparse": urlparse, "RUN_LIVE_CLOUD": live,
        }
        output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True), patch.object(Path, "cwd", return_value=self.base), \
                contextlib.redirect_stdout(output):
            exec(compile(source_cell(5), str(NOTEBOOK) + ":cell5", "exec"), namespace)
        return namespace

    def test_gcs_forwards_vended_credentials_expiration_and_retry_budget(self):
        namespace = self.definitions()
        expected_fs = object()
        constructor = Mock(return_value=expected_fs)
        properties = {
            "gcs.oauth2.token": self.token,
            "gcs.oauth2.token-expires-at": str(self.expires_ms),
            "gcs.default-bucket-location": "us-east1",
            "gcs.service.host": "https://storage.googleapis.com",
        }
        with patch("pyarrow.fs.GcsFileSystem", constructor):
            filesystem = namespace["ManagedGcsFileIO"](properties)._initialize_gcs_fs()
        self.assertIs(filesystem, expected_fs)
        constructor.assert_called_once()
        arguments = constructor.call_args.kwargs
        self.assertEqual(arguments["access_token"], self.token)
        expiry = arguments["credential_token_expiration"]
        self.assertIsInstance(expiry, datetime)
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        self.assertEqual(expiry, datetime.fromtimestamp(self.expires_ms / 1000, timezone.utc))
        self.assertEqual(arguments["retry_time_limit"], timedelta(seconds=20))
        self.assertEqual(arguments["default_bucket_location"], "us-east1")
        self.assertEqual(arguments["scheme"], "https")
        self.assertEqual(arguments["endpoint_override"], "storage.googleapis.com")

    def test_gcs_rejects_missing_malformed_or_expired_credentials_before_arrow(self):
        namespace = self.definitions()
        valid = {"gcs.oauth2.token": self.token, "gcs.oauth2.token-expires-at": str(self.expires_ms)}
        invalid = [
            {}, {"gcs.oauth2.token": self.token},
            {"gcs.oauth2.token-expires-at": str(self.expires_ms)},
            {**valid, "gcs.oauth2.token": ""},
            {**valid, "gcs.oauth2.token-expires-at": "not-a-timestamp"},
            {**valid, "gcs.oauth2.token-expires-at": "2030-01-01T00:00:00Z"},
            {**valid, "gcs.oauth2.token-expires-at": str(int(time.time() * 1000) - 60_000)},
            # Epoch seconds must not be silently accepted as future epoch ms.
            {**valid, "gcs.oauth2.token-expires-at": str(int(time.time()) + 3_600)},
        ]
        for properties in invalid:
            with self.subTest(keys=tuple(properties), expiry=properties.get("gcs.oauth2.token-expires-at")):
                constructor = Mock()
                with patch("pyarrow.fs.GcsFileSystem", constructor):
                    with self.assertRaises((ValueError, RuntimeError)) as raised:
                        namespace["ManagedGcsFileIO"](properties)._initialize_gcs_fs()
                constructor.assert_not_called()
                self.assertNotIn(self.token, str(raised.exception))

    def test_rest_gcs_adapter_preserves_merged_server_credentials_and_auth(self):
        namespace = self.definitions()
        for scheme in ("gs", "gcs"):
            with self.subTest(scheme=scheme):
                catalog = object.__new__(namespace["BoundedRestCatalog"])
                catalog.properties = {
                    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                    "gcs.oauth2.token": "TEST_ONLY_SUPERSEDED_CATALOG_TOKEN",
                    "catalog-setting": "preserved",
                }
                auth_marker = object()
                catalog._auth_manager = auth_marker
                returned = {
                    "gcs.oauth2.token": self.token,
                    "gcs.oauth2.token-expires-at": str(self.expires_ms),
                    "server-setting": "preserved",
                }
                adapted = catalog._load_file_io(returned, location=f"{scheme}://test-bucket/table/metadata.json")
                self.assertIsInstance(adapted, namespace["ManagedGcsFileIO"])
                self.assertEqual(adapted.properties["gcs.oauth2.token"], self.token)
                self.assertEqual(adapted.properties["gcs.oauth2.token-expires-at"], str(self.expires_ms))
                self.assertEqual(adapted.properties["server-setting"], "preserved")
                self.assertEqual(adapted.properties["catalog-setting"], "preserved")
                self.assertIn(auth_marker, adapted.properties.values())
                self.assertIsNot(adapted.properties, returned)
                self.assertIsNot(adapted.properties, catalog.properties)

    def test_rest_s3_keeps_original_fileio_object(self):
        namespace = self.definitions()
        catalog = object.__new__(namespace["BoundedRestCatalog"])
        base_io = PyArrowFileIO({"server-setting": "preserved"})
        with patch.object(RestCatalog, "_load_file_io", return_value=base_io) as parent_loader:
            returned = catalog._load_file_io({}, location="s3://test-bucket/table/metadata.json")
        parent_loader.assert_called_once()
        self.assertIs(returned, base_io)

    def test_config_accepts_aws_and_supported_gcp_region_shapes(self):
        cases = (("aws", "us-east-1"), ("gcp", "us-east1"),
                 ("gcp", "europe-west1"), ("gcp", "northamerica-northeast1"))
        for provider, region in cases:
            with self.subTest(provider=provider, region=region):
                namespace = self.config(cloud_fixture(provider, region))
                self.assertEqual(namespace["CFG"]["CONFLUENT_CLOUD"], provider)
                self.assertEqual(namespace["CFG"]["CONFLUENT_REGION"], region)
                self.assertEqual(namespace["missing_initial"], [])

    def test_config_rejects_mismatched_tableflow_host_and_resource_scope(self):
        valid = cloud_fixture()
        uri = valid["TABLEFLOW_REST_URI"]
        for bad_uri in (
            uri.replace(".gcp.", ".aws."),
            uri.replace("us-east1", "europe-west1"),
            uri.replace("tableflow.", "other-service."),
            uri.replace(ORG, "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            uri.replace("env-test123", "env-other123"),
        ):
            with self.subTest(uri=bad_uri), self.assertRaises(ValueError):
                self.config({**valid, "TABLEFLOW_REST_URI": bad_uri})

    def test_gcp_missing_region_stays_missing_and_blocks_live_mode(self):
        values = {**cloud_fixture(), "CONFLUENT_REGION": "", "TABLEFLOW_REST_URI": ""}
        namespace = self.config(values, live=False)
        self.assertEqual(namespace["CFG"]["CONFLUENT_REGION"], "")
        self.assertIn("CONFLUENT_REGION", namespace["missing_initial"])
        with self.assertRaisesRegex(ValueError, "CONFLUENT_REGION"):
            self.config(values, live=True)

    def test_config_rejects_region_shape_for_the_other_provider(self):
        for provider, region in (("gcp", "us-east-1"), ("aws", "us-east1")):
            values = {**cloud_fixture(provider, region), "TABLEFLOW_REST_URI": ""}
            with self.subTest(provider=provider, region=region), self.assertRaises(ValueError):
                self.config(values)


if __name__ == "__main__":
    unittest.main()
