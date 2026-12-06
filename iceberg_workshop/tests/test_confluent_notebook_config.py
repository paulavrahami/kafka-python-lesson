"""Exercise notebook 03's real config cell without network or notebook imports."""
import contextlib
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import urlparse
import uuid

from dotenv import dotenv_values

NOTEBOOK = Path(__file__).resolve().parents[1] / "03_confluent_kafka_flink_iceberg_HE.ipynb"
CONFIG_SOURCE = "".join(json.loads(NOTEBOOK.read_text(encoding="utf-8"))["cells"][5]["source"])


class NotebookConfigTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.workshop = self.root / "iceberg_workshop"
        self.workshop.mkdir()
        (self.workshop / ".env.confluent.example").touch()

    def run_cell(self, cwd, environment=None):
        namespace = {
            "Path": Path, "os": os, "re": re, "datetime": datetime,
            "timezone": timezone, "uuid": uuid, "dotenv_values": dotenv_values,
            "urlparse": urlparse, "RUN_LIVE_CLOUD": False,
        }
        output = io.StringIO()
        with patch.dict(os.environ, environment or {}, clear=True), \
                patch.object(Path, "cwd", return_value=cwd), \
                contextlib.redirect_stdout(output):
            exec(compile(CONFIG_SOURCE, str(NOTEBOOK) + ":config", "exec"), namespace)
        return namespace, output.getvalue()

    def test_finds_same_file_from_repo_and_workshop(self):
        selected = self.workshop / ".env.confluent"
        selected.write_text("FLINK_CATALOG='Training environment'\n", encoding="utf-8")
        for cwd in (self.root, self.workshop):
            with self.subTest(cwd=cwd):
                namespace, _ = self.run_cell(cwd)
                self.assertEqual(namespace["ENV_FILE"], selected)
                self.assertEqual(namespace["CFG"]["FLINK_CATALOG"], "Training environment")

    def test_missing_file_has_useful_workshop_path_and_offline_still_runs(self):
        namespace, output = self.run_cell(self.root)
        self.assertEqual(namespace["ENV_FILE"], self.workshop / ".env.confluent")
        self.assertIn("setup_confluent.py", output)
        self.assertTrue(namespace["missing_initial"])

    def test_ambiguous_files_require_explicit_selection(self):
        (self.root / ".env.confluent").touch()
        chosen = self.workshop / ".env.confluent"
        chosen.touch()
        with self.assertRaisesRegex(ValueError, "Two .env.confluent files"):
            self.run_cell(self.root)
        namespace, _ = self.run_cell(self.root, {"ICEBERG_CONFLUENT_ENV_FILE": str(chosen)})
        self.assertEqual(namespace["ENV_FILE"], chosen)

    def test_explicit_missing_file_is_not_silently_ignored(self):
        with self.assertRaisesRegex(FileNotFoundError, "existing local file"):
            self.run_cell(self.root, {"ICEBERG_CONFLUENT_ENV_FILE": "absent.env"})

    def test_explicit_relative_path_resolves_from_kernel_directory(self):
        chosen = self.root / "custom.env"
        chosen.write_text("CONFLUENT_REGION=eu-west-1\n", encoding="utf-8")
        namespace, _ = self.run_cell(self.root, {"ICEBERG_CONFLUENT_ENV_FILE": "custom.env"})
        self.assertEqual(namespace["ENV_FILE"], chosen)
        self.assertEqual(namespace["CFG"]["CONFLUENT_REGION"], "eu-west-1")

    def test_empty_environment_does_not_hide_file_value(self):
        secret = "SYNTHETIC_FILE_SECRET_17"
        (self.workshop / ".env.confluent").write_text("KAFKA_API_SECRET=" + secret + "\n", encoding="utf-8")
        namespace, output = self.run_cell(self.root, {"KAFKA_API_SECRET": "  "})
        self.assertEqual(namespace["CFG"]["KAFKA_API_SECRET"], secret)
        self.assertNotIn(secret, output)

    def test_nonempty_environment_override_reports_name_only(self):
        file_secret, process_secret = "SYNTHETIC_FILE_SECRET_18", "SYNTHETIC_PROCESS_SECRET_19"
        (self.workshop / ".env.confluent").write_text("KAFKA_API_SECRET=" + file_secret + "\n", encoding="utf-8")
        namespace, output = self.run_cell(self.root, {"KAFKA_API_SECRET": process_secret})
        self.assertEqual(namespace["CFG"]["KAFKA_API_SECRET"], process_secret)
        self.assertIn("process variables override", output)
        self.assertIn("KAFKA_API_SECRET", output)
        self.assertNotIn(file_secret, output)
        self.assertNotIn(process_secret, output)

    def test_dollar_braces_in_secret_are_literal(self):
        secret = "SYNTHETIC_${EXPANSION_TEST}_+abc="
        (self.workshop / ".env.confluent").write_text("KAFKA_API_SECRET='" + secret + "'\n", encoding="utf-8")
        namespace, output = self.run_cell(self.root, {"EXPANSION_TEST": "must_not_substitute"})
        self.assertEqual(namespace["CFG"]["KAFKA_API_SECRET"], secret)
        self.assertNotIn(secret, output)
        self.assertNotIn("must_not_substitute", output)

    def test_long_run_names_fit_existing_transaction_prefix_and_stay_distinct(self):
        names = []
        for run_id in ("R" * 39 + "A", "R" * 39 + "B"):
            namespace, _ = self.run_cell(self.root, {"DEMO_RUN_ID": run_id})
            current = namespace["STATEMENT_NAMES"]
            for name in current.values():
                self.assertTrue(name.startswith("flinklab-iceberg3-"))
                self.assertLessEqual(len(name), 63)
                self.assertRegex(name, r"^[a-z0-9][a-z0-9-]*[a-z0-9]$")
                self.assertTrue(("_confluent-flink_" + name).startswith("_confluent-flink_flinklab-"))
            names.append(current["stream"])
        self.assertNotEqual(*names)


if __name__ == "__main__":
    unittest.main()
