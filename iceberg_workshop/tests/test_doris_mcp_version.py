"""Regression tests for the explicit official-server release-label adapter.

These tests use the installed official parser and feature matrix. They make no
database or OpenAI requests and do not assert that a live server was verified.
"""
from __future__ import annotations

import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))


class DorisReleaseLabelTests(unittest.TestCase):
    def setUp(self):
        from doris_mcp_server.tools import doris_version
        from doris_mcp_lab import server_launcher
        self.native = doris_version
        self.launcher = server_launcher
        self.original = doris_version._VERSION_PATTERN
        self.addCleanup(setattr, doris_version, "_VERSION_PATTERN", self.original)

    def test_release_label_preserves_actual_version_and_raw_evidence(self):
        examples = (
            ("Doris version doris-4.1.5-release", "4.1.5", None, None),
            ("Doris version doris-4.1.5-release-abcdef12345", "4.1.5", "abcdef12345", None),
            ("doris version doris-4.1.5-release-917b20be838", "4.1.5", "917b20be838", None),
            ("Apache Doris 4.0.6-release (shared data)", "4.0.6", None, "shared_data"),
        )
        for raw, _, _, _ in examples:
            self.assertFalse(self.native.parse_doris_version_comment(raw).is_parsed)
        self.assertTrue(self.launcher.apply_release_label_compatibility())
        for raw, core, commit, deployment in examples:
            with self.subTest(raw=raw):
                parsed = self.native.parse_doris_version_comment(raw)
                self.assertTrue(parsed.is_parsed)
                self.assertEqual(parsed.raw, raw)
                self.assertEqual(parsed.core, core)
                self.assertIsNone(parsed.prerelease)
                self.assertEqual(parsed.commit, commit)
                self.assertEqual(parsed.deployment_hint, deployment)

    def test_existing_native_forms_are_unchanged(self):
        comments = (
            "Doris version doris-4.0.5-rc01-59de8c4c524",
            "Doris version doris-4.1.5",
            "Doris version doris-4.1.5-abcdef1",
            "Doris version doris-3.0.0-beta2 (cloud mode)",
            "Apache Doris 2.1.5 (shared nothing)",
        )
        before = [self.native.parse_doris_version_comment(raw) for raw in comments]
        self.assertTrue(all(version.is_parsed for version in before))
        self.launcher.apply_release_label_compatibility()
        self.assertEqual(before, [self.native.parse_doris_version_comment(raw) for raw in comments])

    def test_unknown_suffixes_remain_unknown(self):
        comments = (
            "Doris version doris-4.1.5-vendor",
            "Doris version doris-4.1.5-release-custom",
            "Doris version doris-4.1.5-release-rc01",
            "Doris version doris-4.1.5-release.candidate",
            "Doris version doris-4.1.5-release-xyz12345",
            "Doris version doris-4.1-release",
            "MySQL 4.1.5-release",
            "unknown",
            "",
        )
        self.launcher.apply_release_label_compatibility()
        for raw in comments:
            with self.subTest(raw=raw):
                parsed = self.native.parse_doris_version_comment(raw)
                self.assertFalse(parsed.is_parsed)
                self.assertEqual(parsed.raw, raw)

    def test_native_version_gate_still_rejects_old_and_unknown_versions(self):
        from doris_mcp_server.tools.doris_feature_matrix import (
            DORIS_FEATURE_MATRIX, DorisClusterVersionVector,
        )
        self.launcher.apply_release_label_compatibility()
        cases = (
            ("Doris version doris-4.1.5-release", True, "VERSION_RANGE_MATCHED"),
            ("Doris version doris-1.9.9-release", False, "DORIS_VERSION_BELOW_MINIMUM"),
            ("Doris version doris-4.1.5-release-vendor", False, "DORIS_VERSION_UNKNOWN"),
        )
        for raw, compatible, reason in cases:
            with self.subTest(raw=raw):
                version = self.native.parse_doris_version_comment(raw)
                result = DORIS_FEATURE_MATRIX.evaluate(domain="doris_catalog", child_name="list_tables",
                    versions=DorisClusterVersionVector(master_fe=version))
                self.assertEqual(result.compatible, compatible)
                self.assertEqual(result.reason_code, reason)
                self.assertEqual(result.raw_version, raw)

    def test_parser_references_imported_before_patch_see_same_fix(self):
        from doris_mcp_server.tools.capability_detector import _component_version
        from doris_mcp_server.tools.doris_version import parse_doris_version_rows
        self.launcher.apply_release_label_compatibility()
        raw = "Doris version doris-4.1.5-release"
        observed = parse_doris_version_rows([{"@@version_comment": raw}])
        self.assertEqual(observed.raw, raw)
        self.assertEqual(observed.core, "4.1.5")
        self.assertEqual(_component_version("doris-4.1.5-release").core, "4.1.5")

    def test_adapter_is_idempotent(self):
        self.assertTrue(self.launcher.apply_release_label_compatibility())
        first = self.native._VERSION_PATTERN
        self.assertFalse(self.launcher.apply_release_label_compatibility())
        self.assertIs(self.native._VERSION_PATTERN, first)

    def test_other_package_or_unreviewed_parser_fails_closed(self):
        with patch.object(self.launcher.metadata, "version", return_value="1.0.1"):
            with self.assertRaisesRegex(RuntimeError, "requires doris-mcp-server==1.0.0"):
                self.launcher.apply_release_label_compatibility()
        self.assertIs(self.native._VERSION_PATTERN, self.original)
        self.native._VERSION_PATTERN = re.compile(r".*")
        with self.assertRaisesRegex(RuntimeError, "differs from the reviewed"):
            self.launcher.apply_release_label_compatibility()

    def test_absolute_launcher_reaches_official_help_from_temporary_cwd(self):
        with tempfile.TemporaryDirectory(prefix="doris-launcher-test-") as folder:
            result = subprocess.run([sys.executable, str(WORKSHOP / "doris_mcp_lab/server_launcher.py"),
                "--help"], cwd=folder, text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Apache Doris MCP Server", result.stdout)
        self.assertIn("--transport", result.stdout)


if __name__ == "__main__":
    unittest.main()
