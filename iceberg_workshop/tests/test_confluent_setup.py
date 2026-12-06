"""Local contract tests for the Confluent setup wizard; never use real credentials.

Run from iceberg_workshop with:
    python -m unittest discover -s tests -p test_confluent_setup.py -v

The test suite uses only the standard library. The wizard itself uses the project's
pinned python-dotenv dependency. All files are created in temporary directories.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


WORKSHOP = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("confluent_setup_under_test", WORKSHOP / "setup_confluent.py")
assert SPEC is not None and SPEC.loader is not None
setup = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = setup
SPEC.loader.exec_module(setup)


# Deliberately synthetic values: these do not identify any real account or key.
ORG = "11111111-2222-4333-8444-555555555555"
VALID = {
    "CONFLUENT_CLOUD": "aws",
    "CONFLUENT_REGION": "us-east-1",
    "CONFLUENT_ORG_ID": ORG,
    "CONFLUENT_ENV_ID": "env-test123",
    "KAFKA_CLUSTER_ID": "lkc-test123",
    "KAFKA_BOOTSTRAP_SERVERS": "pkc-test123.us-east-1.aws.confluent.cloud:9092",
    "KAFKA_API_KEY": "TESTONLYKAFKA0001",
    "KAFKA_API_SECRET": "TEST_ONLY_KAFKA_SECRET_NEVER_A_REAL_CREDENTIAL",
    "SCHEMA_REGISTRY_URL": "https://psrc-test123.us-east-1.aws.confluent.cloud",
    "SCHEMA_REGISTRY_API_KEY": "TESTONLYSCHEMA001",
    "SCHEMA_REGISTRY_API_SECRET": "TEST_ONLY_SCHEMA_SECRET_NEVER_A_REAL_CREDENTIAL",
    "FLINK_API_KEY": "TESTONLYFLINK0001",
    "FLINK_API_SECRET": "TEST_ONLY_FLINK_SECRET_NEVER_A_REAL_CREDENTIAL",
    "FLINK_COMPUTE_POOL_ID": "lfcp-test123",
    "FLINK_CATALOG": "Synthetic Workshop Environment",
    "FLINK_DATABASE": "Synthetic Workshop Kafka",
    "TABLEFLOW_REST_URI": (
        "https://tableflow.us-east-1.aws.confluent.cloud/iceberg/catalog/organizations/"
        + ORG + "/environments/env-test123"
    ),
    "TABLEFLOW_API_KEY": "TESTONLYTABLE0001",
    "TABLEFLOW_API_SECRET": "TEST_ONLY_TABLEFLOW_SECRET_NEVER_A_REAL_CREDENTIAL",
    "DEMO_TOPIC_PREFIX": "synthetic_workshop",
    "DEMO_RUN_ID": "",
}
SECRET_FIELDS = (
    "KAFKA_API_KEY", "KAFKA_API_SECRET", "SCHEMA_REGISTRY_API_KEY",
    "SCHEMA_REGISTRY_API_SECRET", "FLINK_API_KEY", "FLINK_API_SECRET",
    "TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET",
)
TABLEFLOW_FIELDS = {"TABLEFLOW_REST_URI", "TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET"}


def gcp_fixture(region="us-east1"):
    """Synthetic GCP endpoints; no resource is contacted or provisioned."""
    return {
        **VALID,
        "CONFLUENT_CLOUD": "gcp",
        "CONFLUENT_REGION": region,
        "KAFKA_BOOTSTRAP_SERVERS": f"pkc-test123.{region}.gcp.confluent.cloud:9092",
        "SCHEMA_REGISTRY_URL": f"https://psrc-test123.{region}.gcp.confluent.cloud",
        "TABLEFLOW_REST_URI": (
            f"https://tableflow.{region}.gcp.confluent.cloud/iceberg/catalog/organizations/"
            + ORG + "/environments/env-test123"
        ),
    }


def fixture_text(values=None):
    """Baseline values contain no quote/backslash; the writer tests cover those."""
    selected = VALID if values is None else values
    return "# Synthetic test settings only\n" + "".join(
        f"{key}='{value}'\n" for key, value in selected.items()
    )


class ConfluentSetupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.base = Path(directory.name)
        self.target = self.base / ".env.confluent"
        (self.base / ".env.confluent.example").write_text(fixture_text(), encoding="utf-8")

    def save_fixture(self, values=None, prefix=""):
        self.target.write_text(prefix + fixture_text(values), encoding="utf-8")
        return self.target.read_bytes()

    def call_check(self, *arguments, environment=None):
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, environment or {}, clear=True), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            result = setup.main(["--check", *arguments], base_dir=self.base)
        return result, stdout.getvalue() + stderr.getvalue()

    def assert_no_configuration_values(self, output, values=VALID):
        # Include opaque IDs, endpoints and display names as well as all eight
        # credentials. Exclude short generic words which can appear in help text.
        for key, value in values.items():
            if value and key not in {"CONFLUENT_CLOUD", "CONFLUENT_REGION", "DEMO_TOPIC_PREFIX", "DEMO_RUN_ID"}:
                self.assertNotIn(value, output, msg=f"Output disclosed {key}")

    def test_complete_configuration_validates(self):
        result = setup.validate_values(VALID, require_tableflow=True)
        self.assertTrue(result.ok)
        self.assertEqual(result.missing, ())
        self.assertEqual(result.malformed, {})
        self.assertEqual(result.deferred, ())

    def test_missing_initial_field_is_not_deferred(self):
        values = {**VALID, "KAFKA_API_SECRET": ""}
        result = setup.validate_values(values)
        self.assertFalse(result.ok)
        self.assertIn("KAFKA_API_SECRET", result.missing)
        self.assertNotIn("KAFKA_API_SECRET", result.deferred)

    def test_missing_tableflow_is_deferred_until_required(self):
        values = {**VALID, **dict.fromkeys(TABLEFLOW_FIELDS, "")}
        result = setup.validate_values(values)
        self.assertTrue(result.ok)
        self.assertEqual(result.missing, ())
        self.assertEqual(set(result.deferred), TABLEFLOW_FIELDS)
        required = setup.validate_values(values, require_tableflow=True)
        self.assertFalse(required.ok)
        self.assertEqual(set(required.missing), TABLEFLOW_FIELDS)
        self.assertEqual(required.deferred, ())

    def test_configured_malformed_tableflow_is_not_silently_deferred(self):
        result = setup.validate_values({**VALID, "TABLEFLOW_REST_URI": "http://invalid.example/catalog"})
        self.assertFalse(result.ok)
        self.assertIn("TABLEFLOW_REST_URI", result.malformed)

    def test_placeholders_are_missing_not_configured(self):
        for placeholder in ("replace_me", "replace_with_secret", "your_api_key"):
            with self.subTest(placeholder=placeholder):
                result = setup.validate_values({**VALID, "FLINK_API_KEY": placeholder})
                self.assertIn("FLINK_API_KEY", result.missing)
                self.assertFalse(result.ok)

    def test_invalid_endpoint_and_resource_shapes_are_rejected(self):
        cases = [
            ("CONFLUENT_CLOUD", "azure"),
            ("CONFLUENT_ORG_ID", "not-an-organization-uuid"),
            ("CONFLUENT_ENV_ID", "lkc-test123"),
            ("KAFKA_CLUSTER_ID", "env-test123"),
            ("FLINK_COMPUTE_POOL_ID", "lkc-test123"),
            ("KAFKA_BOOTSTRAP_SERVERS", "https://pkc-test123.us-east-1.aws.confluent.cloud:9092"),
            ("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            ("KAFKA_BOOTSTRAP_SERVERS", "pkc-test123.us-east-1.aws.confluent.cloud"),
            ("SCHEMA_REGISTRY_URL", "http://psrc-test123.us-east-1.aws.confluent.cloud"),
            ("SCHEMA_REGISTRY_URL", "https://user:secret@psrc-test123.us-east-1.aws.confluent.cloud"),
            ("SCHEMA_REGISTRY_URL", VALID["SCHEMA_REGISTRY_URL"] + "/subjects"),
            ("SCHEMA_REGISTRY_URL", VALID["SCHEMA_REGISTRY_URL"] + "?token=TEST_ONLY"),
            ("TABLEFLOW_REST_URI", VALID["TABLEFLOW_REST_URI"] + "/v1/oauth/tokens"),
            ("TABLEFLOW_REST_URI", VALID["TABLEFLOW_REST_URI"] + "#fragment"),
            ("TABLEFLOW_REST_URI", VALID["TABLEFLOW_REST_URI"].replace(ORG, "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")),
            ("TABLEFLOW_REST_URI", VALID["TABLEFLOW_REST_URI"].replace("env-test123", "env-other123")),
            ("TABLEFLOW_REST_URI", VALID["TABLEFLOW_REST_URI"].replace("us-east-1", "eu-west-1")),
        ]
        for key, value in cases:
            with self.subTest(field=key, value=value):
                result = setup.validate_values({**VALID, key: value})
                self.assertFalse(result.ok)
                self.assertIn(key, result.malformed)

    def test_endpoint_trailing_slashes_and_cross_region_sr_shape_are_valid(self):
        values = {**VALID,
                  "SCHEMA_REGISTRY_URL": "https://psrc-test123.eu-west-1.aws.confluent.cloud/",
                  "TABLEFLOW_REST_URI": VALID["TABLEFLOW_REST_URI"] + "/"}
        self.assertTrue(setup.validate_values(values, require_tableflow=True).ok)

    def test_gcp_region_shapes_and_environment_schema_registry_endpoints(self):
        for region in ("us-east1", "europe-west1", "northamerica-northeast1"):
            for registry_url in (
                f"https://psrc-test123.{region}.gcp.confluent.cloud",
                "https://psrc-test123.europe-west2.gcp.confluent.cloud",
                VALID["SCHEMA_REGISTRY_URL"],
            ):
                with self.subTest(region=region, schema_registry=registry_url):
                    values = {**gcp_fixture(region), "SCHEMA_REGISTRY_URL": registry_url}
                    result = setup.validate_values(values, require_tableflow=True)
                    self.assertTrue(result.ok, result.malformed)
                    self.assertEqual(result.missing, ())

    def test_region_syntax_must_match_selected_cloud(self):
        for provider, region in (
            ("aws", "us-east1"), ("aws", "europe-west1"),
            ("aws", "northamerica-northeast1"), ("gcp", "us-east-1"),
            ("gcp", "eu-west-1"),
        ):
            with self.subTest(provider=provider, region=region):
                values = {**VALID, **dict.fromkeys(TABLEFLOW_FIELDS, ""),
                          "CONFLUENT_CLOUD": provider, "CONFLUENT_REGION": region}
                result = setup.validate_values(values)
                self.assertFalse(result.ok)
                self.assertIn("CONFLUENT_REGION", result.malformed)

    def test_gcp_tableflow_rejects_wrong_provider_region_or_resource_scope(self):
        valid = gcp_fixture()
        invalid_uris = (
            valid["TABLEFLOW_REST_URI"].replace(".gcp.", ".aws."),
            valid["TABLEFLOW_REST_URI"].replace("us-east1", "europe-west1"),
            valid["TABLEFLOW_REST_URI"].replace("us-east1", "us-east-1"),
            valid["TABLEFLOW_REST_URI"].replace(ORG, "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            valid["TABLEFLOW_REST_URI"].replace("env-test123", "env-other123"),
            VALID["TABLEFLOW_REST_URI"],
        )
        for uri in invalid_uris:
            with self.subTest(uri=uri):
                result = setup.validate_values({**valid, "TABLEFLOW_REST_URI": uri}, require_tableflow=True)
                self.assertFalse(result.ok)
                self.assertIn("TABLEFLOW_REST_URI", result.malformed)
        aws_with_gcp_host = setup.validate_values({
            **VALID, "TABLEFLOW_REST_URI": valid["TABLEFLOW_REST_URI"],
        })
        self.assertFalse(aws_with_gcp_host.ok)
        self.assertIn("TABLEFLOW_REST_URI", aws_with_gcp_host.malformed)

    def test_read_settings_uses_file_not_process_environment(self):
        original = self.save_fixture()
        with patch.dict(os.environ, {"KAFKA_API_SECRET": "TEST_ONLY_PROCESS_OVERRIDE", "CONFLUENT_REGION": "invalid"}):
            values, sources, read_original, base_text = setup.read_settings(self.base)
        self.assertEqual(values, VALID)
        self.assertEqual(read_original, original)
        self.assertEqual(base_text, original.decode("utf-8"))
        self.assertEqual(set(sources), set(VALID))

    def test_example_supplies_defaults_but_never_example_credentials(self):
        values, _, original, base_text = setup.read_settings(self.base)
        self.assertIsNone(original)
        self.assertEqual(values["CONFLUENT_CLOUD"], "aws")
        self.assertEqual(values["CONFLUENT_REGION"], "us-east-1")
        self.assertIn("Synthetic test settings", base_text)
        for field in SECRET_FIELDS:
            self.assertEqual(values[field], "")

    def test_explicit_empty_file_value_is_not_filled_from_template(self):
        self.save_fixture({**VALID, "CONFLUENT_REGION": ""})
        values, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(values["CONFLUENT_REGION"], "")

    def test_secrets_round_trip_dollars_backslashes_and_both_quotes(self):
        original = self.save_fixture()
        opaque = r'''TEST_ONLY_${EXPANSION_TEST}_$HOME\folder\leaf 'single' "double" +/= #hash\n'''
        values = {**VALID, **{key: opaque + "_" + str(index) for index, key in enumerate(SECRET_FIELDS)}}
        with patch.dict(os.environ, {"EXPANSION_TEST": "MUST_NOT_EXPAND"}):
            setup.write_settings(self.base, values, original_bytes=original)
            reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, values)
        self.assertNotIn("MUST_NOT_EXPAND", self.target.read_text(encoding="utf-8"))

    def test_write_preserves_comments_and_unknown_fields(self):
        retained = "# Keep this comment: שלום\nUNRELATED_SETTING='leave ${LITERAL} and \\path alone'\n"
        original = self.save_fixture(prefix=retained)
        setup.write_settings(self.base, {**VALID, "FLINK_CATALOG": "Changed Synthetic Environment"}, original_bytes=original)
        text = self.target.read_text(encoding="utf-8")
        self.assertIn(retained, text)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread["FLINK_CATALOG"], "Changed Synthetic Environment")

    def test_concurrent_edit_is_not_overwritten(self):
        original = self.save_fixture()
        concurrent = original + b"# changed by another editor\n"
        self.target.write_bytes(concurrent)
        with self.assertRaises((RuntimeError, ValueError, OSError)):
            setup.write_settings(self.base, VALID, original_bytes=original)
        self.assertEqual(self.target.read_bytes(), concurrent)

    def test_failed_atomic_replace_leaves_original_file_intact(self):
        original = self.save_fixture()
        with patch.object(setup.os, "replace", side_effect=PermissionError("synthetic replace failure")):
            with self.assertRaises(OSError):
                setup.write_settings(self.base, {**VALID, "FLINK_DATABASE": "Changed Synthetic Cluster"}, original_bytes=original)
        self.assertEqual(self.target.read_bytes(), original)
        self.assertEqual(list(self.base.glob(".env.confluent.*.tmp")), [])

    def test_multiline_and_nul_secret_values_never_replace_original(self):
        original = self.save_fixture()
        for invalid in ("TEST_ONLY\nsecond line", "TEST_ONLY\rsecond line", "TEST_ONLY\x00tail"):
            with self.subTest(value=repr(invalid)), self.assertRaises(ValueError):
                setup.write_settings(self.base, {**VALID, "KAFKA_API_SECRET": invalid}, original_bytes=original)
            self.assertEqual(self.target.read_bytes(), original)

    def test_symlink_target_is_refused_without_changing_referent(self):
        referent = self.base / "external-settings.txt"
        content = fixture_text().encode("utf-8")
        referent.write_bytes(content)
        try:
            self.target.symlink_to(referent)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"This platform cannot create a test symlink: {type(exc).__name__}")
        with self.assertRaises((RuntimeError, ValueError, OSError)):
            setup.write_settings(self.base, VALID, original_bytes=content)
        self.assertTrue(self.target.is_symlink())
        self.assertEqual(referent.read_bytes(), content)
        result, _ = self.call_check()
        self.assertEqual(result, 2)

    def test_check_ignores_environment_and_does_not_disclose_values(self):
        self.save_fixture()
        result, output = self.call_check(environment={
            "CONFLUENT_CLOUD": "gcp", "KAFKA_API_SECRET": "TEST_ONLY_PROCESS_OVERRIDE",
            "FLINK_CATALOG": "TEST_ONLY_PROCESS_CATALOG",
        })
        self.assertEqual(result, 0)
        self.assert_no_configuration_values(output)
        self.assertNotIn("TEST_ONLY_PROCESS_OVERRIDE", output)
        self.assertNotIn("TEST_ONLY_PROCESS_CATALOG", output)

    def test_check_does_not_fill_missing_file_fields_from_environment_or_template(self):
        for missing in ("KAFKA_API_SECRET", "CONFLUENT_REGION"):
            with self.subTest(missing=missing):
                self.save_fixture({key: value for key, value in VALID.items() if key != missing})
                result, output = self.call_check(environment={missing: VALID[missing]})
                self.assertEqual(result, 1)
                self.assertIn(missing + ": MISSING", output)

    def test_check_missing_saved_file_does_not_validate_example_as_saved(self):
        result, output = self.call_check()
        self.assertEqual(result, 1)
        self.assertIn("KAFKA_API_KEY: MISSING", output)
        self.assertFalse(self.target.exists())

    def test_check_tableflow_requirement_flag(self):
        self.save_fixture({**VALID, **dict.fromkeys(TABLEFLOW_FIELDS, "")})
        ordinary, output = self.call_check()
        required, required_output = self.call_check("--require-tableflow")
        self.assertEqual(ordinary, 0)
        self.assertEqual(required, 1)
        self.assertIn("TABLEFLOW_API_SECRET: DEFERRED", output)
        self.assertIn("TABLEFLOW_API_SECRET: MISSING", required_output)

    def test_check_has_no_network_calls_or_prompts(self):
        self.save_fixture()
        names = (
            "socket.socket", "socket.create_connection", "socket.getaddrinfo",
            "urllib.request.urlopen", "http.client.HTTPConnection.connect",
            "http.client.HTTPSConnection.connect", "builtins.input", "getpass.getpass",
        )
        with contextlib.ExitStack() as stack:
            guards = [stack.enter_context(patch(name, side_effect=AssertionError("check must remain local"))) for name in names]
            result, _ = self.call_check()
        self.assertEqual(result, 0)
        for guard in guards:
            guard.assert_not_called()

    def test_noninteractive_setup_returns_two_without_writing(self):
        original = self.save_fixture()
        def unexpected(*args, **kwargs):
            self.fail("Noninteractive setup must not prompt")
        messages = []
        result = setup.run_setup(self.base, ask=unexpected, ask_secret=unexpected, emit=messages.append, interactive=False)
        self.assertEqual(result, 2)
        self.assertEqual(self.target.read_bytes(), original)
        self.assert_no_configuration_values("\n".join(messages))

    def test_cancellation_during_secret_input_preserves_original_bytes(self):
        original = self.save_fixture(prefix="# Preserve exact bytes on cancellation\n")
        for interruption in (KeyboardInterrupt, EOFError):
            with self.subTest(interruption=interruption.__name__):
                def cancel(*args, **kwargs):
                    raise interruption()
                messages = []
                result = setup.run_setup(self.base, ask=lambda *a, **k: "", ask_secret=cancel,
                                         emit=messages.append, interactive=True)
                self.assertEqual(result, 130)
                self.assertEqual(self.target.read_bytes(), original)
                self.assert_no_configuration_values("\n".join(messages))

    def test_blank_responses_preserve_existing_values_and_hide_all_eight_credentials(self):
        self.save_fixture()
        public_prompts, secret_prompts, messages = [], [], []
        def public(prompt):
            public_prompts.append(prompt)
            return ""
        def secret(prompt):
            secret_prompts.append(prompt)
            return ""
        result = setup.run_setup(self.base, ask=public, ask_secret=secret, emit=messages.append, interactive=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, VALID)
        self.assertEqual(len(secret_prompts), 8)
        for field in SECRET_FIELDS:
            self.assertTrue(any(prompt.startswith(field + " ") for prompt in secret_prompts))
            self.assertFalse(any(prompt.startswith(field + " ") for prompt in public_prompts))
            self.assertNotIn(VALID[field], "\n".join(public_prompts + secret_prompts + messages))
        self.assert_no_configuration_values("\n".join(messages))

    def test_interactive_incomplete_initial_returns_one(self):
        self.save_fixture({**VALID, "KAFKA_API_SECRET": ""})
        result = setup.run_setup(self.base, ask=lambda *a, **k: "", ask_secret=lambda *a, **k: "",
                                 emit=lambda message: None, interactive=True)
        self.assertEqual(result, 1)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread["KAFKA_API_SECRET"], "")

    def test_interactive_complete_initial_can_defer_tableflow(self):
        self.save_fixture({**VALID, **dict.fromkeys(TABLEFLOW_FIELDS, "")})
        result = setup.run_setup(self.base, ask=lambda *a, **k: "", ask_secret=lambda *a, **k: "",
                                 emit=lambda message: None, interactive=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        validation = setup.validate_values(reread)
        self.assertTrue(validation.ok)
        self.assertIn("TABLEFLOW_API_KEY", validation.deferred)
        self.assertIn("TABLEFLOW_API_SECRET", validation.deferred)

    def test_interactive_derives_gcp_tableflow_uri_from_supplied_cloud_and_region(self):
        self.save_fixture({**VALID, "TABLEFLOW_REST_URI": ""})
        expected = gcp_fixture()
        responses = {
            "CONFLUENT_CLOUD": "gcp",
            "CONFLUENT_REGION": "us-east1",
            "KAFKA_BOOTSTRAP_SERVERS": expected["KAFKA_BOOTSTRAP_SERVERS"],
            "SCHEMA_REGISTRY_URL": expected["SCHEMA_REGISTRY_URL"],
        }
        def public(prompt):
            return responses.get(prompt.split(" ", 1)[0], "")
        result = setup.run_setup(self.base, ask=public, ask_secret=lambda *a, **k: "",
                                 emit=lambda message: None, interactive=True, require_tableflow=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, expected)

    def test_blank_interactive_responses_preserve_existing_gcp_settings(self):
        expected = gcp_fixture("northamerica-northeast1")
        self.save_fixture(expected)
        result = setup.run_setup(self.base, ask=lambda *a, **k: "", ask_secret=lambda *a, **k: "",
                                 emit=lambda message: None, interactive=True, require_tableflow=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, expected)

    def test_gcp_template_defaults_survive_blank_prompt_responses(self):
        expected = gcp_fixture()
        (self.base / ".env.confluent.example").write_text(fixture_text(expected), encoding="utf-8")
        values, _, original, _ = setup.read_settings(self.base)
        self.assertIsNone(original)
        self.assertEqual(values["CONFLUENT_CLOUD"], "gcp")
        self.assertEqual(values["CONFLUENT_REGION"], "us-east1")
        def public(prompt):
            field = prompt.split(" ", 1)[0]
            if field in {"CONFLUENT_CLOUD", "CONFLUENT_REGION", "DEMO_TOPIC_PREFIX", "TABLEFLOW_REST_URI"}:
                return ""
            return expected[field]
        def secret(prompt):
            return expected[prompt.split(" ", 1)[0]]
        result = setup.run_setup(self.base, ask=public, ask_secret=secret,
                                 emit=lambda message: None, interactive=True, require_tableflow=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, expected)

    def test_changing_cloud_does_not_silently_rewrite_existing_region(self):
        original = self.save_fixture({**VALID, "TABLEFLOW_REST_URI": ""})
        def public(prompt):
            return "gcp" if prompt.startswith("CONFLUENT_CLOUD ") else ""
        result = setup.run_setup(self.base, ask=public, ask_secret=lambda *a, **k: "",
                                 emit=lambda message: None, interactive=True)
        self.assertEqual(result, 2)
        self.assertEqual(self.target.read_bytes(), original)

    def write_profile_fixture(self, values):
        profile = self.base / "synthetic-profile.env"
        lines = ["# Synthetic nonsecret profile only\n"]
        for key, value in values.items():
            encoded = value.replace("\\", "\\\\").replace("'", "\\'")
            lines.append(f"{key}='{encoded}'\n")
        profile.write_text("".join(lines), encoding="utf-8")
        return profile

    def test_full_profile_skips_public_prompts_and_preserves_raw_file_credentials(self):
        opaque = r'''TEST_ONLY_${PROFILE_EXPAND}_$HOME\folder 'single' "double" +/= #hash\n'''
        existing = {**VALID, "DEMO_RUN_ID": "previous_run",
                    **{key: opaque + "_" + str(index) for index, key in enumerate(SECRET_FIELDS)}}
        original = self.save_fixture()
        setup.write_settings(self.base, existing, original_bytes=original)
        public_values = {key: value for key, value in gcp_fixture().items() if key not in SECRET_FIELDS}
        public_values["FLINK_CATALOG"] = r'''Synthetic ${PROFILE_EXPAND}\path 'single' "double"'''
        profile = self.write_profile_fixture(public_values)
        secret_prompts, messages = [], []
        def unexpected_public(prompt):
            self.fail("A fully supplied profile must skip all public prompts")
        def secret(prompt):
            secret_prompts.append(prompt)
            return ""
        with patch.dict(os.environ, {"PROFILE_EXPAND": "MUST_NOT_EXPAND"}):
            self.assertEqual(setup.read_profile(profile), public_values)
            result = setup.run_setup(self.base, profile=profile, ask=unexpected_public, ask_secret=secret,
                                     emit=messages.append, interactive=True, require_tableflow=True)
        self.assertEqual(result, 0)
        expected = {**existing, **public_values}
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, expected)
        self.assertEqual(reread["DEMO_RUN_ID"], "")
        self.assertEqual(len(secret_prompts), 8)
        self.assertEqual({prompt.split(" ", 1)[0] for prompt in secret_prompts}, set(SECRET_FIELDS))
        self.assert_no_configuration_values("\n".join(messages + secret_prompts), expected)
        self.assertNotIn("MUST_NOT_EXPAND", self.target.read_text(encoding="utf-8"))

    def test_invalid_profiles_are_rejected_before_prompts_and_never_overwrite(self):
        original = self.save_fixture()
        variants = [
            "UNKNOWN_PROFILE_FIELD='synthetic'\n",
            "KAFKA_API_SECRET=''\n",
            "FLINK_API_KEY='TEST_ONLY_FORBIDDEN_PROFILE_KEY'\n",
            "CONFLUENT_CLOUD='azure'\n",
            "SCHEMA_REGISTRY_URL='http://psrc-test123.us-east-1.aws.confluent.cloud'\n",
            "FLINK_CATALOG='unterminated\n",
        ]
        profile = self.base / "invalid-profile.env"
        for content in variants:
            with self.subTest(profile_kind=content.split("=", 1)[0]):
                profile.write_text(content, encoding="utf-8")
                def unexpected(*args, **kwargs):
                    self.fail("Invalid profiles must fail before public or secret prompts")
                messages = []
                captured = io.StringIO()
                with contextlib.redirect_stdout(captured), contextlib.redirect_stderr(captured):
                    result = setup.run_setup(self.base, profile=profile, ask=unexpected, ask_secret=unexpected,
                                             emit=messages.append, interactive=True)
                self.assertEqual(result, 2)
                self.assertEqual(self.target.read_bytes(), original)
                output = captured.getvalue() + "\n".join(messages)
                self.assert_no_configuration_values(output)
                self.assertNotIn("TEST_ONLY_FORBIDDEN_PROFILE_KEY", output)

    def test_check_and_profile_are_mutually_exclusive_without_disclosing_values(self):
        original = self.save_fixture()
        profile = self.write_profile_fixture({key: value for key, value in gcp_fixture().items()
                                              if key not in SECRET_FIELDS})
        with patch("builtins.input", side_effect=AssertionError("check must not prompt")), \
                patch("getpass.getpass", side_effect=AssertionError("check must not prompt")):
            result, output = self.call_check("--profile", str(profile))
        self.assertEqual(result, 2)
        self.assertEqual(self.target.read_bytes(), original)
        self.assert_no_configuration_values(output)

    def test_partial_profile_preserves_file_blanks_and_credentials_without_interpolation(self):
        existing = {**gcp_fixture(), "DEMO_TOPIC_PREFIX": "", "DEMO_RUN_ID": "previous_run"}
        self.save_fixture(existing)
        supplied = {"FLINK_CATALOG": r"Synthetic ${PROFILE_EXPAND}\literal", "DEMO_RUN_ID": ""}
        profile = self.write_profile_fixture(supplied)
        public_prompts, secret_prompts, messages = [], [], []
        def public(prompt):
            public_prompts.append(prompt)
            return ""
        def secret(prompt):
            secret_prompts.append(prompt)
            return ""
        with patch.dict(os.environ, {"PROFILE_EXPAND": "MUST_NOT_EXPAND"}):
            self.assertEqual(setup.read_profile(profile), supplied)
            result = setup.run_setup(self.base, profile=profile, ask=public, ask_secret=secret,
                                     emit=messages.append, interactive=True, require_tableflow=True)
        self.assertEqual(result, 0)
        reread, _, _, _ = setup.read_settings(self.base)
        self.assertEqual(reread, {**existing, **supplied})
        self.assertEqual(reread["DEMO_TOPIC_PREFIX"], "")
        prompted_fields = {prompt.split(" ", 1)[0] for prompt in public_prompts}
        self.assertEqual(prompted_fields, set(VALID) - set(SECRET_FIELDS) - set(supplied))
        self.assertEqual(len(secret_prompts), 8)
        for field in SECRET_FIELDS:
            self.assertNotIn(existing[field], "\n".join(public_prompts + secret_prompts + messages))


if __name__ == "__main__":
    unittest.main()
