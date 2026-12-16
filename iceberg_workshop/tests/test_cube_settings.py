"""Real dotenv parsing and credential-boundary tests for notebook 06."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))

from cube_stack.natural_language import DEFAULT_MODEL
from cube_stack.settings import OpenAISettingsError, load_openai_settings


class OpenAISettingsTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.repo = Path(self.temporary.name)
        self.workshop = self.repo / "iceberg_workshop"
        self.workshop.mkdir()

    def test_missing_and_empty_files_do_not_prompt_or_mutate_environment(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": ""}):
            before = dict(os.environ)
            settings = load_openai_settings(self.workshop, environ={})
            self.assertEqual(settings.api_key, "")
            self.assertEqual(settings.api_key_status, "missing")
            self.assertEqual(settings.model, DEFAULT_MODEL)
            self.assertEqual(settings.env_files, ())
            (self.workshop / ".env").write_text(
                "OPENAI_API_KEY=\nOPENAI_MODEL=\n", encoding="utf-8")
            empty = load_openai_settings(self.workshop, environ={})
            self.assertEqual(empty.api_key, "")
            self.assertEqual(empty.model, DEFAULT_MODEL)
            self.assertEqual(dict(os.environ), before)

    def test_workshop_wins_over_root_and_environment_wins_per_setting(self):
        (self.repo / ".env").write_text(
            'OPENAI_API_KEY="root-fixture-key"\nOPENAI_MODEL=root-model\n', encoding="utf-8")
        (self.workshop / ".env").write_text(
            'OPENAI_API_KEY="workshop-fixture-key"\nOPENAI_MODEL=workshop-model\n', encoding="utf-8")
        settings = load_openai_settings(self.workshop, environ={})
        self.assertEqual(settings.api_key, "workshop-fixture-key")
        self.assertEqual(settings.model, "workshop-model")
        self.assertEqual(settings.api_key_source, "workshop/.env")
        overridden = load_openai_settings(self.workshop, environ={
            "OPENAI_API_KEY": "environment-fixture-key", "OPENAI_MODEL": "environment-model"})
        self.assertEqual(overridden.api_key, "environment-fixture-key")
        self.assertEqual(overridden.model, "environment-model")
        self.assertEqual(overridden.model_source, "environment")
        per_setting = load_openai_settings(self.workshop, environ={"OPENAI_MODEL": "env-model"})
        self.assertEqual(per_setting.api_key, "workshop-fixture-key")
        self.assertEqual(per_setting.model, "env-model")

    def test_windows_bom_quoted_values_and_unrelated_settings_are_not_exported(self):
        secret = "fixture-local-key-keep-private"
        target = self.workshop / ".env"
        target.write_text(
            f'OPENAI_API_KEY=" {secret} "\nOPENAI_MODEL=gpt-5.4-mini\n'
            'UNRELATED_SECRET=do-not-export\n', encoding="utf-8-sig")
        with patch.dict(os.environ, {}, clear=False):
            before = dict(os.environ)
            settings = load_openai_settings(self.workshop, environ={})
            self.assertEqual(settings.api_key, secret)
            self.assertEqual(dict(os.environ), before)
        public = json.dumps(settings.public_context())
        self.assertNotIn(secret, public)
        self.assertNotIn(secret, repr(settings))
        self.assertNotIn("do-not-export", public)
        self.assertNotIn("UNRELATED_SECRET", public)
        self.assertEqual(settings.public_context()["api_key_available"], True)
        self.assertEqual(settings.env_files, (target.resolve(),))

    def test_root_file_fallback_and_blank_environment_values(self):
        (self.repo / ".env").write_text(
            "OPENAI_API_KEY=root-fixture-key\nOPENAI_MODEL=root-model\n", encoding="utf-8")
        (self.workshop / ".env").write_text(
            "OPENAI_API_KEY=\nOPENAI_MODEL=\n", encoding="utf-8")
        settings = load_openai_settings(self.workshop, environ={
            "OPENAI_API_KEY": "  ", "OPENAI_MODEL": ""})
        self.assertEqual(settings.api_key, "root-fixture-key")
        self.assertEqual(settings.model, "root-model")
        self.assertEqual(settings.api_key_source, "repository/.env")

    def test_placeholder_keys_are_unavailable_and_not_in_repr_or_status(self):
        for placeholder in ("your_api_key_here", "sk-your-api-key", "sk-...", "sk-proj-…",
                            "REPLACE_ME", "<YOUR_OPENAI_API_KEY>", "xxxxxxxx"):
            with self.subTest(placeholder=placeholder):
                (self.workshop / ".env").write_text(
                    f'OPENAI_API_KEY="{placeholder}"\n', encoding="utf-8")
                settings = load_openai_settings(self.workshop, environ={})
                self.assertEqual(settings.api_key, "")
                self.assertEqual(settings.api_key_status, "placeholder")
                self.assertNotIn(placeholder, json.dumps(settings.public_context()))
                self.assertNotIn(placeholder, repr(settings))

    def test_rereading_picks_up_edits_without_kernel_restart(self):
        target = self.workshop / ".env"
        target.write_text("OPENAI_API_KEY=first-fixture-key\n", encoding="utf-8")
        first = load_openai_settings(self.workshop, environ={})
        target.write_text("OPENAI_API_KEY=second-fixture-key\n", encoding="utf-8")
        second = load_openai_settings(self.workshop, environ={})
        self.assertEqual(first.api_key, "first-fixture-key")
        self.assertEqual(second.api_key, "second-fixture-key")

    def test_variables_are_not_interpolated_or_copied_into_environment(self):
        (self.workshop / ".env").write_text(
            "UNRELATED=fixture-secret\nOPENAI_API_KEY=${UNRELATED}\n", encoding="utf-8")
        before = dict(os.environ)
        settings = load_openai_settings(self.workshop, environ={})
        self.assertEqual(settings.api_key, "")
        self.assertEqual(settings.api_key_status, "invalid")
        self.assertNotIn("fixture-secret", settings.api_key)
        self.assertEqual(dict(os.environ), before)

    def test_invalid_model_does_not_expose_value_in_error(self):
        secret = "sk-fixture-key-in-the-wrong-field"
        (self.workshop / ".env").write_text(
            f"OPENAI_MODEL={secret}\n", encoding="utf-8")
        with self.assertRaises(OpenAISettingsError) as caught:
            load_openai_settings(self.workshop, environ={})
        self.assertNotIn(secret, str(caught.exception))
        self.assertIn("OPENAI_MODEL", str(caught.exception))

    def test_placeholder_environment_does_not_fall_through_to_a_different_key(self):
        (self.workshop / ".env").write_text(
            "OPENAI_API_KEY=fixture-valid-file-key\n", encoding="utf-8")
        settings = load_openai_settings(self.workshop, environ={
            "OPENAI_API_KEY": "REPLACE_ME"})
        self.assertEqual(settings.api_key, "")
        self.assertEqual(settings.api_key_status, "placeholder")
        self.assertEqual(settings.api_key_source, "environment")

    def test_settings_never_prompt_or_call_the_model(self):
        from cube_stack import natural_language
        with patch("builtins.input", side_effect=AssertionError("Prompted")), \
                patch("getpass.getpass", side_effect=AssertionError("Prompted")), \
                patch.object(natural_language, "_openai_response",
                             side_effect=AssertionError("OpenAI called")):
            settings = load_openai_settings(self.workshop, environ={})
        self.assertFalse(settings.public_context()["api_key_available"])

    def test_wrong_model_values_and_non_file_env_are_actionable(self):
        for model in ("https://api.example.invalid", "two words", "${MODEL}"):
            with self.subTest(model=model), self.assertRaises(OpenAISettingsError):
                load_openai_settings(self.workshop, environ={"OPENAI_MODEL": model})
        (self.workshop / ".env").mkdir()
        with self.assertRaisesRegex(OpenAISettingsError, "regular file"):
            load_openai_settings(self.workshop, environ={})


if __name__ == "__main__":
    unittest.main()
