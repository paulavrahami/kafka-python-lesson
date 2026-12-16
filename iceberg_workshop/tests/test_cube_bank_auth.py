"""Credential and identity boundary tests, with no Docker or model calls."""
from __future__ import annotations
import json
import os
import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from cube_bank_lab.auth import DemoAuthIssuer, SessionConfig, verify_demo_token
from cube_bank_lab.natural_language import server_parameters

SECRET = "fixture-bank-signing-secret-only-in-parent"
PASSWORDS = {"manager_101": "fixture-password-101", "manager_202": "fixture-password-202"}


class BankAuthTests(unittest.TestCase):
    def issuer(self, restricted=True):
        return DemoAuthIssuer(cube_url="http://127.0.0.1:14090", secret=SECRET,
                              restricted=restricted, passwords=PASSWORDS)

    def test_registered_users_authenticate_and_get_distinct_fixed_claims(self):
        issuer = self.issuer()
        for user, branch, customer, rep in [("manager_101", "101", "C001", "R101"),
                                            ("manager_202", "202", "C002", "R202")]:
            self.assertTrue(issuer.authenticate(user, PASSWORDS[user]))
            config = issuer.session_for(user)
            claims = verify_demo_token(config.token, SECRET)
            self.assertEqual(claims["sub"], user)
            self.assertEqual(claims["groups"], ["branch_manager"])
            self.assertEqual((claims["branch_id"], claims["customer_id"], claims["representative_id"]),
                             (branch, customer, rep))
            self.assertGreater(claims["exp"], time.time())
            self.assertLessEqual(claims["exp"]-claims["iat"], 900)

    def test_failed_login_and_unregistered_or_missing_identity_cannot_get_session(self):
        issuer = self.issuer()
        for username, password in [("manager_101", "wrong"), ("admin", "fixture-password-101"), ("manager_101", "סיסמה שגויה"), (None, None)]:
            self.assertFalse(issuer.authenticate(username, password))
        for user in [None, "admin", "branch_202", "demo_all"]:
            with self.assertRaises(PermissionError):
                issuer.session_for(user)

    def test_open_mode_is_one_explicit_business_unrestricted_identity(self):
        issuer = self.issuer(False)
        config = issuer.session_for()
        claims = verify_demo_token(config.token, SECRET)
        self.assertEqual(claims["sub"], "demo_all")
        self.assertEqual(claims["groups"], ["demo_all"])
        self.assertNotIn("branch_id", claims)
        self.assertEqual(issuer.demo_credentials(), {})
        self.assertFalse(issuer.authenticate("manager_101", PASSWORDS["manager_101"]))
        with self.assertRaises(PermissionError):
            issuer.session_for("manager_101")

    def test_tokens_passwords_and_signing_secret_are_not_in_public_context_or_repr(self):
        issuer = self.issuer()
        config = issuer.session_for("manager_101")
        public = json.dumps(config.public_context()) + repr(config) + repr(issuer)
        for value in [SECRET, config.token, *PASSWORDS.values()]:
            self.assertNotIn(value, public)
        self.assertEqual(issuer.demo_credentials(), PASSWORDS)
        # Returned credential dictionaries are copies, not mutable issuer state.
        changed = issuer.demo_credentials()
        changed["manager_101"] = "changed"
        self.assertTrue(issuer.authenticate("manager_101", PASSWORDS["manager_101"]))

    def test_mcp_child_receives_only_session_token_not_issuer_or_openai_credentials(self):
        config = self.issuer().session_for("manager_101")
        with patch.dict(os.environ, {"OPENAI_API_KEY": "fixture-openai-key", "CUBEJS_API_SECRET": SECRET,
                                     "DATABASE_PASSWORD": "fixture-db-password", "AWS_SECRET_ACCESS_KEY": "fixture-aws"}):
            params = server_parameters(config)
        child = dict(params.env)
        self.assertEqual(child["BANK_CUBE_TOKEN"], config.token)
        self.assertEqual(child["BANK_CUBE_PRINCIPAL"], "manager_101")
        self.assertEqual(child["BANK_CUBE_BRANCH"], "101")
        self.assertEqual(child["PYTHON_DOTENV_DISABLED"], "1")
        for name in ("OPENAI_API_KEY", "CUBEJS_API_SECRET", "DATABASE_PASSWORD", "AWS_SECRET_ACCESS_KEY"):
            self.assertNotIn(name, child)
        self.assertNotIn(SECRET, json.dumps(child))
        self.assertNotIn(config.token, " ".join(params.args))

    def test_modified_expired_or_wrongly_signed_tokens_are_rejected(self):
        config = self.issuer().session_for("manager_101")
        with self.assertRaises(PermissionError):
            verify_demo_token(config.token, "wrong-signing-secret")
        head, body, signature = config.token.split(".")
        with self.assertRaises(PermissionError):
            verify_demo_token(head + "." + body + "x." + signature, SECRET)
        with patch("cube_bank_lab.auth.time.time", return_value=time.time()+1000):
            with self.assertRaises(PermissionError):
                verify_demo_token(config.token, SECRET)

    def test_unsafe_origins_and_short_signing_secret_fail_before_io(self):
        for url in ("https://example.com", "http://localhost:14090/private", "http://user:pw@localhost:14090"):
            with self.assertRaises(ValueError):
                DemoAuthIssuer(cube_url=url, secret=SECRET, restricted=True)
        with self.assertRaises(ValueError):
            DemoAuthIssuer(cube_url="http://localhost:14090", secret="short", restricted=True)


if __name__ == "__main__":
    unittest.main()
