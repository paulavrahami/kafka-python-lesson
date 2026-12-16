"""Local synthetic demo identities and short-lived, server-issued Cube tokens.

Passwords and the signing secret belong to the parent process. Neither browser
state, model prompts nor the MCP subprocess receives the issuer or its secret.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from dataclasses import dataclass, field
from typing import Mapping

from cube_stack.natural_language import _cube_origin

MANAGERS = {
    "manager_101": {"branch_id": "101", "customer_id": "C001", "representative_id": "R101"},
    "manager_202": {"branch_id": "202", "customer_id": "C002", "representative_id": "R202"},
}
TOKEN_LIFETIME = 900


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


@dataclass(frozen=True)
class SessionConfig:
    cube_url: str
    token: str = field(repr=False)
    principal: str
    restricted: bool
    branch_id: str | None = None
    expires_at: int | None = None

    def __post_init__(self):
        object.__setattr__(self, "cube_url", _cube_origin(self.cube_url))
        if not isinstance(self.token, str) or not self.token or any(c.isspace() for c in self.token):
            raise ValueError("A server-issued Cube session token is required.")
        if not isinstance(self.principal, str) or not self.principal:
            raise ValueError("A session principal is required.")
        if self.restricted and self.branch_id not in {"101", "202"}:
            raise ValueError("The restricted demo session needs a registered branch.")

    def public_context(self):
        return {"principal": self.principal, "restricted": self.restricted,
                "branch_id": self.branch_id, "cube_url": self.cube_url,
                "expires_at": self.expires_at}


class DemoAuthIssuer:
    """Issuer for two fixed demo users; never derive identity from a tool argument."""
    def __init__(self, *, cube_url, secret, restricted, passwords: Mapping[str, str] | None = None):
        self.cube_url = _cube_origin(cube_url)
        if not isinstance(secret, str) or len(secret) < 24:
            raise ValueError("Use a random Cube signing secret of at least 24 characters.")
        self._secret = secret
        self.restricted = bool(restricted)
        supplied = dict(passwords) if passwords is not None else {
            name: secrets.token_urlsafe(12) for name in MANAGERS}
        if (set(supplied) != set(MANAGERS)
                or any(not isinstance(p, str) or len(p) < 8 for p in supplied.values())):
            raise ValueError("Provide one demo password of at least eight characters for each registered manager.")
        self._passwords = supplied

    def __repr__(self):
        return f"DemoAuthIssuer(cube_url={self.cube_url!r}, restricted={self.restricted!r})"

    def authenticate(self, username, password):
        if not self.restricted or not isinstance(username, str) or not isinstance(password, str):
            return False
        expected = self._passwords.get(username)
        return bool(expected is not None and hmac.compare_digest(expected.encode("utf-8"), password.encode("utf-8")))

    def demo_credentials(self):
        """Explicit notebook-only display of generated synthetic LOCAL demo logins."""
        return dict(self._passwords) if self.restricted else {}

    def session_for(self, username=None):
        if self.restricted:
            if not isinstance(username, str) or username not in MANAGERS:
                raise PermissionError("Sign in with a registered demo manager account.")
            identity = MANAGERS[username]
            claims = {"sub": username, "groups": ["branch_manager"], **identity}
        else:
            if username not in {None, "demo_all"}:
                raise PermissionError("The open demo uses the demo_all technical identity.")
            username, identity = "demo_all", {}
            claims = {"sub": username, "groups": ["demo_all"]}
        now = int(time.time())
        claims.update(iat=now, exp=now + TOKEN_LIFETIME)
        header = _b64(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
        payload = _b64(json.dumps(claims, separators=(",", ":")).encode())
        signing = header + "." + payload
        signature = _b64(hmac.new(self._secret.encode(), signing.encode(), hashlib.sha256).digest())
        return SessionConfig(cube_url=self.cube_url, token=signing + "." + signature,
                             principal=username, restricted=self.restricted,
                             branch_id=identity.get("branch_id"), expires_at=claims["exp"])


def verify_demo_token(token, secret):
    """Verify a test token without logging it; also used by local HTTP fixtures."""
    try:
        head, body, signature = token.split(".")
        expected = _b64(hmac.new(secret.encode(), (head + "." + body).encode(), hashlib.sha256).digest())
        if not hmac.compare_digest(signature, expected):
            raise ValueError
        header = json.loads(base64.urlsafe_b64decode(head + "=" * (-len(head) % 4)))
        claims = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        if (header.get("alg") != "HS256" or not isinstance(claims, dict)
                or type(claims.get("exp")) is not int or claims["exp"] <= time.time()
                or not isinstance(claims.get("sub"), str)):
            raise ValueError
        return claims
    except (ValueError, TypeError, AttributeError, UnicodeError, KeyError):
        raise PermissionError("Invalid or expired Cube session token.") from None
