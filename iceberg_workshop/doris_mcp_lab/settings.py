"""Load notebook 05c's OpenAI settings without changing the process environment.

Only the two explicit .env locations are read: the supplied workshop directory
and its repository parent. Empty values are ignored. For each setting, a
nonempty process variable wins over workshop/.env, then repository/.env.
The caller passes api_key directly to the local Gradio/OpenAI client. Loading
a file here does not export the key to the child process environment.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

from .natural_language import DEFAULT_MODEL

_SETTING_NAMES = ("OPENAI_API_KEY", "OPENAI_MODEL")
_PLACEHOLDER_WORDS = frozenset({
    "yourapikey", "youropenaiapikey", "youropenaikey", "yourkey", "apikeyhere",
    "yourapikeyhere", "yourkeyhere", "youropenaiapikeyhere", "replace", "replaceme", "changeme",
    "replacewithyourkey", "replacewithyourapikey",
    "pastekeyhere", "pasteyourkeyhere", "pasteyourapikeyhere", "insertkeyhere",
    "insertyourkeyhere", "insertyourapikeyhere", "apikey", "openaikey",
})


class OpenAISettingsError(ValueError):
    """A configuration error whose message never contains a credential value."""


@dataclass(frozen=True)
class OpenAISettings:
    api_key: str = field(repr=False)
    model: str
    env_files: tuple[Path, ...]
    api_key_status: str
    api_key_source: str | None
    model_source: str

    def public_context(self) -> dict:
        """Return only the fields that are safe to display in a notebook."""
        return {
            "api_key_available": bool(self.api_key),
            "api_key_status": self.api_key_status,
            "api_key_source": self.api_key_source,
            "model": self.model,
            "model_source": self.model_source,
            "env_files": [str(path) for path in self.env_files],
        }


def _is_placeholder(value: str) -> bool:
    lowered = value.casefold().strip()
    compact = re.sub(r"[\s_<>\-{}\[\]]", "", lowered)
    candidates = {compact}
    if compact.startswith("skproj"):
        candidates.add(compact[6:])
    if compact.startswith("sk"):
        candidates.add(compact[2:])
    return (
        bool(candidates & _PLACEHOLDER_WORDS)
        or lowered in {"...", "…", "sk-...", "sk-…", "sk-proj-...", "sk-proj-…"}
        or any(re.fullmatch(r"[x*]+", word) for word in candidates)
        or "your_api_key" in lowered
        or "your-api-key" in lowered
        or lowered.startswith("הכנס")
        or lowered.startswith("המפתח_")
    )


def _read_env(path: Path) -> dict[str, str | None]:
    try:
        from dotenv import dotenv_values
    except ImportError:
        raise OpenAISettingsError(
            "Install doris_mcp_lab/requirements.txt in the selected Python kernel."
        ) from None
    try:
        parsed = dotenv_values(path, encoding="utf-8-sig", interpolate=False)
    except (OSError, UnicodeError):
        raise OpenAISettingsError(
            "Could not read the selected .env file. Save it as UTF-8 and check file access."
        ) from None
    return {name: parsed.get(name) for name in _SETTING_NAMES}


def load_openai_settings(
    workshop_root: str | Path, *, environ: Mapping[str, str] | None = None,
) -> OpenAISettings:
    """Read configuration immediately; no prompt, network, caching or env write.

    Missing, empty or recognized placeholder keys produce api_key="" so the
    notebook can continue its MCP demo and explain how to enable the chat.
    This function does not validate a key against OpenAI; that happens on the
    user's first submitted question. `environ` permits isolated tests without
    changing the real kernel's environment.
    """
    workshop = Path(workshop_root).expanduser().resolve()
    if not workshop.is_dir():
        raise OpenAISettingsError("Pass the existing iceberg_workshop directory as WORKSHOP.")
    current_env = os.environ if environ is None else environ
    sources: list[tuple[str, Mapping[str, str | None]]] = [
        ("environment", {name: current_env.get(name) for name in _SETTING_NAMES})
    ]
    env_files: list[Path] = []
    for location, candidate in (
        ("workshop/.env", workshop / ".env"),
        ("repository/.env", workshop.parent / ".env"),
    ):
        if not candidate.exists():
            continue
        if not candidate.is_file():
            raise OpenAISettingsError("The configured .env location must be a regular file.")
        sources.append((location, _read_env(candidate)))
        env_files.append(candidate)

    def choose(name: str) -> tuple[str, str | None]:
        for source, values in sources:
            value = values.get(name)
            if isinstance(value, str) and value.strip():
                return value.strip(), source
        return "", None

    api_key, key_source = choose("OPENAI_API_KEY")
    key_status = "available" if api_key else "missing"
    if api_key and _is_placeholder(api_key):
        api_key, key_status = "", "placeholder"
    elif api_key and (any(char.isspace() for char in api_key) or "${" in api_key):
        api_key, key_status = "", "invalid"

    model, model_source = choose("OPENAI_MODEL")
    if not model:
        model, model_source = DEFAULT_MODEL, "default"
    if (not re.fullmatch(r"[A-Za-z0-9_.:-]{1,150}", model)
            or model.casefold().startswith("sk-")
            or (api_key and model == api_key)):
        raise OpenAISettingsError("OPENAI_MODEL must contain a model name, not a key or URL.")

    return OpenAISettings(
        api_key=api_key, model=model, env_files=tuple(env_files),
        api_key_status=key_status, api_key_source=key_source,
        model_source=model_source or "default",
    )
