"""Configure notebook 03 locally. This program never contacts a cloud service."""

from __future__ import annotations

import argparse
import getpass
import io
import os
from pathlib import Path
import re
import stat
import sys
import tempfile
from dataclasses import dataclass
from typing import Callable, Mapping
from urllib.parse import urlsplit
import uuid
import warnings

from dotenv import dotenv_values, set_key
from dotenv.parser import parse_stream


FIELDS = (
    "CONFLUENT_CLOUD", "CONFLUENT_REGION", "CONFLUENT_ORG_ID", "CONFLUENT_ENV_ID",
    "KAFKA_CLUSTER_ID", "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
    "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET",
    "FLINK_API_KEY", "FLINK_API_SECRET", "FLINK_COMPUTE_POOL_ID",
    "FLINK_CATALOG", "FLINK_DATABASE", "TABLEFLOW_REST_URI",
    "TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET", "DEMO_TOPIC_PREFIX", "DEMO_RUN_ID",
)
SECRET_FIELDS = frozenset({
    "KAFKA_API_KEY", "KAFKA_API_SECRET", "SCHEMA_REGISTRY_API_KEY",
    "SCHEMA_REGISTRY_API_SECRET", "FLINK_API_KEY", "FLINK_API_SECRET",
    "TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET",
})
TABLEFLOW_FIELDS = frozenset({"TABLEFLOW_REST_URI", "TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET"})
OPTIONAL_FIELDS = frozenset({"DEMO_TOPIC_PREFIX", "DEMO_RUN_ID"})
DEFAULT_FIELDS = frozenset({"CONFLUENT_CLOUD", "CONFLUENT_REGION", "DEMO_TOPIC_PREFIX"})
REQUIRED_INITIAL = tuple(k for k in FIELDS if k not in TABLEFLOW_FIELDS | OPTIONAL_FIELDS)
TARGET_NAME = ".env.confluent"
TEMPLATE_NAME = ".env.confluent.example"
REGION_PATTERNS = {
    "aws": r"[a-z]{2,5}(?:-[a-z]+)+-\d+",
    "gcp": r"[a-z]+(?:-[a-z]+)+\d+",
}


@dataclass(frozen=True)
class Validation:
    missing: tuple[str, ...]
    malformed: dict[str, str]
    deferred: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return not self.missing and not self.malformed


class ProfileError(ValueError):
    """Messages contain only fixed text and setting names, never setting values."""


def is_configured(value: str) -> bool:
    return bool(value.strip()) and not any(
        marker in value.lower() for marker in ("replace_me", "replace_with_", "your_")
    )


def _parse(text: str) -> dict[str, str]:
    # Interpolation would corrupt an opaque secret containing ${...}.
    return {k: v or "" for k, v in dotenv_values(stream=io.StringIO(text), interpolate=False).items()}


def read_profile(path: Path) -> dict[str, str]:
    """Read only allowlisted nonsecret fields; an empty assignment is explicit."""
    try:
        text = Path(path).expanduser().read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise ProfileError("Cannot read the profile as a local UTF-8 file.") from None
    if any(binding.error for binding in parse_stream(io.StringIO(text))):
        raise ProfileError("Profile dotenv syntax is invalid; no values were loaded.")
    supplied = _parse(text)
    secret_names = sorted(set(supplied) & SECRET_FIELDS)
    if secret_names:
        raise ProfileError("Profile must not contain credential fields: " + ", ".join(secret_names))
    unknown_names = sorted(set(supplied) - set(FIELDS))
    if unknown_names:
        raise ProfileError("Unknown profile fields: " + ", ".join(unknown_names))
    malformed = validate_values(supplied).malformed
    if malformed:
        raise ProfileError("Invalid profile fields: " + ", ".join(sorted(malformed)))
    return supplied


def _target(base_dir: Path) -> Path:
    target = Path(base_dir) / TARGET_NAME
    if target.is_symlink():
        raise ValueError("Refusing a symbolic-link .env.confluent target.")
    if target.exists() and not target.is_file():
        raise ValueError("The .env.confluent target is not a regular file.")
    return target


def read_settings(base_dir: Path) -> tuple[dict[str, str], dict[str, str], bytes | None, str]:
    """Read beside the script; process environment values are deliberately ignored.

    Existing values, even empty values, take precedence. Only the three documented
    defaults may be suggested from the example file. No example credentials are used.
    """
    base_dir = Path(base_dir)
    target = _target(base_dir)
    template = base_dir / TEMPLATE_NAME
    template_text = template.read_text(encoding="utf-8-sig") if template.is_file() else ""
    original = target.read_bytes() if target.exists() else None
    current = _parse(original.decode("utf-8-sig")) if original is not None else {}
    defaults = _parse(template_text)
    values, sources = {}, {}
    for key in FIELDS:
        if key in current:
            values[key], sources[key] = current[key], "file"
        elif key in DEFAULT_FIELDS and is_configured(defaults.get(key, "")):
            values[key], sources[key] = defaults[key], "template"
        else:
            values[key], sources[key] = "", "missing"
    return values, sources, original, (original.decode("utf-8-sig") if original is not None else template_text)


def _public_https(value: str):
    try:
        parsed = urlsplit(value)
        if (parsed.scheme != "https" or not parsed.hostname
                or not parsed.hostname.lower().endswith(".confluent.cloud")
                or parsed.username is not None or parsed.password is not None
                or parsed.query or parsed.fragment or parsed.port not in (None, 443)):
            return None
        return parsed
    except ValueError:
        return None


def validate_values(values: Mapping[str, str], require_tableflow: bool = False) -> Validation:
    """Validate local shapes and consistency, not credentials or cloud availability."""
    configured = {key: str(values.get(key, "")) for key in FIELDS}
    needed = set(REQUIRED_INITIAL) | (TABLEFLOW_FIELDS if require_tableflow else set())
    missing = tuple(key for key in FIELDS if key in needed and not is_configured(configured[key]))
    deferred = tuple(key for key in FIELDS if key in TABLEFLOW_FIELDS
                     and not require_tableflow and not is_configured(configured[key]))
    malformed: dict[str, str] = {}
    for key, value in configured.items():
        if not is_configured(value):
            continue
        if any(ord(character) < 32 or ord(character) == 127 for character in value):
            malformed[key] = "CONTROL_CHARACTER"
            continue
        if key in SECRET_FIELDS:
            continue  # Treat credentials as opaque; never invent an API-key pattern.
        if value != value.strip() or any(character.isspace() for character in value) and key not in {"FLINK_CATALOG", "FLINK_DATABASE"}:
            malformed[key] = "WHITESPACE"
            continue
        if key == "CONFLUENT_CLOUD" and value not in REGION_PATTERNS:
            malformed[key] = "EXPECTED_AWS_OR_GCP"
        elif key == "CONFLUENT_REGION":
            provider = configured["CONFLUENT_CLOUD"]
            patterns = [REGION_PATTERNS[provider]] if provider in REGION_PATTERNS else REGION_PATTERNS.values()
            if not any(re.fullmatch(pattern, value) for pattern in patterns):
                malformed[key] = "REGION_SHAPE"
        elif key == "CONFLUENT_ORG_ID":
            try:
                if str(uuid.UUID(value)) != value.lower():
                    raise ValueError()
            except ValueError:
                malformed[key] = "ORGANIZATION_UUID"
        elif key in {"CONFLUENT_ENV_ID", "KAFKA_CLUSTER_ID", "FLINK_COMPUTE_POOL_ID"}:
            prefix = {"CONFLUENT_ENV_ID": "env", "KAFKA_CLUSTER_ID": "lkc", "FLINK_COMPUTE_POOL_ID": "lfcp"}[key]
            if not re.fullmatch(prefix + r"-[A-Za-z0-9]+", value):
                malformed[key] = "RESOURCE_ID_SHAPE"
        elif key == "KAFKA_BOOTSTRAP_SERVERS":
            for endpoint in value.split(","):
                try:
                    parsed = urlsplit("//" + endpoint)
                    valid = (parsed.hostname and parsed.hostname.lower().endswith(".confluent.cloud")
                             and parsed.port is not None and 1 <= parsed.port <= 65535
                             and parsed.username is None and parsed.password is None
                             and not parsed.path and not parsed.query and not parsed.fragment)
                except ValueError:
                    valid = False
                if not valid:
                    malformed[key] = "BOOTSTRAP_HOST_PORT"
                    break
        elif key == "SCHEMA_REGISTRY_URL":
            parsed = _public_https(value)
            if parsed is None or parsed.path not in ("", "/"):
                malformed[key] = "SCHEMA_REGISTRY_HTTPS_ENDPOINT"
        elif key == "TABLEFLOW_REST_URI":
            parsed = _public_https(value)
            path_match = re.fullmatch(
                r"/iceberg/catalog/organizations/([^/]+)/environments/(env-[A-Za-z0-9]+)/?",
                parsed.path if parsed else "",
            )
            host_match = re.fullmatch(
                r"tableflow\.([a-z0-9-]+)\.(aws|gcp)\.confluent\.cloud",
                parsed.hostname if parsed else "",
            )
            if (parsed is None or path_match is None or host_match is None
                    or not re.fullmatch(REGION_PATTERNS[host_match[2]], host_match[1])):
                malformed[key] = "TABLEFLOW_HTTPS_CATALOG_ENDPOINT"
            else:
                if is_configured(configured["CONFLUENT_ORG_ID"]) and path_match[1] != configured["CONFLUENT_ORG_ID"]:
                    malformed[key] = "ORGANIZATION_MISMATCH"
                if is_configured(configured["CONFLUENT_ENV_ID"]) and path_match[2] != configured["CONFLUENT_ENV_ID"]:
                    malformed[key] = "ENVIRONMENT_MISMATCH"
                if is_configured(configured["CONFLUENT_CLOUD"]) and host_match[2] != configured["CONFLUENT_CLOUD"]:
                    malformed[key] = "PROVIDER_MISMATCH"
                if is_configured(configured["CONFLUENT_REGION"]) and host_match[1] != configured["CONFLUENT_REGION"]:
                    malformed[key] = "REGION_MISMATCH"
        elif key == "DEMO_TOPIC_PREFIX" and not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", value):
            malformed[key] = "TOPIC_PREFIX_SHAPE"
        elif key == "DEMO_RUN_ID" and not re.fullmatch(r"[A-Za-z0-9_]{1,40}", value):
            malformed[key] = "RUN_ID_SHAPE"
    return Validation(missing, malformed, deferred)


def _report(values, sources, result: Validation, emit: Callable[[str], None]) -> None:
    for key in FIELDS:
        status = ("INVALID:" + result.malformed[key] if key in result.malformed else "MISSING" if key in result.missing
                  else "DEFERRED" if key in result.deferred else "SET" if is_configured(values.get(key, "")) else "OPTIONAL")
        emit(f"{key}: {status} (source: {sources.get(key, 'missing')})")


def write_settings(base_dir: Path, values: Mapping[str, str], *, original_bytes: bytes | None) -> None:
    """Atomically replace the file, retaining unknown settings/comments; no backup."""
    base_dir = Path(base_dir)
    target = _target(base_dir)
    current = target.read_bytes() if target.exists() else None
    if current != original_bytes:
        raise RuntimeError("Configuration changed while the wizard was open; nothing was overwritten.")
    template = base_dir / TEMPLATE_NAME
    base_text = current.decode("utf-8-sig") if current is not None else (
        template.read_text(encoding="utf-8-sig") if template.is_file() else ""
    )
    descriptor, temporary_name = tempfile.mkstemp(prefix=".env.confluent.", suffix=".tmp", dir=base_dir)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as stream:
            stream.write(base_text)
        for key in FIELDS:
            value = str(values.get(key, ""))
            if "\x00" in value or "\n" in value or "\r" in value:
                raise ValueError(f"{key}: multiline/control values cannot be saved.")
            # Pinned python-dotenv 1.2.4 escapes backslashes and single quotes.
            # Pass the raw value; pre-escaping would change opaque credentials.
            set_key(temporary, key, value, quote_mode="always", encoding="utf-8")
        os.chmod(temporary, stat.S_IRUSR | stat.S_IWUSR)
        with temporary.open("r+b") as stream:
            os.fsync(stream.fileno())
        target = _target(base_dir)
        if (target.read_bytes() if target.exists() else None) != original_bytes:
            raise RuntimeError("Configuration changed while the wizard was open; nothing was overwritten.")
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def run_setup(base_dir: Path, *, ask=None, ask_secret=None, emit=print,
              interactive=None, require_tableflow: bool = False, profile: Path | None = None) -> int:
    if interactive is None:
        interactive = sys.stdin.isatty() and sys.stderr.isatty()
    if not interactive:
        emit("Interactive setup requires a terminal with hidden secret input. Use --check for local validation.")
        return 2
    ask = input if ask is None else ask
    ask_secret = getpass.getpass if ask_secret is None else ask_secret
    try:
        values, sources, original, _ = read_settings(base_dir)
        supplied = read_profile(profile) if profile is not None else {}
        if profile is not None:
            values.update(supplied)
            sources.update({key: "profile" for key in supplied})
            merged_check = validate_values(values, require_tableflow)
            if set(merged_check.malformed) - SECRET_FIELDS:
                emit("Invalid nonsecret profile/file settings; no credentials were requested or file changed.")
                _report(values, sources, merged_check, emit)
                return 2
            emit("Loaded nonsecret profile fields: " + ", ".join(key for key in FIELDS if key in supplied))
        emit("Local setup only: no cloud requests or resource creation. Enter keeps an existing value; !clear removes one.")
        emit("CONFLUENT_CLOUD accepts aws or gcp. Keep the region shown on your existing Kafka cluster.")
        emit("Use display names for FLINK_CATALOG / FLINK_DATABASE. Secret input is hidden.")
        for key in FIELDS:
            if key in SECRET_FIELDS or key in supplied:
                continue
            current = values[key] if is_configured(values[key]) else ""
            if key == "TABLEFLOW_REST_URI" and not current:
                prerequisite = ("CONFLUENT_CLOUD", "CONFLUENT_REGION", "CONFLUENT_ORG_ID", "CONFLUENT_ENV_ID")
                check = validate_values(values)
                if all(is_configured(values[k]) and k not in check.malformed for k in prerequisite):
                    current = (f"https://tableflow.{values['CONFLUENT_REGION']}.{values['CONFLUENT_CLOUD']}.confluent.cloud"
                               f"/iceberg/catalog/organizations/{values['CONFLUENT_ORG_ID']}"
                               f"/environments/{values['CONFLUENT_ENV_ID']}")
                    sources[key] = "derived"
            response = ask(f"{key}" + (f" [{current}]" if current else " [not set]") + ": ")
            values[key] = "" if response == "!clear" else response.strip() if response else current
            if response:
                sources[key] = "input"
        if profile is not None:
            merged_check = validate_values(values, require_tableflow)
            if set(merged_check.malformed) - SECRET_FIELDS:
                emit("Invalid nonsecret settings; no credentials were requested or file changed.")
                _report(values, sources, merged_check, emit)
                return 2
        for key in FIELDS:
            if key not in SECRET_FIELDS:
                continue
            current = values[key] if is_configured(values[key]) else ""
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                response = ask_secret(f"{key} [{'set; Enter keeps' if current else 'not set; Enter skips'}]: ")
            values[key] = "" if response == "!clear" else response if response else current
            if response:
                sources[key] = "input"
        result = validate_values(values, require_tableflow)
        if result.malformed:
            emit("Invalid field shapes; the existing file was not changed.")
            _report(values, sources, result, emit)
            return 2
        write_settings(base_dir, values, original_bytes=original)
        emit("Saved .env.confluent beside this script. No cloud connection was tested.")
        _report(values, {key: "file" for key in FIELDS}, result, emit)
        return 0 if result.ok else 1
    except (KeyboardInterrupt, EOFError):
        emit("Cancelled; no configuration was saved.")
        return 130
    except getpass.GetPassWarning:
        emit("Hidden secret input is unavailable; no configuration was saved.")
        return 2
    except ProfileError as exc:
        emit(str(exc))
        return 2


def main(argv=None, *, base_dir: Path | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Validate saved file values only; ignores process environment; no prompts or network")
    parser.add_argument("--require-tableflow", action="store_true", help="Require Tableflow URI and credentials as well as initial fields")
    parser.add_argument("--profile", type=Path, help="Import a local dotenv profile containing known nonsecret fields only; interactive setup only")
    args = parser.parse_args(argv)
    if args.check and args.profile is not None:
        print("--profile cannot be combined with --check; --check validates the saved file only.", file=sys.stderr)
        return 2
    directory = Path(base_dir) if base_dir is not None else Path(__file__).resolve().parent
    try:
        if not args.check:
            return run_setup(directory, require_tableflow=args.require_tableflow, profile=args.profile)
        _, _, original, _ = read_settings(directory)
        saved = _parse(original.decode("utf-8-sig")) if original is not None else {}
        values = {key: saved.get(key, "") for key in FIELDS}
        sources = {key: "file" if key in saved else "missing" for key in FIELDS}
        result = validate_values(values, args.require_tableflow)
        print("Saved-file check only; process environment is ignored. No cloud connection was tested.")
        _report(values, sources, result, print)
        return 0 if result.ok else 1
    except (OSError, UnicodeError, ValueError, RuntimeError) as exc:
        # Do not stringify arbitrary parser/IO errors: they may include file content.
        print(f"Local setup failed ({type(exc).__name__}); check the file path, permissions and field formats.", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
