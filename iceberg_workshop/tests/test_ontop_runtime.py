"""Docker absence diagnostics must not prevent a fresh Ontop endpoint startup.

The Docker process, port reservation, and SPARQL response are controlled here;
the real service integration is exercised separately by the live CI jobs.
"""
import json
import subprocess

import pytest

from ontop_bank_poc import runtime


NAME = "ontop-20261217_101849_3ff644-external-explicit-metadata-doris-types"
CONTAINER_ID = "a" * 64
LOWERCASE_MISSING = f"error: no such object: {NAME}\n"


@pytest.fixture
def endpoint(tmp_path, monkeypatch):
    def unexpected(*args, **kwargs):
        raise AssertionError("An unconfigured subprocess or socket was requested")

    monkeypatch.setattr(runtime.subprocess, "run", unexpected)
    monkeypatch.setattr(runtime.socket, "socket", unexpected)
    config = tmp_path / "private-config"
    config.mkdir()
    for name in ("mapping.obda", "ontology.ttl", "connection.properties"):
        (config / name).write_text("fixture", encoding="utf-8")
    jdbc = tmp_path / "jdbc"
    jdbc.mkdir()
    (jdbc / "fixture.jar").write_bytes(b"fixture")
    return runtime.OntopEndpoint(
        image="ontop/ontop:5.5.0", network="fixture_default", config_dir=config,
        jdbc_dir=jdbc, name=NAME, evidence_dir=tmp_path / "evidence",
        redact=lambda value: value.replace("test-secret", "[REDACTED]"),
    )


def docker_responses(monkeypatch, responder):
    calls = []

    def run(args, **kwargs):
        assert args[0] == "docker"
        calls.append(args[1:])
        code, stdout, stderr = responder(args[1:])
        return subprocess.CompletedProcess(args, code, stdout, stderr)

    monkeypatch.setattr(runtime.subprocess, "run", run)
    return calls


def inspected(endpoint, *, owner=None, container_id=CONTAINER_ID):
    return json.dumps({
        "id": container_id, "image_id": "sha256:" + "b" * 64,
        "state": {"Status": "running", "ExitCode": 0},
        "labels": {runtime.OWNER_LABEL: endpoint.owner if owner is None else owner},
    })


@pytest.mark.parametrize("stdout,stderr", [
    ("", LOWERCASE_MISSING),
    ("", f"Error: No such object: {NAME}\n"),
    ("", f"Error response from daemon: No such container: {NAME}\n"),
    ("", f"ERROR: NO SUCH CONTAINER: {NAME}\n"),
    ("", f"Error: nO sUcH ObJeCt: {NAME}\n"),
    (LOWERCASE_MISSING, ""),
], ids=["user-exact-stderr", "titlecase-object", "titlecase-container",
        "uppercase-container", "mixedcase-object", "stdout-fallback"])
def test_missing_container_is_an_absent_preflight(endpoint, monkeypatch, stdout, stderr):
    calls = docker_responses(monkeypatch, lambda args: (1, stdout, stderr))
    assert endpoint._inspect() is None
    assert len(calls) == 1 and calls[0][0] == "inspect"


@pytest.mark.parametrize("message", [
    "request returned 500 Internal Server Error for API route test-secret",
    "permission denied while trying to connect to Docker socket test-secret",
    "Cannot connect to the Docker daemon at test-secret. Is the daemon running?",
], ids=["api-500", "permission-denied", "daemon-unavailable"])
def test_real_engine_failure_is_reported_and_redacted(endpoint, monkeypatch, message):
    docker_responses(monkeypatch, lambda args: (1, "", message))
    with pytest.raises(runtime.OntopRuntimeError, match="Could not inspect") as error:
        endpoint._inspect()
    assert "test-secret" not in str(error.value)
    assert "[REDACTED]" in str(error.value)


def test_existing_container_still_prevents_creation(endpoint, monkeypatch):
    monkeypatch.setattr(runtime.shutil, "which", lambda command: "docker")
    calls = docker_responses(monkeypatch, lambda args: (0, inspected(endpoint), ""))
    with pytest.raises(runtime.OntopRuntimeError, match="already exists"):
        endpoint.start()
    assert [call[0] for call in calls] == ["inspect"]


def test_exact_windows_diagnostic_allows_create_and_start(endpoint, monkeypatch):
    monkeypatch.setattr(runtime.shutil, "which", lambda command: "docker")

    class ReservedPort:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def bind(self, address):
            assert address == ("127.0.0.1", 0)

        def getsockname(self):
            return ("127.0.0.1", 38123)

    monkeypatch.setattr(runtime.socket, "socket", lambda *args: ReservedPort())
    created = False

    def respond(args):
        nonlocal created
        if args[0] == "inspect":
            return ((0, inspected(endpoint), "") if created
                    else (1, "", LOWERCASE_MISSING))
        if args[0] == "create":
            created = True
            return (0, CONTAINER_ID + "\n", "")
        if args[0] == "start":
            assert args[1] == CONTAINER_ID
            return (0, CONTAINER_ID + "\n", "")
        if args[0] == "logs":
            return (0, "fixture endpoint started\n", "")
        raise AssertionError("Unexpected Docker operation: " + repr(args))

    calls = docker_responses(monkeypatch, respond)

    def ask(query, *, timeout):
        assert query == "ASK {}" and timeout > 0
        return {"boolean": False}  # A valid false ASK still proves readiness.

    monkeypatch.setattr(endpoint, "_query", ask)
    assert endpoint.start() is endpoint
    assert [call[0] for call in calls[:3]] == ["inspect", "create", "start"]
    assert endpoint.sparql_url == "http://127.0.0.1:38123/sparql"
    saved = json.loads((endpoint.evidence_dir / f"{NAME}.endpoint.json").read_text())
    assert saved["container_id"] == CONTAINER_ID


def test_cleanup_of_already_absent_container_is_idempotent(endpoint, monkeypatch):
    endpoint._attempted = True
    endpoint.container_id = CONTAINER_ID
    calls = docker_responses(monkeypatch, lambda args: (1, "", LOWERCASE_MISSING))
    endpoint.stop()
    endpoint.stop()
    assert [call[0] for call in calls] == ["inspect"]


@pytest.mark.parametrize("owner,container_id,message", [
    ("another-run", CONTAINER_ID, "different owner"),
    (None, "c" * 64, "was replaced"),
], ids=["different-owner", "replacement-container"])
def test_cleanup_never_removes_an_unowned_or_replaced_container(
        endpoint, monkeypatch, owner, container_id, message):
    endpoint._attempted = True
    endpoint.container_id = CONTAINER_ID
    calls = docker_responses(monkeypatch, lambda args: (
        0, inspected(endpoint, owner=owner, container_id=container_id), ""))
    with pytest.raises(runtime.OntopRuntimeError, match=message):
        endpoint.stop()
    assert [call[0] for call in calls] == ["inspect"]
