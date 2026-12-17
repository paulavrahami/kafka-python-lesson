"""The Java compatibility gate must remain strict while admitting tested majors.

Java execution itself is checked by the live/Windows compatibility CI jobs.
These tests cover malformed and mixed toolchains and retained Docker gates.
"""
import json
import subprocess
from types import SimpleNamespace

import pytest

from ontop_bank_poc import notebook


@pytest.fixture
def lab(monkeypatch):
    # Test the prerequisite boundary without creating a source namespace.
    instance = object.__new__(notebook.NotebookLab)
    instance.live = True
    instance._closed = instance._cleanup_started = False
    instance._experiment = SimpleNamespace(redact=lambda value: value, report={})
    instance._save = lambda: None
    instance._public = lambda value: value
    monkeypatch.setattr(notebook.shutil, "which", lambda name: "/test-jdk/bin/" + name)
    return instance


def install_probes(monkeypatch, java, javac, *, docker_error=False):
    calls = []

    def run(args, **kwargs):
        calls.append(args)
        assert kwargs["timeout"] <= 30
        assert kwargs["capture_output"]
        assert kwargs["stdin"] == subprocess.DEVNULL
        if args == ["java", "-version"]:
            return subprocess.CompletedProcess(args, 0, "", java)
        if args == ["javac", "-version"]:
            return subprocess.CompletedProcess(args, 0, javac, "")
        if args == ["docker", "compose", "version", "--short"]:
            return subprocess.CompletedProcess(args, 0, "2.39.1\n", "")
        if args[:2] == ["docker", "info"]:
            if docker_error:
                raise subprocess.TimeoutExpired(args, 30)
            body = {"server_version": "28.0.0", "os": "linux",
                    "architecture": "amd64", "memory_bytes": 16_000_000_000, "cpus": 4}
            return subprocess.CompletedProcess(args, 0, json.dumps(body), "")
        raise AssertionError("Unexpected prerequisite subprocess: " + repr(args))

    monkeypatch.setattr(notebook.subprocess, "run", run)
    return calls


@pytest.mark.parametrize("java,javac,major", [
    ('openjdk version "21.0.13.1" 2026-11-17\nOpenJDK Runtime Environment', "javac 21.0.13.1", 21),
    ('java version "25.0.1" 2025-10-21 LTS\nJava(TM) SE Runtime Environment', "javac 25.0.1", 25),
    ('WARNING: a diagnostic before the version\nopenjdk version "25.0.1" 2025-10-21\n', "javac 25.0.1", 25),
])
def test_supported_matching_toolchains(lab, monkeypatch, java, javac, major):
    calls = install_probes(monkeypatch, java, javac)
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_READY"
    assert result["errors"] == []
    assert result["host_jdk"]["observed_majors"] == {"java": major, "javac": major}
    assert result["checks"]["java"]["output"] == java.strip()
    assert any(args[:2] == ["docker", "info"] for args in calls)


@pytest.mark.parametrize("java_major,javac_major", [(21, 25), (25, 21)])
def test_mixed_supported_majors_are_rejected(lab, monkeypatch, java_major, javac_major):
    install_probes(monkeypatch, f'java version "{java_major}.0.1"', f"javac {javac_major}.0.1")
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_FAILED"
    assert any("same host JDK major" in error for error in result["errors"])


@pytest.mark.parametrize("major", [11, 17, 22, 26])
def test_other_majors_do_not_silently_pass(lab, monkeypatch, major):
    install_probes(monkeypatch, f'openjdk version "{major}.0.1"', f"javac {major}.0.1")
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_FAILED"
    assert sum("Use host JDK 21 or 25" in error for error in result["errors"]) == 2


@pytest.mark.parametrize("java,javac", [
    ("Unexpected vendor banner only", "javac 25.0.1"),
    ('java version "25.0.1"', "Unexpected compiler banner only"),
])
def test_unparseable_version_is_not_accepted(lab, monkeypatch, java, javac):
    install_probes(monkeypatch, java, javac)
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_FAILED"
    assert any("Use host JDK 21 or 25" in error for error in result["errors"])


def test_missing_compiler_is_still_rejected(lab, monkeypatch):
    calls = install_probes(monkeypatch, 'java version "25.0.1"', "unused")
    monkeypatch.setattr(notebook.shutil, "which",
                        lambda name: None if name == "javac" else "/test/" + name)
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_FAILED"
    assert any("javac is missing" in error for error in result["errors"])
    assert ["javac", "-version"] not in calls


def test_java25_does_not_bypass_docker_failure(lab, monkeypatch):
    install_probes(monkeypatch, 'java version "25.0.1"', "javac 25.0.1", docker_error=True)
    result = lab.prerequisites()
    assert result["status"] == "PREREQUISITES_FAILED"
    assert result["host_jdk"]["observed_majors"] == {"java": 25, "javac": 25}
    assert result["checks"]["docker_engine"]["status"] == "FAILED"


def test_offline_never_launches_java_or_docker(lab, monkeypatch):
    lab.live = False
    calls = install_probes(monkeypatch, "must not execute", "must not execute")
    result = lab.prerequisites()
    assert result["status"] == "OFFLINE_NOT_CHECKED"
    assert result["host_jdk"]["observed_majors"] == {}
    assert calls == []


def test_closed_lab_cannot_probe_tools(lab, monkeypatch):
    lab._closed = True
    calls = install_probes(monkeypatch, "must not execute", "must not execute")
    with pytest.raises(RuntimeError, match="Cleanup has started"):
        lab.prerequisites()
    assert calls == []
