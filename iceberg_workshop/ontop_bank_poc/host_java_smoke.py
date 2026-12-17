"""Exercise host Java against verified, already local Ontop 5.5.0 libraries.

This CI helper needs no Docker, downloads, database, or OpenAI request. It
compiles the production adapter and real Guice smoke, then checks that Java's
source launcher reaches JdbcMetadata's argument gate. That last check does not
claim a successful JDBC connection or an end-to-end notebook run.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from . import build_adapter
from .build_adapter import (
    ARTIFACT, JAVA_RELEASE, SMOKE_SOURCE, SOURCE, VERSION,
    _run, _sha256, _write_jar,
)
from .download_jdbc import ARTIFACT as JDBC_ARTIFACT, VERSION as JDBC_VERSION


def _read_manifest(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"Expected a JSON object: {path.name}")
    return value


def _require_hash(path: Path, expected: str) -> str:
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError(f"Missing or invalid SHA-256 for {path.name}")
    actual = _sha256(path)
    if actual != expected:
        raise ValueError(f"SHA-256 mismatch for {path.name}")
    return actual


def _verified_inputs(libraries: Path, adapter_report: Path, jdbc_dir: Path) -> dict:
    baseline = _read_manifest(adapter_report)
    if (baseline.get("status") != "BUILT_AND_GUICE_VERIFIED"
            or baseline.get("ontop_version") != VERSION
            or baseline.get("java_release") != JAVA_RELEASE
            or baseline.get("class_file_major_version") != 55
            or baseline.get("source") != SOURCE.name
            or baseline.get("guice_smoke_check") != "PASSED_NO_DATABASE_CONNECTION"):
        raise ValueError("Expected a verified Ontop 5.5.0 adapter build report")
    _require_hash(SOURCE, baseline.get("source_sha256"))
    _require_hash(Path(build_adapter.__file__), baseline.get("builder_sha256"))
    entries = baseline.get("classpath")
    if not isinstance(entries, list) or not entries:
        raise ValueError("The adapter report has no library manifest")
    expected_names = set()
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("Invalid library manifest entry")
        name = entry.get("name")
        if (not isinstance(name, str) or not name.endswith(".jar")
                or "/" in name or "\\" in name or ":" in name
                or name in expected_names):
            raise ValueError("Invalid or repeated library filename")
        expected_names.add(name)
        _require_hash(libraries / name, entry.get("sha256"))
    if {path.name for path in libraries.glob("*.jar")} != expected_names:
        raise ValueError("Library directory differs from the adapter report classpath")
    if not any(name.startswith("ontop-") and VERSION in name for name in expected_names):
        raise ValueError("The classpath contains no Ontop 5.5.0 libraries")

    jdbc_manifest_path = jdbc_dir / "jdbc_download.json"
    jdbc_manifest = _read_manifest(jdbc_manifest_path)
    jdbc = jdbc_dir / JDBC_ARTIFACT.rsplit("/", 1)[-1]
    if (jdbc_manifest.get("version") != JDBC_VERSION
            or jdbc_manifest.get("artifact") != jdbc.name
            or jdbc_manifest.get("sha1_sidecar_verified") is not True):
        raise ValueError("Expected the verified pinned Connector/J download manifest")
    jdbc_sha256 = _require_hash(jdbc, jdbc_manifest.get("sha256"))
    if jdbc.stat().st_size != jdbc_manifest.get("bytes"):
        raise ValueError("Connector/J size differs from its download manifest")
    return {
        "adapter_report_sha256": _sha256(adapter_report),
        "ontop_version": VERSION,
        "ontop_image_id": baseline.get("ontop_image_id"),
        "ontop_image_repo_digests": baseline.get("ontop_image_repo_digests", []),
        "classpath_count": len(entries),
        "classpath_hashes_verified": True,
        "jdbc_manifest_sha256": _sha256(jdbc_manifest_path),
        "jdbc_artifact": jdbc.name,
        "jdbc_sha256": jdbc_sha256,
        "jdbc_path": str(jdbc),
    }


def _java_tool(name: str, expected_major: int) -> dict:
    found = shutil.which(name)
    if found is None:
        raise RuntimeError(f"Required executable is missing: {name}")
    executable = Path(found).resolve(strict=True)
    version = _run([str(executable), "-version"], timeout=15)
    pattern = r'(?:^|\n)javac\s+(\d+)' if name == "javac" else r'\bversion\s+"(\d+)'
    match = re.search(pattern, version)
    if match is None:
        raise RuntimeError(f"Could not parse {name} version: {version}")
    major = int(match.group(1))
    if major != expected_major:
        raise RuntimeError(f"Expected {name} {expected_major}; observed {version}")
    return {"path": str(executable), "version": version, "major": major,
            "executable_sha256": _sha256(executable)}


def _exercise(libraries: Path, adapter_report: Path, jdbc_dir: Path,
              expected_major: int, report: dict) -> None:
    report["phase"] = "input_verification"
    report["inputs"] = _verified_inputs(libraries, adapter_report, jdbc_dir)
    report["checks"]["input_verification"] = "PASSED"
    report["phase"] = "java_toolchain"
    report["java"] = _java_tool("java", expected_major)
    report["javac"] = _java_tool("javac", expected_major)
    if report["java"]["major"] != report["javac"]["major"]:
        raise RuntimeError("java and javac major versions differ")
    report["checks"]["java_toolchain"] = "PASSED"
    java = report["java"]["path"]
    javac = report["javac"]["path"]
    metadata_source = Path(__file__).with_name("JdbcMetadata.java").resolve()
    report["sources"] = {
        "adapter_sha256": _sha256(SOURCE),
        "builder_sha256": _sha256(Path(build_adapter.__file__)),
        "jdbc_metadata_sha256": _sha256(metadata_source),
        "smoke_source_utf8_sha256": hashlib.sha256(SMOKE_SOURCE.encode("utf-8")).hexdigest(),
        "helper_sha256": _sha256(Path(__file__)),
    }
    with tempfile.TemporaryDirectory(prefix="ontop-host-java-") as temporary:
        work = Path(temporary)
        classes = work / "classes"
        classes.mkdir()
        smoke = work / "AdapterBuildSmoke.java"
        smoke.write_text(SMOKE_SOURCE, encoding="utf-8")
        report["sources"]["compiled_smoke_file_sha256"] = _sha256(smoke)
        report["phase"] = "compile"
        report["compiler_output"] = _run([
            javac, "--release", str(JAVA_RELEASE), "-cp", str(libraries / "*"),
            "-d", str(classes), str(SOURCE.resolve()), str(smoke),
        ])[-6000:]
        report["checks"]["compile"] = "PASSED"
        report["java_release"] = JAVA_RELEASE
        report["phase"] = "guice_smoke"
        smoke_output = _run([
            java, "-cp", os.pathsep.join((str(classes), str(libraries / "*"))),
            "AdapterBuildSmoke",
        ])
        if "ADAPTER_GUICE_SMOKE_OK" not in smoke_output.splitlines():
            raise RuntimeError("The production Guice smoke did not report success")
        report["guice_output"] = smoke_output[-6000:]
        report["checks"]["guice_smoke"] = "PASSED_NO_DATABASE_CONNECTION"
        report["phase"] = "bytecode"
        jar = work / ARTIFACT
        report["class_files"] = _write_jar(classes, jar)
        report["artifact_sha256"] = _sha256(jar)
        report["class_file_major_version"] = 55
        report["checks"]["bytecode"] = "PASSED_JAVA_11_CLASS_VERSION_55"

    report["phase"] = "jdbc_source_launcher"
    launched = subprocess.run(
        [java, "-cp", report["inputs"]["jdbc_path"], str(metadata_source)],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, timeout=90, check=False,
    )
    lines = launched.stdout.splitlines()
    usage = "Usage: JdbcMetadata.java <properties-file> <lab_namespace> <output-json>"
    prefix = "JDBC metadata probe failed: "
    failures = [json.loads(line[len(prefix):]) for line in lines if line.startswith(prefix)]
    if (launched.returncode != 1 or usage not in lines
            or failures != [{"phase": "arguments",
                             "exceptionClass": "java.lang.IllegalArgumentException"}]):
        raise RuntimeError("JdbcMetadata source launcher did not reach the expected argument gate: "
                           + launched.stdout[-6000:])
    report["jdbc_source_launcher"] = {
        "argument_count": 0, "expected_exit_code": 1,
        "observed_exit_code": launched.returncode,
        "failure": failures[0], "output": launched.stdout[-6000:],
        "jdbc_driver_loaded": False,
    }
    report["checks"]["jdbc_source_launcher"] = "PASSED_EXPECTED_USAGE_GATE"
    report["phase"] = "complete"
    report["status"] = "HOST_JAVA_SMOKE_PASSED"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--libraries", required=True, type=Path)
    parser.add_argument("--adapter-report", required=True, type=Path)
    parser.add_argument("--jdbc-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--expected-major", default=25, type=int)
    args = parser.parse_args()
    report = {
        "status": "HOST_JAVA_SMOKE_FAILED",
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
        "expected_java_major": args.expected_major,
        "platform": {"system": platform.system(), "release": platform.release(),
                     "machine": platform.machine(), "python": platform.python_version()},
        "checks": {name: "NOT_RUN" for name in (
            "input_verification", "java_toolchain", "compile", "guice_smoke",
            "bytecode", "jdbc_source_launcher")},
        "network_downloads": False, "docker_exercised": False,
        "database_connection": False, "openai_api_exercised": False,
        "end_to_end_notebook_exercised": False,
    }
    try:
        _exercise(args.libraries.resolve(), args.adapter_report.resolve(),
                  args.jdbc_dir.resolve(), args.expected_major, report)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        report["checks"][report.get("phase", "input_verification")] = "FAILED"
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if report["status"] != "HOST_JAVA_SMOKE_PASSED":
        parser.exit(1)


if __name__ == "__main__":
    main()
