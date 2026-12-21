"""Fetch the pinned Connector/J from Maven Central and verify its sidecar.

The sidecar checks repository consistency; it is not independent authenticity.
No database credentials are accepted or written by this helper.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import urllib.request
from pathlib import Path

VERSION = "8.4.0"
ARTIFACT = f"com/mysql/mysql-connector-j/{VERSION}/mysql-connector-j-{VERSION}.jar"
MIRRORS = (
    "https://maven-central.storage-download.googleapis.com/maven2",
    "https://repo.maven.apache.org/maven2",
)


def download(destination: Path) -> dict:
    destination.mkdir(parents=True, exist_ok=True)
    errors = []
    for mirror in MIRRORS:
        try:
            with urllib.request.urlopen(mirror + "/" + ARTIFACT, timeout=90) as response:
                data = response.read(20_000_001)
            if len(data) > 20_000_000 or not data.startswith(b"PK"):
                raise ValueError("Expected a bounded JAR archive")
            with urllib.request.urlopen(mirror + "/" + ARTIFACT + ".sha1", timeout=30) as response:
                expected = response.read(1024).decode("ascii").strip()
            if not re.fullmatch(r"[a-fA-F0-9]{40}", expected):
                raise ValueError("Invalid checksum sidecar")
            if hashlib.sha1(data).hexdigest() != expected.lower():
                raise ValueError("Connector/J checksum mismatch")
            target = destination / ARTIFACT.rsplit("/", 1)[-1]
            target.write_bytes(data)
            report = {"version": VERSION, "artifact": target.name,
                      "source": mirror + "/" + ARTIFACT,
                      "sha256": hashlib.sha256(data).hexdigest(),
                      "sha1_sidecar_verified": True, "bytes": len(data)}
            (destination / "jdbc_download.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
            return report
        except Exception as exc:
            errors.append(f"{mirror}: {type(exc).__name__}: {exc}")
    raise RuntimeError("Could not download Connector/J: " + "; ".join(errors))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("destination", type=Path)
    print(json.dumps(download(parser.parse_args().destination), indent=2))
