"""Build the narrow Ontop 5.5.0 Doris type adapter from an already local image.

Usage, after pulling ontop/ontop:5.5.0 and installing a runner JDK:
    python -m ontop_bank_poc.build_adapter "$RUNNER_TEMP/ontop-jdbc"

No Maven, image pull, running container, database connection, or external
download is used. Only the disposable container created here is removed.
The resulting JAR belongs in Ontop's /opt/ontop/jdbc classpath directory.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import uuid
import zipfile
from pathlib import Path

VERSION = "5.5.0"
DEFAULT_IMAGE = f"ontop/ontop:{VERSION}"
ARTIFACT = f"ontop-doris-types-{VERSION}.jar"
CLASS_NAME = "workshop.ontop.DorisDBTypeFactory"
JAVA_RELEASE = 11
SOURCE = Path(__file__).with_name("DorisDBTypeFactory.java")

# Exercise the real Guice assisted factory, not only javac/class loading. This
# configuration never opens JDBC: it asks only for Ontop's type factory.
SMOKE_SOURCE = r'''
import java.util.Properties;
import it.unibz.inf.ontop.injection.OntopSQLCoreConfiguration;
import it.unibz.inf.ontop.model.type.DBTermType;
import it.unibz.inf.ontop.model.type.DBTypeFactory;

public final class AdapterBuildSmoke {
    private static DBTypeFactory factory(boolean adapted) {
        Properties properties = new Properties();
        if (adapted) {
            properties.setProperty("it.unibz.inf.ontop.model.type.DBTypeFactory",
                    "workshop.ontop.DorisDBTypeFactory");
        }
        return OntopSQLCoreConfiguration.defaultBuilder()
                .jdbcUrl("jdbc:mysql://127.0.0.1:1/unused_no_connection")
                .jdbcDriver("com.mysql.cj.jdbc.Driver")
                .properties(properties).build().getTypeFactory().getDBTypeFactory();
    }

    private static void unchanged(DBTermType before, DBTermType after) {
        if (!before.getName().equals(after.getName())
                || !before.getCastName().equals(after.getCastName())
                || before.getCategory() != after.getCategory()) {
            throw new AssertionError("An unrelated database type changed");
        }
    }

    public static void main(String[] args) {
        DBTypeFactory baseline = factory(false);
        DBTypeFactory adapted = factory(true);
        if (!adapted.getClass().getName().equals("workshop.ontop.DorisDBTypeFactory")
                || !baseline.getDBStringType().getCastName().equals("CHAR CHARACTER SET utf8")
                || !adapted.getDBStringType().getCastName().equals("STRING")
                || !adapted.getDBStringType().getName().equals(baseline.getDBStringType().getName())
                || adapted.getDBStringType().getCategory() != baseline.getDBStringType().getCategory()) {
            throw new AssertionError("The narrow default-string adapter was not injected");
        }
        for (String type : new String[] {"TINYTEXT(85)", "VARCHAR(32)", "DATE",
                "DECIMAL(18, 2)", "BIGINT", "DATETIME", "BIT(1)"}) {
            unchanged(baseline.getDBTermType(type), adapted.getDBTermType(type));
        }
        unchanged(baseline.getDBLargeIntegerType(), adapted.getDBLargeIntegerType());
        unchanged(baseline.getDBDecimalType(), adapted.getDBDecimalType());
        unchanged(baseline.getDBDoubleType(), adapted.getDBDoubleType());
        unchanged(baseline.getDBDateType(), adapted.getDBDateType());
        unchanged(baseline.getDBDateTimestampType(), adapted.getDBDateTimestampType());
        System.out.println("ADAPTER_GUICE_SMOKE_OK");
    }
}
'''


def _run(args: list[str], *, timeout: int = 90) -> str:
    """Run only argument arrays; no command contains credentials or JDBC URLs."""
    result = subprocess.run(args, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, timeout=timeout,
                            check=False)
    if result.returncode:
        raise RuntimeError(f"{Path(args[0]).name} failed ({result.returncode}): "
                           + result.stdout[-6000:])
    return result.stdout.strip()


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _write_jar(classes: Path, target: Path) -> list[str]:
    """Reproducible archive; exclude the temporary smoke-test class."""
    class_files = sorted((classes / "workshop" / "ontop").glob("*.class"))
    names = [path.relative_to(classes).as_posix() for path in class_files]
    if "workshop/ontop/DorisDBTypeFactory.class" not in names:
        raise RuntimeError("The compiler did not produce the adapter class")
    with zipfile.ZipFile(target, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        entries = [("META-INF/MANIFEST.MF", (
            "Manifest-Version: 1.0\r\n"
            "Implementation-Title: Workshop Ontop Doris default string type adapter\r\n"
            f"Implementation-Version: {VERSION}\r\n\r\n").encode("utf-8"))]
        for path, name in zip(class_files, names):
            data = path.read_bytes()
            if data[:4] != b"\xca\xfe\xba\xbe" or int.from_bytes(data[6:8], "big") != 55:
                raise RuntimeError("Expected Java 11 (class version 55) adapter bytecode")
            entries.append((name, data))
        for name, data in entries:
            entry = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            entry.compress_type = zipfile.ZIP_DEFLATED
            entry.external_attr = 0o644 << 16
            archive.writestr(entry, data)
    return names


def build(destination: Path, image: str = DEFAULT_IMAGE) -> dict:
    if not re.fullmatch(r"(?:docker\.io/)?ontop/ontop:5\.5\.0(?:@sha256:[0-9a-f]{64})?", image):
        raise ValueError("The adapter must be built from the Ontop 5.5.0 image")
    for executable in ("docker", "javac", "java"):
        if shutil.which(executable) is None:
            raise RuntimeError(f"Required executable is missing: {executable}")
    if not SOURCE.is_file():
        raise FileNotFoundError("DorisDBTypeFactory.java must accompany this builder")

    # Inspect first and create by immutable local ID: the builder never pulls.
    inspected = json.loads(_run(["docker", "image", "inspect", image], timeout=30))
    if len(inspected) != 1 or not re.fullmatch(r"sha256:[0-9a-f]{64}", inspected[0]["Id"]):
        raise RuntimeError("Expected exactly one locally available Ontop image")
    image_info = inspected[0]
    image_id = image_info["Id"]
    javac_version = _run(["javac", "-version"], timeout=15)
    java_version = _run(["java", "-version"], timeout=15)
    destination = destination.resolve()
    destination.mkdir(parents=True, exist_ok=True)

    owner = uuid.uuid4().hex
    container_id: str | None = None
    cleanup_error: Exception | None = None
    with tempfile.TemporaryDirectory(prefix="ontop-doris-adapter-") as temporary:
        work = Path(temporary)
        libs = work / "lib"
        classes = work / "classes"
        libs.mkdir()
        classes.mkdir()
        try:
            container_id = _run([
                "docker", "create", "--pull=never", "--network=none",
                "--name", "ontop-adapter-build-" + owner,
                "--label", "workshop.ontop.adapter.owner=" + owner,
                "--entrypoint", "/bin/true", image_id,
            ], timeout=30)
            if not re.fullmatch(r"[0-9a-f]{64}", container_id):
                raise RuntimeError("Docker did not return the created container ID")
            _run(["docker", "cp", container_id + ":/opt/ontop/lib/.", str(libs)])
        finally:
            if container_id and re.fullmatch(r"[0-9a-f]{64}", container_id):
                try:
                    _run(["docker", "rm", container_id], timeout=30)
                except Exception as exc:
                    cleanup_error = exc
        if cleanup_error is not None:
            raise RuntimeError("Could not remove the build-owned stopped container") from cleanup_error

        dependencies = sorted(libs.glob("*.jar"))
        if not dependencies or not any(path.name.startswith("ontop-") and VERSION in path.name
                                       for path in dependencies):
            raise RuntimeError("The image did not contain the expected Ontop 5.5.0 libraries")
        smoke = work / "AdapterBuildSmoke.java"
        smoke.write_text(SMOKE_SOURCE, encoding="utf-8")
        _run(["javac", "--release", str(JAVA_RELEASE), "-cp", str(libs / "*"),
              "-d", str(classes), str(SOURCE), str(smoke)])
        smoke_output = _run(["java", "-cp", os.pathsep.join((str(classes), str(libs / "*"))),
                             "AdapterBuildSmoke"])
        if "ADAPTER_GUICE_SMOKE_OK" not in smoke_output.splitlines():
            raise RuntimeError("The Ontop assisted-injection smoke check did not complete")

        candidate = work / ARTIFACT
        class_names = _write_jar(classes, candidate)
        report = {
            "status": "BUILT_AND_GUICE_VERIFIED",
            "artifact": ARTIFACT,
            "artifact_sha256": _sha256(candidate),
            "adapter_class": CLASS_NAME,
            "source": SOURCE.name,
            "source_sha256": _sha256(SOURCE),
            "builder_sha256": _sha256(Path(__file__)),
            "ontop_version": VERSION,
            "ontop_image": image,
            "ontop_image_id": image_id,
            "ontop_image_repo_digests": image_info.get("RepoDigests", []),
            "java_release": JAVA_RELEASE,
            "class_file_major_version": 55,
            "javac_version": javac_version,
            "java_version": java_version,
            "guice_smoke_check": "PASSED_NO_DATABASE_CONNECTION",
            "classpath_source": "docker cp <build-owned stopped container>:/opt/ontop/lib/.",
            "classpath": [{"name": path.name, "sha256": _sha256(path)} for path in dependencies],
            "class_files": class_names,
            "network_downloads": False,
            "database_connection": False,
            "build_container_removed": True,
        }
        # Stage in the destination filesystem for atomic replacement.
        staged_jar = destination / ("." + ARTIFACT + "." + owner)
        staged_report = destination / (".adapter_build.json." + owner)
        try:
            shutil.copyfile(candidate, staged_jar)
            staged_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            os.replace(staged_jar, destination / ARTIFACT)
            os.replace(staged_report, destination / "adapter_build.json")
        finally:
            staged_jar.unlink(missing_ok=True)
            staged_report.unlink(missing_ok=True)
        return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="Directory mounted as /opt/ontop/jdbc")
    parser.add_argument("--image", default=DEFAULT_IMAGE, help="Already local Ontop 5.5.0 image")
    args = parser.parse_args()
    try:
        report = build(args.destination, args.image)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"Adapter build failed: {exc}\n")
    print(json.dumps({key: report[key] for key in (
        "status", "artifact", "artifact_sha256", "ontop_image_id", "java_release",
        "guice_smoke_check")}, indent=2))


if __name__ == "__main__":
    main()
