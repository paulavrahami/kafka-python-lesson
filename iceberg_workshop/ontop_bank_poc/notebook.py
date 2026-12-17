"""Staged, notebook-friendly access to the verified Ontop / Doris experiment.

Importing this module and using ``NotebookLab(live=False)`` never calls Docker,
starts a subprocess, or accesses the network. Expected fixture values are plans,
not fabricated live results. In live mode each notebook stage stays separate;
the main endpoint remains available until an explicit ``cleanup()``.

Only the verified external-metadata + narrow Doris type-adapter mode is exposed.
The older compatibility baselines remain in ``python -m ontop_bank_poc.run``.
"""
from __future__ import annotations

import copy
import hashlib
import json
import platform
import re
import shutil
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

from .build_adapter import ARTIFACT as ADAPTER_JAR, SOURCE as ADAPTER_SOURCE, build as build_adapter
from .download_jdbc import download
from .run import DORIS_TYPES_MODE, HERE, IMAGE, Experiment, build_cases, build_mapping


JDBC_JAR = "mysql-connector-j-8.4.0.jar"
# Keep this explicit: a newer host JDK is not automatically compatible with
# the image's Guice libraries or the JDBC source-file launcher.
SUPPORTED_HOST_JDK_MAJORS = (21, 25)
VERIFIED_COMMIT = "66550bcd7a3e784002ec8737755b862594c3e2b8"
VERIFIED_CI_RUN = "49890938499"
RECOVERY = "Run lab.cleanup(), then create a fresh NotebookLab with a new run_id. Do not reset flags or resend INSERTs."


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class NotebookLab:
    """Keep the source, Ontop endpoint, and evidence alive across notebook cells.

    ``install_runtime(build=True)`` downloads the pinned JDBC driver, pulls the
    pinned Ontop image and builds the compatibility JAR. ``build=False`` checks
    already prepared artifacts without downloading or building them; it is
    useful in CI. ``prepare(build=True)`` independently controls building the
    existing source-stack Docker images and seeds a fresh six-table namespace.

    ``query()`` returns raw SPARQL JSON. ``reformulate()`` returns Ontop's actual
    SQL/reformulation text. They stay usable before and after ``live_change()``.
    Only the latter method writes an extra source row, at most once per object.
    """

    def __init__(self, live: bool = False, output_dir: str | Path | None = None,
                 jdbc_dir: str | Path | None = None, run_id: str | None = None):
        self.live = bool(live)
        chosen_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
        if not re.fullmatch(r"[a-z0-9_]{1,48}", chosen_id):
            raise ValueError("run_id must contain 1–48 lowercase letters, digits or underscores")
        self.output_dir = (Path(output_dir) if output_dir is not None
                           else HERE.parent / "outputs" / ("notebook10_" + chosen_id)).resolve()
        self.report_path = self.output_dir / "report.json"
        if self.report_path.exists():
            raise FileExistsError("This output directory already contains a report. Use a fresh directory; keep the old evidence.")
        self.jdbc_dir = (Path(jdbc_dir) if jdbc_dir is not None else self.output_dir / "jdbc").resolve()
        self._experiment = Experiment(SimpleNamespace(
            live=self.live, output_dir=self.output_dir, jdbc_dir=self.jdbc_dir,
            run_id=chosen_id, no_build=False))
        self.run_id = self._experiment.lab.run_id
        self.namespace = self._experiment.lab.namespace
        self._runtime_ready = self._prepare_attempted = self._prepared = False
        self._start_attempted = self._inference_attempted = self._change_attempted = False
        self._cleanup_started = self._closed = self._private_removed = False
        self._metadata = self._endpoint = self._evidence = None
        self._case_records: list[dict] = []
        self._inference_result = self._change_result = self._runtime_result = None
        self._experiment.report.update(
            notebook="10_ontop_doris_virtual_graph_HE.ipynb", mode=DORIS_TYPES_MODE,
            previous_verified_commit=VERIFIED_COMMIT, previous_verified_ci_run=VERIFIED_CI_RUN,
            verification_scope="Current execution only; previous CI success is not a result of this notebook run.",
        )
        self._save()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def state(self) -> dict:
        return {
            "live": self.live, "runtime_ready": self._runtime_ready,
            "prepare_attempted": self._prepare_attempted, "prepared": self._prepared,
            "start_attempted": self._start_attempted,
            "endpoint_ready": self._endpoint is not None and not self._cleanup_started,
            "baseline_verified": self._baseline_verified,
            "inference_attempted": self._inference_attempted,
            "inference_verified": self._inference_result is not None,
            "live_change_attempted": self._change_attempted,
            "live_change_verified": self._change_result is not None,
            "cleanup_started": self._cleanup_started, "closed": self._closed,
        }

    @property
    def report(self) -> dict:
        """A sanitized copy; modifying it cannot change lifecycle guards."""
        return self._public(self._experiment.report)

    @property
    def endpoint_url(self) -> str | None:
        return self._endpoint.sparql_url if self._endpoint is not None and not self._cleanup_started else None

    @property
    def cases(self) -> list[dict]:
        """The ten queries and independent expected fixtures, available offline."""
        return build_cases(self.namespace)

    @property
    def mapping(self) -> str:
        return build_mapping(self.namespace, qualified=True)

    @property
    def ontology(self) -> str:
        return (HERE / "ontology.ttl").read_text(encoding="utf-8")

    @property
    def _baseline_verified(self) -> bool:
        return len(self._case_records) == len(self.cases) and all(
            item.get("status") == "PASSED" for item in self._case_records)

    def _public(self, value):
        return json.loads(self._experiment.redact(json.dumps(value, ensure_ascii=False, default=str)))

    def _save(self) -> None:
        self._experiment.report["notebook_state"] = self.state
        self._experiment.save_report()

    def _open(self) -> None:
        if self._closed or self._cleanup_started:
            raise RuntimeError("Cleanup has started for this lab. Finish cleanup and create a fresh NotebookLab.")

    def _offline(self, action: str) -> dict:
        return {"status": "OFFLINE_SKIPPED", "action": action,
                "reason": "live=False; no Docker, subprocess, network, or source-data operation was performed.",
                "live_verified": False}

    def _failure(self, stage: str, exc: BaseException) -> RuntimeError:
        detail = self._experiment.redact(f"{type(exc).__name__}: {exc}")
        self._experiment.report["status"] = stage.upper() + "_FAILED"
        self._experiment.report[stage + "_error"] = detail
        self._save()
        return RuntimeError(f"{stage} failed: {detail}\nReport: {self.report_path}\n{RECOVERY}")

    def _require_endpoint(self) -> None:
        self._open()
        if self._endpoint is None:
            raise RuntimeError("Run lab.prepare() and lab.start() successfully before querying Ontop.")

    def plan(self) -> dict:
        """Describe intended actions; never contact Docker or a data service."""
        return {
            "status": "PLAN_ONLY", "live": self.live, "run_id": self.run_id,
            "namespace": self.namespace, "mode": DORIS_TYPES_MODE,
            "read_path": ["SPARQL", "Ontop 5.5.0", "MySQL Connector/J 8.4.0",
                          "Doris 4.1.5", "Iceberg / Polaris / MinIO"],
            "write_path": "Flink -> fresh Iceberg namespace; one optional extra deposit",
            "source_tables": self.report["source_tables"],
            "checks": {"baseline": len(self.cases), "inference_controls": 3, "live_change": 1},
            "stage_order": ["prerequisites", "install_runtime", "prepare", "start",
                            "query / reformulate", "verify_cases", "inference_controls",
                            "live_change", "query", "cleanup"],
            "requirements": {
                "python": "3.12 or 3.13; the verified CI used 3.13",
                "java": "Host JDK 21 or 25; java and javac must use the same major on PATH",
                "docker": "Docker Engine with Linux amd64 containers and the docker compose plugin (v2 or newer)",
                "doris_kernel_setting": "vm.max_map_count=2000000 in the Linux host/VM running Docker",
                "memory": "Reserve capacity for the complete bank stack and two Ontop endpoints during inference controls.",
            },
            "endpoint_scope": "127.0.0.1 only; generated, table-scoped SELECT-only technical reader",
            "security_scope": self.report["security_scope"],
            "cube_used": False, "llm_used": False, "rdf_data_materialized": False,
            "output_dir": str(self.output_dir), "report_path": str(self.report_path),
            "jdbc_dir": str(self.jdbc_dir), "cleanup": "Only this run's endpoints and Compose projects; volumes are retained.",
            "state": self.state,
        }

    def prerequisites(self) -> dict:
        """Bounded diagnostics. Offline mode only reads local Python/PATH data."""
        self._open()
        result = {
            "status": "OFFLINE_NOT_CHECKED" if not self.live else "CHECKING",
            "python": {"executable": sys.executable, "version": platform.python_version(),
                       "supported": sys.version_info[:2] in {(3, 12), (3, 13)}},
            "platform": platform.system(),
            "executables": {name: shutil.which(name) for name in ("docker", "java", "javac")},
            "checks": {}, "errors": [],
            "host_jdk": {"supported_majors": list(SUPPORTED_HOST_JDK_MAJORS),
                         "observed_majors": {},
                         "scope": "Notebook host only; the pinned Ontop container keeps its bundled JVM."},
            "doris_kernel_setting": "The Docker Linux host/VM needs vm.max_map_count=2000000; this helper does not change it.",
        }
        if not self.live:
            result["reason"] = "Offline: Docker engine, Compose, Java, downloads, and live services were not probed."
            return result
        if not result["python"]["supported"]:
            result["errors"].append("Choose a Python 3.12 or 3.13 notebook kernel.")
        for name, executable in result["executables"].items():
            if executable is None:
                result["errors"].append(f"{name} is missing from PATH. Restart VS Code/Jupyter after installation.")

        def probe(name, arguments, timeout=20):
            try:
                proc = subprocess.run(arguments, stdin=subprocess.DEVNULL, capture_output=True,
                                      text=True, encoding="utf-8", errors="replace", timeout=timeout)
                output = self._experiment.redact(proc.stdout + proc.stderr).strip()
                if proc.returncode:
                    raise RuntimeError(f"exit {proc.returncode}: {output[-2000:]}")
                result["checks"][name] = {"status": "PASSED", "output": output[:4000]}
                # Docker can print warnings to stderr beside valid JSON stdout.
                # java -version normally uses stderr instead of stdout.
                return self._experiment.redact(proc.stdout if proc.stdout.strip() else proc.stderr).strip()
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                detail = self._experiment.redact(str(exc))
                result["checks"][name] = {"status": "FAILED", "error": detail}
                result["errors"].append(name + ": " + detail)
                return None

        for name in ("java", "javac"):
            if result["executables"][name]:
                version = probe(name, [name, "-version"])
                pattern = (r'(?m)^javac\s+(\d+)' if name == "javac"
                           else r'(?m)^(?:openjdk|java)\s+version\s+"(\d+)')
                match = re.search(pattern, version or "")
                major = int(match.group(1)) if match else None
                result["host_jdk"]["observed_majors"][name] = major
                if version is not None and major not in SUPPORTED_HOST_JDK_MAJORS:
                    result["errors"].append(
                        f"Use host JDK 21 or 25 for both java and javac; observed {name}: {version}")
        majors = result["host_jdk"]["observed_majors"]
        if majors.get("java") is not None and majors.get("javac") is not None:
            if majors["java"] != majors["javac"]:
                result["errors"].append(
                    "java and javac must use the same host JDK major (21 or 25); "
                    f"observed java={majors['java']}, javac={majors['javac']}. Check PATH.")
        if result["executables"]["docker"]:
            compose = probe("docker_compose", ["docker", "compose", "version", "--short"])
            version = re.match(r"v?(\d+)\.", compose or "")
            if compose is not None and (version is None or int(version.group(1)) < 2):
                result["errors"].append("The docker compose plugin (v2 or newer) is required.")
            fmt = ('{"server_version":{{json .ServerVersion}},"os":{{json .OSType}},'
                   '"architecture":{{json .Architecture}},"memory_bytes":{{json .MemTotal}},"cpus":{{json .NCPU}}}')
            info = probe("docker_engine", ["docker", "info", "--format", fmt], timeout=30)
            if info is not None:
                try:
                    observed = json.loads(info)
                    result["docker_engine"] = observed
                    if observed.get("os") != "linux":
                        result["errors"].append("Switch Docker Desktop to Linux containers.")
                    if observed.get("architecture") not in {"amd64", "x86_64"}:
                        result["errors"].append("The verified Doris stack requires a Linux amd64 Docker engine.")
                except (TypeError, ValueError):
                    result["errors"].append("Docker info did not return valid JSON.")
            else:
                result["docker_recovery"] = (
                    "Start/restart Docker Desktop, wait until its engine is ready, then rerun prerequisites(). "
                    "A timeout or HTTP 500 from Docker is an engine problem; do not rerun a partial data preparation.")
        result["status"] = "PREREQUISITES_READY" if not result["errors"] else "PREREQUISITES_FAILED"
        self._experiment.report["prerequisites"] = result
        self._save()
        return self._public(result)

    def _runtime_manifests(self) -> tuple[dict, dict]:
        required = (JDBC_JAR, "jdbc_download.json", ADAPTER_JAR, "adapter_build.json")
        missing = [name for name in required if not (self.jdbc_dir / name).is_file()]
        if missing:
            raise RuntimeError("Missing runtime artifacts: " + ", ".join(missing) + ". Run install_runtime(build=True).")
        jdbc = json.loads((self.jdbc_dir / "jdbc_download.json").read_text(encoding="utf-8"))
        adapter = json.loads((self.jdbc_dir / "adapter_build.json").read_text(encoding="utf-8"))
        if (jdbc.get("version") != "8.4.0" or jdbc.get("sha1_sidecar_verified") is not True
                or jdbc.get("sha256") != _sha256(self.jdbc_dir / JDBC_JAR)):
            raise RuntimeError("The pinned JDBC driver does not match its verified download manifest.")
        if (adapter.get("ontop_version") != "5.5.0"
                or adapter.get("guice_smoke_check") != "PASSED_NO_DATABASE_CONNECTION"
                or adapter.get("artifact_sha256") != _sha256(self.jdbc_dir / ADAPTER_JAR)
                or adapter.get("source_sha256") != _sha256(ADAPTER_SOURCE)):
            raise RuntimeError("The Doris type adapter does not match its source/build manifest. Rebuild it.")
        return jdbc, adapter

    def install_runtime(self, build: bool = True) -> dict:
        """Install pinned runtime artifacts, or validate existing artifacts only."""
        self._open()
        if not self.live:
            return self._offline("install_runtime")
        if self._runtime_ready:
            return {**copy.deepcopy(self._runtime_result), "cached": True}
        if self._prepare_attempted:
            raise RuntimeError("Install the runtime before preparing a source. " + RECOVERY)
        prerequisites = self.prerequisites()
        if prerequisites["status"] != "PREREQUISITES_READY":
            raise RuntimeError("Prerequisites are not ready:\n" + "\n".join(prerequisites["errors"]))
        try:
            if build:
                print("Downloading verified MySQL Connector/J 8.4.0...", flush=True)
                download(self.jdbc_dir)
                print("Pulling Ontop 5.5.0; Docker progress is saved in the source log directory...", flush=True)
                self._experiment.lab._command(["docker", "pull", IMAGE], "notebook_ontop_pull", 900)
                print("Building and checking the narrow Doris string-cast adapter with the selected host JDK...", flush=True)
                # The builder creates/removes only its own stopped container.
                build_adapter(self.jdbc_dir, IMAGE)
            jdbc, adapter = self._runtime_manifests()
            image_id = self._experiment.command(
                ["docker", "image", "inspect", IMAGE, "--format", "{{.Id}}"],
                "notebook_ontop_image", timeout=30).strip()
            if image_id != adapter.get("ontop_image_id"):
                raise RuntimeError("The local Ontop image differs from the adapter build image. Run install_runtime(build=True).")
            self._experiment.report["jdbc_driver_download"] = jdbc
            self._experiment.report["doris_type_adapter_build"] = adapter
            self._runtime_result = {"status": "LIVE_RUNTIME_READY", "mode": DORIS_TYPES_MODE,
                                    "jdbc_dir": str(self.jdbc_dir), "ontop_image_id": image_id,
                                    "jdbc_sha256": jdbc["sha256"],
                                    "adapter_sha256": adapter["artifact_sha256"],
                                    "source_prepared": False, "endpoint_started": False}
            self._runtime_ready = True
            self._experiment.report["runtime_installation"] = self._runtime_result
            self._experiment.report["status"] = "RUNTIME_READY"
            return self._public(self._runtime_result)
        except Exception as exc:
            # Installation is safely repeatable: it does not seed bank tables.
            detail = self._experiment.redact(f"{type(exc).__name__}: {exc}")
            self._experiment.report["runtime_installation"] = {"status": "FAILED", "error": detail}
            raise RuntimeError("Runtime installation failed: " + detail) from None
        finally:
            self._save()

    def prepare(self, build: bool = True) -> dict:
        """Start an isolated source stack, seed once, and export real JDBC metadata."""
        self._open()
        if not self.live:
            return self._offline("prepare")
        if self._prepared:
            return {**copy.deepcopy(self._experiment.report["preparation"]), "cached": True}
        if self._prepare_attempted:
            raise RuntimeError("Preparation was already attempted. " + RECOVERY)
        if not self._runtime_ready:
            raise RuntimeError("Run lab.install_runtime() successfully before lab.prepare().")
        self._prepare_attempted = True
        self._experiment.report["status"] = "PREPARING"
        self._save()
        try:
            seeded = self._experiment.lab.prepare(build=build)
            if seeded.get("status") != "LIVE_BANK_DATA_READY":
                raise AssertionError("The source did not report real bank data readiness.")
            self._experiment.report["seed_verification"] = seeded
            self._experiment.prepare_reader()
            self._metadata = self._experiment.export_jdbc_metadata()
            self._prepared = True
            result = {"status": "LIVE_SOURCE_PREPARED", "namespace": self.namespace,
                      "tables": seeded["tables"], "metadata_file": str(self._metadata),
                      "reader_scope": "SELECT only on this run's six external Iceberg tables",
                      "endpoint_started": False}
            self._experiment.report.update(status="SOURCE_PREPARED", preparation=result)
            return self._public(result)
        except BaseException as exc:
            raise self._failure("prepare", exc) from None
        finally:
            self._save()

    def start(self) -> dict:
        """Start the main endpoint and keep it open for subsequent notebook cells."""
        self._open()
        if not self.live:
            return self._offline("start")
        if self._endpoint is not None:
            return {**copy.deepcopy(self._experiment.report["endpoint"]), "cached": True}
        if self._start_attempted:
            raise RuntimeError("Endpoint startup was already attempted. " + RECOVERY)
        if not self._prepared or self._metadata is None:
            raise RuntimeError("Run lab.prepare() successfully before lab.start().")
        self._start_attempted = True
        self._save()
        try:
            self._endpoint, self._evidence = self._experiment.start_endpoint(DORIS_TYPES_MODE, self._metadata)
            self._experiment.ep = self._endpoint
            result = {"status": "LIVE_ENDPOINT_READY", "mode": DORIS_TYPES_MODE,
                      "endpoint_url": self.endpoint_url, "evidence_dir": str(self._evidence),
                      "readiness_scope": "A real SPARQL ASK response; mapped bank results still require verify_cases().",
                      "baseline_verified": False}
            self._experiment.report.update(status="ENDPOINT_READY", endpoint=result)
            return self._public(result)
        except BaseException as exc:
            raise self._failure("start", exc) from None
        finally:
            self._save()

    def query(self, sparql: str) -> dict:
        """Run a read-only SPARQL query; do not insert or silently compare fixtures."""
        self._open()
        if not self.live:
            return {**self._offline("query"), "query": sparql}
        self._require_endpoint()
        return self._endpoint.query(sparql)

    def reformulate(self, sparql: str) -> str:
        """Return the actual Ontop reformulation, never a guessed SQL translation."""
        self._open()
        if not self.live:
            return "OFFLINE_SKIPPED: SQL reformulation requires a running Ontop endpoint; no SQL was generated."
        self._require_endpoint()
        return self._endpoint.reformulate(sparql)

    def verify_cases(self) -> dict:
        """Compare all ten real SPARQL results with Doris SQL and fixed fixtures."""
        self._open()
        if not self.live:
            return self._offline("verify_cases")
        self._require_endpoint()
        if self._change_attempted:
            raise RuntimeError("The source may have changed. The ten original fixture checks cannot be rerun; use lab.query() or a fresh lab.")
        if self._baseline_verified:
            return {**copy.deepcopy(self._experiment.report["baseline_verification"]), "cached": True}
        self._case_records = []
        mode = {"name": DORIS_TYPES_MODE, "status": "RUNNING", "cases": self._case_records}
        self._experiment.report["modes"] = [mode]
        try:
            for case in self.cases:
                self._case_records.append(self._experiment.run_case(self._endpoint, self._evidence, case))
                self._save()
            mode["status"] = "PASSED" if self._baseline_verified else "FAILED"
            result = {"status": "LIVE_BASELINE_VERIFIED" if self._baseline_verified else "BASELINE_FAILED",
                      "passed": sum(case["status"] == "PASSED" for case in self._case_records),
                      "total": len(self.cases), "cases": self._case_records,
                      "reformulations_saved": sum(case.get("generated_sql_saved", False) for case in self._case_records),
                      "source_state": "Original fixture, before the live-change INSERT"}
            self._experiment.report["baseline_verification"] = result
            if not self._baseline_verified:
                failed = ", ".join(case["name"] for case in self._case_records if case["status"] != "PASSED")
                raise AssertionError("Baseline cases failed: " + failed)
            self._experiment.report["status"] = "BASELINE_VERIFIED"
            return self._public(result)
        except BaseException as exc:
            raise self._failure("verify_cases", exc) from None
        finally:
            self._save()

    def inference_controls(self) -> dict:
        """Check one positive mapping and two negative superclass queries without OWL."""
        self._open()
        if not self.live:
            return self._offline("inference_controls")
        self._require_endpoint()
        if self._change_attempted:
            raise RuntimeError("Run inference controls before live_change(); the source may already have changed.")
        if self._inference_result is not None:
            return {**copy.deepcopy(self._inference_result), "cached": True}
        if self._inference_attempted:
            raise RuntimeError("Inference-control startup was already attempted. " + RECOVERY)
        if not self._baseline_verified:
            raise RuntimeError("Run lab.verify_cases() successfully before inference_controls().")
        self._inference_attempted = True
        self._save()
        try:
            # This method closes its own control endpoint, not the main endpoint.
            self._experiment.negative_controls(DORIS_TYPES_MODE, self._metadata)
            positive = self._experiment.report["no_ontology_positive_control"]
            negative = self._experiment.report["inference_negative_controls"]
            if positive["status"] != "PASSED" or len(negative) != 2 or any(x["status"] != "PASSED" for x in negative):
                raise AssertionError("Expected one positive and two negative inference controls.")
            self._inference_result = {"status": "LIVE_INFERENCE_CONTROLS_VERIFIED", "passed": 3, "total": 3,
                                      "positive_control": positive, "negative_controls": negative,
                                      "main_endpoint_url": self.endpoint_url}
            self._experiment.report["inference_verification"] = self._inference_result
            self._experiment.report["status"] = "INFERENCE_VERIFIED"
            return self._public(self._inference_result)
        except BaseException as exc:
            raise self._failure("inference_controls", exc) from None
        finally:
            self._save()

    def live_change(self) -> dict:
        """Attempt exactly one extra deposit, then query the same running endpoint."""
        self._open()
        if not self.live:
            return self._offline("live_change")
        self._require_endpoint()
        if self._change_result is not None:
            return {**copy.deepcopy(self._change_result), "cached": True, "insert_repeated": False}
        if self._change_attempted:
            raise RuntimeError("The source-change INSERT was already attempted. Its outcome may be uncertain. " + RECOVERY)
        if not self._baseline_verified or self._inference_result is None:
            raise RuntimeError("Run verify_cases() and inference_controls() successfully before live_change().")
        self._change_attempted = True
        self._experiment.report["status"] = "LIVE_CHANGE_ATTEMPTED_ONCE"
        self._save()
        try:
            self._experiment.live_change(self._endpoint, self._evidence)
            observed = self._experiment.report["live_source_change"]
            if observed.get("status") != "PASSED":
                raise AssertionError("The source-change comparison did not pass.")
            self._change_result = {**copy.deepcopy(observed), "status": "LIVE_SOURCE_CHANGE_VERIFIED",
                                   "passed": 1, "total": 1, "endpoint_url": self.endpoint_url,
                                   "insert_repeated": False}
            self._experiment.report["live_change_verification"] = self._change_result
            self._experiment.report["status"] = "LIVE_VIRTUAL_GRAPH_VERIFIED"
            return self._public(self._change_result)
        except BaseException as exc:
            raise self._failure("live_change", exc) from None
        finally:
            self._save()

    def cleanup(self) -> dict:
        """Stop owned resources, retain evidence/volumes, and allow failed cleanup retry."""
        if self._closed:
            return {**copy.deepcopy(self._experiment.report["cleanup"]), "cached": True}
        self._cleanup_started = True
        self._save()
        errors, warnings = [], []
        endpoints_stopped = True
        if self.live:
            for endpoint in reversed(self._experiment.endpoints):
                try:
                    endpoint.stop()
                except Exception as exc:
                    endpoints_stopped = False
                    errors.append(self._experiment.redact("Endpoint cleanup: " + str(exc)))
            if self._experiment.lab._owns_base:
                try:
                    self._experiment.command(self._experiment.lab.base.compose + ["logs", "--no-color", "--tail", "150"],
                                             "base_services", timeout=60, check=False)
                except Exception as exc:
                    warnings.append(self._experiment.redact("Source log capture: " + str(exc)))
                if self._experiment.reader_created:
                    try:
                        self._experiment.lab.base.doris_query(f"DROP USER '{self._experiment.lab.db_user}'@'%'")
                        self._experiment.reader_created = False
                    except Exception as exc:
                        # The run-private source is still stopped below, even if Doris is down.
                        warnings.append(self._experiment.redact("Reader removal before source shutdown: " + str(exc)))
                try:
                    self._experiment.report["source_cleanup"] = self._experiment.lab.cleanup()
                except Exception as exc:
                    errors.append(self._experiment.redact("Source cleanup: " + str(exc)))
        if endpoints_stopped and not self._private_removed:
            try:
                self._experiment.private.cleanup()
                self._private_removed = True
            except Exception as exc:
                errors.append(self._experiment.redact("Private configuration cleanup: " + str(exc)))
        self._closed = not errors
        result = {"status": ("LIVE_CLEANED_UP" if self.live else "OFFLINE_CLEANED_UP") if self._closed else "CLEANUP_INCOMPLETE",
                  "cleanup_errors": errors, "cleanup_warnings": warnings,
                  "closed": self._closed, "private_runtime_removed": self._private_removed,
                  "volumes_deleted": False, "evidence_retained": str(self.output_dir),
                  "scope": "Only owned Ontop containers and this BankLab's Compose projects"}
        self._experiment.report["cleanup"] = result
        self._save()
        if errors:
            raise RuntimeError("Cleanup incomplete; retry lab.cleanup() after restoring Docker. " + "; ".join(errors))
        return self._public(result)
