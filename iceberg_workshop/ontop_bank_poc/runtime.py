"""Run a bounded, run-owned Ontop 5.5.0 endpoint for the Doris experiment.

Only the endpoint's localhost HTTP port is published. Database credentials stay
in ``connection.properties`` in the caller's private configuration directory.
This module does not materialize RDF, call an LLM, or change the source database.
"""
from __future__ import annotations

import hashlib
import json
import re
import shutil
import socket
import subprocess
import time
import uuid
from pathlib import Path
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import ProxyHandler, Request, build_opener


OWNER_LABEL = "workshop.ontop.owner"
MAX_RESPONSE_BYTES = 4 * 1024 * 1024


class OntopRuntimeError(RuntimeError):
    """A sanitized startup, transport, query, or scoped-cleanup failure."""


class OntopEndpoint:
    """A single disposable Ontop endpoint in an existing Docker network.

    ``config_dir`` must contain ``mapping.obda``, ``ontology.ttl`` and
    ``connection.properties``. Optional ``db-metadata.json`` supplies Ontop's
    documented external database metadata. ``jdbc_dir`` must contain the JDBC
    driver JAR.
    ``start()`` returns this instance. Its readiness probe checks valid SPARQL
    JSON; the caller must separately verify mapped queries against real data.
    ``query()`` returns the complete SPARQL results JSON, including an empty
    bindings array or a false ASK result when that is the legitimate result.

    The supplied ``redact`` callback must remove the experiment's temporary
    database password from logs and exceptions. No Docker command contains that
    password: it is read by Ontop from the mounted properties file.
    """

    def __init__(
        self,
        image: str,
        network: str,
        config_dir: str | Path,
        jdbc_dir: str | Path,
        name: str,
        evidence_dir: str | Path,
        redact: Callable[[str], str] = lambda value: value,
    ):
        if not re.fullmatch(r"(?:docker\.io/)?ontop/ontop:5\.5\.0(?:@sha256:[0-9a-f]{64})?", image):
            raise ValueError("This experiment requires the pinned ontop/ontop:5.5.0 image")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
            raise ValueError("A simple run-specific Docker container name is required")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", network):
            raise ValueError("A simple existing Docker network name is required")
        self.image = image
        self.network = network
        self.config_dir = Path(config_dir).resolve()
        self.jdbc_dir = Path(jdbc_dir).resolve()
        self.name = name
        self.evidence_dir = Path(evidence_dir).resolve()
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        self.redact = redact
        self.owner = uuid.uuid4().hex
        self.container_id: str | None = None
        self.port: int | None = None
        self.base_url: str | None = None
        self.sparql_url: str | None = None
        self._attempted = False
        self._ready = False
        self._removed = False
        # Requests are only to our own localhost listener, never a proxy.
        self._http = build_opener(ProxyHandler({}))

    def _safe(self, text: str) -> str:
        return self.redact(str(text))

    def _docker(self, arguments: list[str], *, timeout: float = 30, check: bool = True):
        try:
            result = subprocess.run(
                ["docker", *arguments], capture_output=True, text=True,
                encoding="utf-8", errors="replace", timeout=timeout,
                stdin=subprocess.DEVNULL,
            )
        except subprocess.TimeoutExpired as exc:
            raise OntopRuntimeError(self._safe(
                f"Docker {arguments[0]} exceeded {timeout:g}s for {self.name}"
            )) from None
        except OSError as exc:
            raise OntopRuntimeError(self._safe(f"Could not run Docker: {exc}")) from None
        if check and result.returncode:
            detail = (result.stderr or result.stdout)[-6000:]
            raise OntopRuntimeError(self._safe(
                f"Docker {arguments[0]} failed ({result.returncode}) for {self.name}: {detail}"
            ))
        return result

    def _inspect(self) -> dict | None:
        # Deliberately exclude Env, mounts and full Config from the inspection.
        fmt = '{"id":{{json .Id}},"image_id":{{json .Image}},"state":{{json .State}},"labels":{{json .Config.Labels}}}'
        result = self._docker(["inspect", "--format", fmt, self.name], check=False)
        if result.returncode:
            detail = result.stderr or result.stdout
            # Docker CLI versions differ in capitalization (including
            # "error: no such object"). Absence is expected before create.
            normalized_detail = detail.casefold()
            if "no such object" in normalized_detail or "no such container" in normalized_detail:
                return None
            raise OntopRuntimeError(self._safe(f"Could not inspect {self.name}: {detail[-2000:]}"))
        try:
            value = json.loads(result.stdout)
        except (TypeError, ValueError):
            raise OntopRuntimeError("Docker returned invalid container inspection JSON") from None
        if not isinstance(value, dict) or not isinstance(value.get("state"), dict):
            raise OntopRuntimeError("Docker returned an unexpected container inspection shape")
        return value

    def _owned_state(self) -> dict | None:
        state = self._inspect()
        if state is None:
            return None
        if (state.get("labels") or {}).get(OWNER_LABEL) != self.owner:
            raise OntopRuntimeError(f"Container {self.name} has a different owner; refusing access or cleanup")
        if self.container_id is not None and state.get("id") != self.container_id:
            raise OntopRuntimeError(f"Container {self.name} was replaced; refusing access or cleanup")
        if not isinstance(state.get("id"), str) or not re.fullmatch(r"[0-9a-f]{64}", state["id"]):
            raise OntopRuntimeError("Docker returned an invalid container identifier")
        return state

    def capture_logs(self) -> None:
        """Save sanitized logs and minimal state for this instance's container."""
        if self._removed:
            return
        state = self._owned_state()
        if state is None:
            return
        result = self._docker(["logs", "--timestamps", state["id"]], check=False)
        log = result.stdout + result.stderr
        (self.evidence_dir / f"{self.name}.log").write_text(self._safe(log), encoding="utf-8")
        (self.evidence_dir / f"{self.name}.state.json").write_text(
            self._safe(json.dumps(state, ensure_ascii=False, indent=2)), encoding="utf-8"
        )

    def _capture_best_effort(self) -> None:
        try:
            self.capture_logs()
        except Exception as exc:
            # Preserve the query's original exception. Cleanup performs a fresh
            # ownership check and will still refuse to touch another container.
            (self.evidence_dir / f"{self.name}.log-capture-error.txt").write_text(
                self._safe(str(exc)), encoding="utf-8"
            )

    def _request(self, path: str, sparql: str, *, accept: str, timeout: float) -> bytes:
        if self.base_url is None:
            raise OntopRuntimeError("The endpoint has not been started")
        if not isinstance(sparql, str) or not sparql.strip():
            raise ValueError("A nonempty SPARQL query is required")
        body = urlencode({"query": sparql}).encode("utf-8")
        request = Request(
            self.base_url + path, data=body, method="POST",
            headers={"Content-Type": "application/x-www-form-urlencoded; charset=utf-8", "Accept": accept},
        )
        try:
            with self._http.open(request, timeout=timeout) as response:
                result = response.read(MAX_RESPONSE_BYTES + 1)
        except HTTPError as exc:
            detail = exc.read(16000).decode("utf-8", errors="replace")
            raise OntopRuntimeError(self._safe(
                f"Ontop {path} returned HTTP {exc.code}: {detail[:6000]}"
            )) from None
        except (URLError, TimeoutError, OSError) as exc:
            raise OntopRuntimeError(self._safe(f"Ontop {path} request failed: {exc}")) from None
        if len(result) > MAX_RESPONSE_BYTES:
            raise OntopRuntimeError("Ontop response exceeded the experiment's 4 MiB limit")
        return result

    def _query(self, sparql: str, *, timeout: float) -> dict:
        raw = self._request("/sparql", sparql, accept="application/sparql-results+json", timeout=timeout)
        try:
            value = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise OntopRuntimeError(self._safe(
                "Ontop returned a non-JSON query response: " + raw[:1500].decode("utf-8", errors="replace")
            )) from None
        if not isinstance(value, dict):
            raise OntopRuntimeError("Ontop query response must be a JSON object")
        if isinstance(value.get("boolean"), bool):
            return value
        results = value.get("results")
        if (isinstance(value.get("head"), dict) and isinstance(results, dict)
                and isinstance(results.get("bindings"), list)):
            return value
        raise OntopRuntimeError(self._safe(
            "Ontop returned JSON without SPARQL results: " + json.dumps(value, ensure_ascii=False)[:1500]
        ))

    def start(self, *, timeout: float = 180) -> "OntopEndpoint":
        if self._attempted:
            raise OntopRuntimeError("Endpoint startup was already attempted; use a fresh OntopEndpoint instance")
        if not shutil.which("docker"):
            raise OntopRuntimeError("Docker is required for the live Ontop experiment")
        for name in ("mapping.obda", "ontology.ttl", "connection.properties"):
            if not (self.config_dir / name).is_file():
                raise FileNotFoundError(f"Missing Ontop configuration file: {name}")
        if not self.jdbc_dir.is_dir() or not any(self.jdbc_dir.glob("*.jar")):
            raise FileNotFoundError("jdbc_dir must contain the MySQL Connector/J JAR")
        if self._inspect() is not None:
            raise OntopRuntimeError(f"Container {self.name} already exists; choose a fresh experiment name")
        self._attempted = True
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.sparql_url = self.base_url + "/sparql"
        args = [
            "create", "--name", self.name, "--network", self.network,
            "--label", f"{OWNER_LABEL}={self.owner}",
            "--label", "workshop.ontop.purpose=bank-doris-virtual-graph-poc",
            "--memory", "1536m", "--publish", f"127.0.0.1:{self.port}:8080",
            "--volume", f"{self.config_dir}:/opt/ontop/input:ro",
            "--volume", f"{self.jdbc_dir}:/opt/ontop/jdbc:ro",
            "--env", "ONTOP_MAPPING_FILE=/opt/ontop/input/mapping.obda",
            "--env", "ONTOP_ONTOLOGY_FILE=/opt/ontop/input/ontology.ttl",
            "--env", "ONTOP_PROPERTIES_FILE=/opt/ontop/input/connection.properties",
            "--env", "ONTOP_DEV_MODE=true",
            "--env", "ONTOP_JAVA_ARGS=-Xms128m -Xmx768m",
            "--env", "ONTOP_HEALTHCHECK=query",
            "--env", "ONTOP_HEALTHCHECK_QUERY=" + quote("ASK {}", safe=""),
        ]
        if (self.config_dir / "db-metadata.json").is_file():
            args += ["--env", "ONTOP_DB_METADATA_FILE=/opt/ontop/input/db-metadata.json"]
        args.append(self.image)
        try:
            created = self._docker(args, timeout=300).stdout.strip()
            if not re.fullmatch(r"[0-9a-f]{64}", created):
                raise OntopRuntimeError("Docker create did not return a container identifier")
            self.container_id = created
            self._docker(["start", self.container_id], timeout=60)
            deadline = time.monotonic() + timeout
            last_error = "No SPARQL response received"
            while time.monotonic() < deadline:
                state = self._owned_state()
                if state is None:
                    raise OntopRuntimeError("Ontop container disappeared during startup")
                phase = state["state"].get("Status")
                if phase in {"exited", "dead", "removing"}:
                    raise OntopRuntimeError(
                        f"Ontop container is {phase} with exit code {state['state'].get('ExitCode')}"
                    )
                try:
                    result = self._query("ASK {}", timeout=min(10, max(0.1, deadline - time.monotonic())))
                    # A valid false ASK result is still a successful response.
                    if "boolean" not in result:
                        raise OntopRuntimeError("Readiness ASK did not return a boolean result")
                    self._ready = True
                    tracked_files = ["mapping.obda", "ontology.ttl"]
                    if (self.config_dir / "db-metadata.json").is_file():
                        tracked_files.append("db-metadata.json")
                    manifest = {
                        "image": self.image, "image_id": state.get("image_id"),
                        "container_id": self.container_id,
                        "network": self.network, "base_url": self.base_url,
                        "readiness": "SPARQL ASK JSON received; mapped queries must be verified separately",
                        "files": {name: hashlib.sha256((self.config_dir / name).read_bytes()).hexdigest()
                                  for name in tracked_files},
                    }
                    (self.evidence_dir / f"{self.name}.endpoint.json").write_text(
                        self._safe(json.dumps(manifest, ensure_ascii=False, indent=2)), encoding="utf-8"
                    )
                    return self
                except OntopRuntimeError as exc:
                    last_error = self._safe(str(exc))
                    time.sleep(min(2, max(0, deadline - time.monotonic())))
            raise OntopRuntimeError(f"Ontop did not become ready within {timeout:g}s. Last response: {last_error}")
        except Exception as exc:
            self._ready = False
            self._capture_best_effort()
            log_path = self.evidence_dir / f"{self.name}.log"
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-6000:] if log_path.exists() else ""
            raise OntopRuntimeError(self._safe(
                f"Ontop startup failed: {exc}\nContainer log: {log_path.name}\n{tail}"
            )) from None
        finally:
            self._capture_best_effort()

    def query(self, sparql: str, *, timeout: float = 90) -> dict:
        if not self._ready:
            raise OntopRuntimeError("Call start() successfully before querying")
        try:
            return self._query(sparql, timeout=timeout)
        finally:
            self._capture_best_effort()

    def reformulate(self, sparql: str, *, timeout: float = 90) -> str:
        """Return Ontop's actual generated SQL, without executing it separately."""
        if not self._ready:
            raise OntopRuntimeError("Call start() successfully before reformulating")
        try:
            raw = self._request("/ontop/reformulate", sparql, accept="text/plain", timeout=timeout)
            result = raw.decode("utf-8", errors="strict").strip()
            if not result or result.lower().startswith(("<!doctype html", "<html")):
                raise OntopRuntimeError("The reformulation endpoint did not return SQL text")
            return self._safe(result)
        finally:
            self._capture_best_effort()

    def stop(self) -> None:
        """Remove only this instance's container, retaining its sanitized logs."""
        self._ready = False
        if not self._attempted or self._removed:
            return
        state = self._owned_state()
        if state is None:
            self._removed = True
            return
        try:
            self.capture_logs()
        finally:
            # Recheck ownership immediately before removing, then remove by ID.
            current = self._owned_state()
            if current is not None:
                self._docker(["rm", "--force", current["id"]], timeout=60)
            self._removed = True

