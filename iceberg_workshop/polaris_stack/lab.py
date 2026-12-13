"""Notebook 05: Polaris + Kafka + Flink + Doris, using only the standard library.

No network or Docker calls occur at import or when ``live=False``. Live observations
are never replaced by simulated successes. Local credentials below are deliberately
public workshop credentials; this Compose stack publishes only localhost ports.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import shutil
import subprocess
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlsplit
from urllib.request import Request, urlopen

FIELDS = ("event_id", "ticket_id", "event_time_ms", "status", "priority")
VERSIONS = {"Polaris": "1.9.1", "PostgreSQL": "17.7", "Apache Doris": "4.1.5",
            "Flink": "1.20.3", "Iceberg Flink runtime": "1.9.2", "Kafka": "3.9.1",
            "MinIO source": "RELEASE.2025-10-15T17-29-55Z"}
PORTS = {"polaris": ("POLARIS_API_PORT", 18181), "health": ("POLARIS_HEALTH_PORT", 18182),
         "flink": ("POLARIS_FLINK_PORT", 18081), "gateway": ("POLARIS_GATEWAY_PORT", 18083),
         "doris": ("POLARIS_DORIS_HTTP_PORT", 18080),
         "doris_mysql": ("POLARIS_DORIS_MYSQL_PORT", 19030),
         "minio": ("POLARIS_MINIO_PORT", 19020),
         "minio_console": ("POLARIS_MINIO_CONSOLE_PORT", 19021),
         "kafka": ("POLARIS_KAFKA_PORT", 39092)}
DORIS_HTTP_ROW_LIMIT = 10000


def sample_batches():
    """Nine source events, two then five accepted events, as in notebook 02."""
    base = 1780308000000  # 2026-06-01T10:00:00Z
    def event(event_id, ticket_id, minute, status, priority):
        return dict(event_id=event_id, ticket_id=ticket_id,
                    event_time_ms=base + minute * 60000, status=status, priority=priority)
    return ([event("e1", 101, 0, "open", "low"), event("e2", 102, 3, " OPEN ", "HIGH"),
             event("excluded_closed", 103, 4, "closed", "high"),
             event("excluded_priority", 104, 5, "open", "urgent"),
             event("excluded_id", -1, 6, "open", "low")],
            [event("e3", 101, 2, "assigned", "high"), event("e4", 105, 6, "OPEN", " MeDiuM "),
             event("e5", 106, 7, "assigned", "high"), event(None, 107, 8, "open", "high")])


def expected_transform(records):
    output = []
    for row in records:
        status, priority = row["status"].strip().lower(), row["priority"].strip().lower()
        if (row["event_id"] is not None and row["ticket_id"] > 0 and row["event_time_ms"] is not None
                and status in {"open", "assigned"} and priority in {"low", "medium", "high"}):
            output.append({**row, "status": status, "priority": priority})
    return sorted(output, key=lambda row: row["event_id"])


def canonical_rows(rows):
    """Reject duplicates and malformed results instead of hiding them in a dict."""
    result = [{key: row[key] for key in FIELDS} for row in rows]
    ids = [row["event_id"] for row in result]
    if len(set(ids)) != len(ids):
        raise AssertionError(f"Duplicate event IDs in result: {ids}")
    return sorted(result, key=lambda row: row["event_id"])


def doris_result_rows(response, row_limit=DORIS_HTTP_ROW_LIMIT):
    """Decode the buffered Doris 4.1 HTTP result, rejecting ambiguous truncation.

    The API has a server-side row cap and does not return a continuation token.
    A result at the requested boundary cannot prove completeness, so it fails.
    Integer columns are normalized without passing BIGINT values through float.
    """
    if not isinstance(response, dict) or type(response.get("code")) is not int or response["code"] != 0:
        raise RuntimeError("Doris SQL failed: " + json.dumps(response, ensure_ascii=False)[:3000])
    result = response.get("data")
    if not isinstance(result, dict):
        raise RuntimeError("Doris SQL response omitted its result object")
    if result.get("type") == "exec_status":
        return []
    if result.get("type") != "result_set":
        raise RuntimeError(f"Unknown Doris SQL result type: {result.get('type')!r}")
    columns, rows = result.get("meta"), result.get("data")
    if (not isinstance(columns, list) or not isinstance(rows, list)
            or any(not isinstance(col, dict) or not isinstance(col.get("name"), str)
                   or not isinstance(col.get("type"), str) for col in columns)):
        raise RuntimeError("Doris SQL response has malformed result metadata")
    names = [col["name"] for col in columns]
    if len(set(names)) != len(names):
        raise RuntimeError("Doris SQL returned duplicate column names; use explicit aliases")
    if any(not isinstance(row, list) or len(row) != len(names) for row in rows):
        raise RuntimeError("Doris result fields do not match the returned columns")
    if len(rows) >= row_limit:
        raise RuntimeError(f"Doris HTTP result reached the {row_limit}-row limit; completeness cannot be verified")
    integer_types = {"TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT", "LARGEINT"}
    records = []
    for row in rows:
        record = {}
        for col, value in zip(columns, row):
            column_type = col["type"].upper().split("(", 1)[0].split()[0]
            if value is not None and column_type in integer_types:
                if type(value) is int or isinstance(value, str) and re.fullmatch(r"-?\d+", value):
                    value = int(value)
                else:
                    raise RuntimeError(f"Doris returned a non-integral value for {col['name']}")
            record[col["name"]] = value
        records.append(record)
    return records


class LabHTTPError(RuntimeError):
    def __init__(self, status, method, url, body):
        self.status = status
        self.body = body
        super().__init__(f"{method} {urlsplit(url).path}: HTTP {status}: {body[:1600]}")


def http(method, url, *, payload=None, data=None, headers=None, timeout=30, raw=False):
    headers = dict(headers or {})
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers.setdefault("Content-Type", "application/json")
    if isinstance(data, str):
        data = data.encode("utf-8")
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as response:
            content = response.read()
    except HTTPError as exc:
        raise LabHTTPError(exc.code, method, url, exc.read().decode("utf-8", "replace")) from None
    if raw:
        return content
    return json.loads(content) if content else {}


def same_service_url(base, returned, *, internal_host=None):
    """Follow pagination only inside the service that issued it."""
    target = urlsplit(urljoin(base.rstrip("/") + "/", returned))
    origin = urlsplit(base)
    if target.scheme not in {"http", "https"}:
        raise RuntimeError("Unsupported result URL scheme")
    if target.netloc == origin.netloc:
        return target.geturl()
    if internal_host and target.netloc == internal_host:
        return origin._replace(path=target.path, query=target.query, fragment="").geturl()
    raise RuntimeError(f"Result pagination changed service to {target.netloc!r}")


class SQLGateway:
    """Flink 1.20 SQL Gateway REST client, including all result pages."""
    def __init__(self, base_url):
        self.base_url, self.session_id = base_url, None

    def request(self, method, path, payload=None):
        result = http(method, same_service_url(self.base_url, path), payload=payload)
        if not isinstance(result, dict) or result.get("errors"):
            raise RuntimeError(f"Unexpected SQL Gateway response: {result!r}")
        return result

    def open(self, name, properties):
        result = self.request("POST", "/v1/sessions", {"sessionName": name, "properties": properties})
        self.session_id = result.get("sessionHandle")
        if not self.session_id:
            raise RuntimeError("Gateway omitted sessionHandle")
        return self.session_id

    def execute(self, sql, timeout=180):
        if not self.session_id:
            raise RuntimeError("Open the SQL Gateway session first")
        prefix = f"/v1/sessions/{self.session_id}"
        operation = self.request("POST", prefix + "/statements", {"statement": sql}).get("operationHandle")
        if not operation:
            raise RuntimeError("Gateway omitted operationHandle")
        op = f"{prefix}/operations/{operation}"
        next_result, rows, columns, job_id = op + "/result/0", [], [], None
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            status = self.request("GET", op + "/status").get("status")
            if status == "ERROR":
                raise RuntimeError(f"Flink SQL failed: {self.request('GET', op + '/result/0')}")
            if status in {"CANCELED", "CLOSED", "TIMEOUT"}:
                raise RuntimeError(f"Flink SQL operation ended with {status}")
            if status not in {"INITIALIZED", "PENDING", "RUNNING", "FINISHED"}:
                raise RuntimeError(f"Unknown SQL operation status: {status}")
            if status != "FINISHED":
                time.sleep(0.3)
                continue
            page = self.request("GET", next_result)
            kind = page.get("resultType")
            if kind == "NOT_READY":
                next_result = page.get("nextResultUri") or next_result
                time.sleep(0.3)
                continue
            if kind not in {"PAYLOAD", "EOS"}:
                raise RuntimeError(f"Unknown SQL result type: {page}")
            block = page.get("results", {})
            columns = block.get("columns") or columns
            rows.extend(block.get("data", []))
            job_id = page.get("jobID") or job_id
            if kind == "EOS":
                names = [col["name"] for col in columns]
                if any(not isinstance(row, dict) or not isinstance(row.get("fields"), list)
                       or len(row["fields"]) != len(names) for row in rows):
                    raise RuntimeError("SQL Gateway result fields do not match the returned columns")
                records = [dict(zip(names, row["fields"])) for row in rows]
                return {"rows": records, "job_id": job_id, "operation_id": operation}
            next_result = page.get("nextResultUri")
            if not next_result:
                raise RuntimeError("SQL PAYLOAD omitted nextResultUri")
        raise TimeoutError(f"Flink SQL exceeded {timeout}s; run lab.cleanup()")

    def close(self):
        if self.session_id:
            self.request("DELETE", f"/v1/sessions/{self.session_id}")
            self.session_id = None


class PolarisLab:
    def __init__(self, live=False, run_id=None, output_dir=None):
        self.live = bool(live)
        self.run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
        if not re.fullmatch(r"[a-z0-9_]{1,48}", self.run_id):
            raise ValueError("run_id must contain 1-48 lowercase letters, digits or underscores")
        self.folder = Path(__file__).resolve().parent
        self.output_dir = Path(output_dir) if output_dir else self.folder.parent / "outputs" / ("notebook05_" + self.run_id)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.namespace, self.topic, self.table = "lab_" + self.run_id, "polaris_tickets_" + self.run_id, "ticket_events"
        self.catalog, self.bucket = "workshop", "polaris-warehouse"
        # Keep Docker's published ports aligned with the URLs captured by this run,
        # even if another notebook later changes the process environment.
        self._port_env = {env: str(int(os.getenv(env, default))) for env, default in PORTS.values()}
        self.config = {name + "_url": "http://127.0.0.1:" + self._port_env[env]
                       for name, (env, default) in PORTS.items() if name not in {"kafka", "doris_mysql"}}
        self.config["kafka_bootstrap"] = "127.0.0.1:" + self._port_env["POLARIS_KAFKA_PORT"]
        self.config["doris_mysql"] = "127.0.0.1:" + self._port_env["POLARIS_DORIS_MYSQL_PORT"]
        self.config.update(project="ai-polaris-lab", catalog=self.catalog, namespace=self.namespace,
                           table=self.table, topic=self.topic, storage="s3://" + self.bucket + "/")
        self.compose = ["docker", "compose", "--project-name", "ai-polaris-lab", "-f", str(self.folder / "compose.yaml")]
        self.batch1, self.batch2 = sample_batches()
        self.expected1 = expected_transform(self.batch1)
        self.expected_all = expected_transform(self.batch1 + self.batch2)
        self.write_session = self.read_session = None
        self.job_id = None
        self._submission_attempted = False
        self._token_value = None
        self._token_until = 0
        self._sent = {}
        self._kafka_batches = {}
        self._comparisons = []
        self._history = self._rbac = None
        self._bootstrapped = False
        self._record("plan", self.plan())

    def _record(self, name, data):
        (self.output_dir / (name + ".json")).write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
        return data

    def _skip(self, action):
        return {"status": "SKIPPED_LIVE", "action": action,
                "reason": "live=False; no Docker or network calls were made"}

    def plan(self):
        return {"status": "PLAN_ONLY", "live": self.live, "run_id": self.run_id,
                "versions": VERSIONS, "config": self.config, "source_events": [5, 4],
                "expected_iceberg_rows": [2, 5], "query_engines": ["Flink SQL (batch)", "Apache Doris SQL"],
                "storage_credentials": "static local demo credentials; RBAC demonstration is at the catalog boundary",
                "persistence": "PostgreSQL catalog + separate MinIO/Kafka/Flink/Doris volumes",
                "doris_storage": "external Iceberg catalog; no copy into Doris internal tables"}

    def _command(self, args, label, timeout=120, input_text=None):
        if not self.live:
            raise RuntimeError("Internal command execution is blocked in offline mode")
        log = self.output_dir / (label + ".log")
        with log.open("w", encoding="utf-8") as out:
            p = subprocess.Popen(args, cwd=self.folder, stdout=out, stderr=subprocess.STDOUT,
                                 stdin=subprocess.PIPE if input_text is not None else subprocess.DEVNULL,
                                 text=True, encoding="utf-8", env={**os.environ, **self._port_env})
            try:
                if input_text is not None:
                    p.stdin.write(input_text)
                    p.stdin.close()
                started, next_notice = time.monotonic(), time.monotonic() + 15
                while p.poll() is None:
                    if time.monotonic() - started > timeout:
                        raise TimeoutError(f"{label} exceeded {timeout}s; see {log}")
                    if time.monotonic() >= next_notice:
                        print(f"{label}: {int(time.monotonic()-started)}s; log: {log.name}", flush=True)
                        next_notice = time.monotonic() + 15
                    time.sleep(0.4)
            finally:
                if p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(10)
                    except subprocess.TimeoutExpired:
                        p.kill()
                        p.wait(10)
        output = log.read_text(encoding="utf-8", errors="replace")
        if p.returncode:
            raise RuntimeError(f"{label} failed ({p.returncode}).\n{output[-4000:]}\nLog: {log}")
        return output

    def start(self, build=True):
        if not self.live:
            return self._skip("start")
        if not shutil.which("docker"):
            raise RuntimeError("Docker is not on PATH. Start Docker Desktop with Linux containers.")
        self._command(["docker", "version", "--format", "{{.Server.Version}}"], "docker_version", 30)
        self._command(self.compose + ["config", "--quiet"], "compose_config", 30)
        # Doris starts after its Polaris catalog exists (bootstrap()). Removing
        # this project's obsolete services also frees ports after a lab upgrade.
        args = self.compose + ["up", "-d", "--remove-orphans"] + (["--build"] if build else [])
        args += ["postgres", "polaris-bootstrap", "minio", "polaris", "kafka", "jobmanager", "taskmanager", "sqlgateway"]
        self._command(args, "compose_start", 2400)
        return {"status": "STARTED", "project": "ai-polaris-lab", "doris": "starts after catalog bootstrap"}

    def _wait_http(self, url, timeout=240):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            try:
                return http("GET", url)
            except (LabHTTPError, URLError, TimeoutError, OSError) as exc:
                last = str(exc)
            time.sleep(2)
        raise TimeoutError(f"Service not ready: {url}; last observation: {last}")

    def wait_ready(self):
        if not self.live:
            return self._skip("wait_ready")
        self._wait_http(self.config["health_url"] + "/q/health")
        # MinIO's ready endpoint returns an empty successful body.
        self._wait_http(self.config["minio_url"] + "/minio/health/ready")
        self._wait_http(self.config["gateway_url"] + "/v1/info")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            overview = self._wait_http(self.config["flink_url"] + "/overview", 30)
            if int(overview.get("slots-total", 0)) >= 2:
                break
            time.sleep(2)
        else:
            raise TimeoutError("Flink needs two task slots: one writer and one bounded reader")
        self._command(self.compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-broker-api-versions.sh",
                                      "--bootstrap-server", "kafka:9092"], "kafka_ready", 60)
        return self._record("readiness", {"status": "LIVE_READY", "flink_slots": overview["slots-total"]})

    def _token(self, credentials=None):
        if credentials is None and self._token_value and time.monotonic() < self._token_until:
            return self._token_value
        client, secret = credentials or ("root", "s3cr3t")
        result = http("POST", self.config["polaris_url"] + "/api/catalog/v1/oauth/tokens",
                      data=urlencode(dict(grant_type="client_credentials", client_id=client,
                                         client_secret=secret, scope="PRINCIPAL_ROLE:ALL")),
                      headers={"Content-Type": "application/x-www-form-urlencoded", "Polaris-Realm": "POLARIS"})
        token = result["access_token"]
        if credentials is None:
            self._token_value = token
            self._token_until = time.monotonic() + max(0, int(result.get("expires_in", 300)) - 30)
        return token

    def _api(self, method, path, payload=None, token=None):
        if not self.live:
            raise RuntimeError("Internal HTTP calls are blocked in offline mode")
        return http(method, self.config["polaris_url"] + path, payload=payload,
                    headers={"Authorization": "Bearer " + (token or self._token()), "Polaris-Realm": "POLARIS"})

    def _create_bucket(self):
        # Small, single S3 PUT signed with AWS Signature Version 4; no SDK needed.
        endpoint = self.config["minio_url"]
        now = datetime.now(timezone.utc)
        date, stamp = now.strftime("%Y%m%d"), now.strftime("%Y%m%dT%H%M%SZ")
        path, host = "/" + self.bucket, urlsplit(endpoint).netloc
        digest = hashlib.sha256(b"").hexdigest()
        header_text = f"host:{host}\nx-amz-content-sha256:{digest}\nx-amz-date:{stamp}\n"
        signed = "host;x-amz-content-sha256;x-amz-date"
        canonical = "\n".join(["PUT", path, "", header_text, signed, digest])
        scope = f"{date}/us-east-1/s3/aws4_request"
        to_sign = "\n".join(["AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(canonical.encode()).hexdigest()])
        key = ("AWS4" + "labpassword123").encode()
        for part in [date, "us-east-1", "s3", "aws4_request"]:
            key = hmac.new(key, part.encode(), hashlib.sha256).digest()
        signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
        try:
            http("PUT", endpoint + path, data=b"", raw=True, headers={
                "x-amz-content-sha256": digest, "x-amz-date": stamp,
                "Authorization": f"AWS4-HMAC-SHA256 Credential=labadmin/{scope}, SignedHeaders={signed}, Signature={signature}"})
        except LabHTTPError as exc:
            if not (exc.status == 409 and "BucketAlreadyOwnedByYou" in exc.body):
                raise

    def bootstrap(self):
        if not self.live:
            return self._skip("bootstrap")
        self._create_bucket()
        base = "/api/management/v1"
        payload = {"catalog": {"name": self.catalog, "type": "INTERNAL",
                   "properties": {"default-base-location": "s3://" + self.bucket + "/"},
                   "storageConfigInfo": {"storageType": "S3", "allowedLocations": ["s3://" + self.bucket + "/"],
                     "endpoint": "http://minio:9000", "endpointInternal": "http://minio:9000",
                     "pathStyleAccess": True, "region": "us-east-1", "stsUnavailable": True}}}
        try:
            existing = self._api("GET", base + "/catalogs/" + self.catalog)
        except LabHTTPError as exc:
            if exc.status != 404:
                raise
            self._api("POST", base + "/catalogs", payload)
        else:
            existing = existing.get("catalog", existing)
            if existing.get("properties", {}).get("default-base-location", "").rstrip("/") != ("s3://" + self.bucket):
                raise RuntimeError("Existing workshop catalog points elsewhere; refusing to modify it")
        self._api("PUT", base + f"/catalogs/{self.catalog}/catalog-roles/catalog_admin/grants",
                  {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}})
        self._api("PUT", base + f"/principal-roles/service_admin/catalog-roles/{self.catalog}",
                  {"catalogRole": {"name": "catalog_admin"}})
        # The image health check verifies both FE and BE, including registration.
        self._command(self.compose + ["up", "-d", "--wait", "--wait-timeout", "300", "doris"], "doris_start", 600)
        self._wait_http(self.config["doris_url"] + "/api/health", 60)
        frontends = self.doris_query("SHOW FRONTENDS")
        backends = self.doris_query("SHOW BACKENDS")
        alive_fe = [row for row in frontends if str(row.get("Alive")).lower() in {"true", "1"}
                    and str(row.get("Join")).lower() in {"true", "1"}]
        alive_be = [row for row in backends if str(row.get("Alive")).lower() in {"true", "1"}]
        if len(alive_fe) != 1 or len(alive_be) != 1:
            raise RuntimeError(f"Doris requires one joined live FE and one live BE: {frontends!r}; {backends!r}")
        self.doris_query(self.sql_plan()["doris_catalog"])
        properties = {row["Key"]: row["Value"] for row in self.doris_query("SHOW CATALOG lake")}
        required = {"type": "iceberg", "iceberg.catalog.type": "rest", "warehouse": self.catalog,
                    "iceberg.rest.uri": "http://polaris:8181/api/catalog", "s3.endpoint": "http://minio:9000"}
        if any(properties.get(key) != value for key, value in required.items()):
            raise RuntimeError("Existing Doris lake catalog has different connection settings; refusing to replace it")
        self.doris_query("REFRESH CATALOG lake")
        self._bootstrapped = True
        return self._record("bootstrap", {"status": "LIVE_BOOTSTRAPPED", "catalog": self.catalog,
                                           "bucket": self.bucket, "persistence": "PostgreSQL", "credential_vending": False,
                                           "doris": {"alive_frontends": len(alive_fe), "alive_backends": len(alive_be),
                                                     "catalog": "lake", "storage": "external Iceberg on MinIO"}})

    def sql_plan(self):
        catalog = """CREATE CATALOG lake WITH (
 'type'='iceberg', 'catalog-type'='rest',
 'uri'='http://polaris:8181/api/catalog', 'warehouse'='workshop',
 'credential'='root:s3cr3t', 'scope'='PRINCIPAL_ROLE:ALL',
 'oauth2-server-uri'='http://polaris:8181/api/catalog/v1/oauth/tokens',
 'header.Polaris-Realm'='POLARIS',
 'io-impl'='org.apache.iceberg.aws.s3.S3FileIO',
 's3.endpoint'='http://minio:9000', 's3.path-style-access'='true',
 's3.access-key-id'='labadmin', 's3.secret-access-key'='labpassword123',
 'client.region'='us-east-1', 'cache-enabled'='false'
)"""
        source = f"""CREATE TEMPORARY TABLE raw_tickets (
 event_id STRING, ticket_id BIGINT, event_time_ms BIGINT, status STRING, priority STRING
) WITH ('connector'='kafka', 'topic'='{self.topic}',
 'properties.bootstrap.servers'='kafka:9092', 'properties.group.id'='polaris_{self.run_id}',
 'scan.startup.mode'='earliest-offset', 'format'='json',
 'json.fail-on-missing-field'='true', 'json.ignore-parse-errors'='false')"""
        table = f"lake.{self.namespace}.{self.table}"
        sink = f"""CREATE TABLE {table} (
 event_id STRING, ticket_id BIGINT, event_time_ms BIGINT, status STRING, priority STRING
) WITH ('format-version'='2', 'write.format.default'='parquet', 'write.parquet.compression-codec'='zstd')"""
        insert = f"""INSERT INTO {table}
SELECT event_id, ticket_id, event_time_ms, LOWER(TRIM(status)), LOWER(TRIM(priority))
FROM raw_tickets
WHERE event_id IS NOT NULL AND ticket_id > 0 AND event_time_ms IS NOT NULL
 AND LOWER(TRIM(status)) IN ('open','assigned')
 AND LOWER(TRIM(priority)) IN ('low','medium','high')"""
        query = f"SELECT {', '.join(FIELDS)} FROM {table} ORDER BY event_id"
        return {"catalog": catalog, "namespace": f"CREATE DATABASE lake.{self.namespace}",
                "source": source, "sink": sink, "insert": insert,
                "query": query, "doris_query": query,
                "doris_catalog": (self.folder / "doris" / "catalog.sql").read_text(encoding="utf-8")}

    def _new_session(self, mode):
        session = SQLGateway(self.config["gateway_url"])
        props = {"execution.target": "remote", "rest.address": "jobmanager", "rest.port": "8081",
                 "execution.runtime-mode": mode, "parallelism.default": "1", "table.dml-sync": "false",
                 "pipeline.name": "polaris_" + self.run_id + "_" + mode,
                 "table.local-time-zone": "UTC", "execution.checkpointing.interval": "10s",
                 "execution.checkpointing.mode": "EXACTLY_ONCE", "execution.checkpointing.timeout": "60s",
                 "execution.checkpointing.max-concurrent-checkpoints": "1",
                 "state.checkpoint-storage": "filesystem", "state.checkpoints.dir": "file:///opt/flink/var/checkpoints"}
        session.open("polaris-" + mode + "-" + self.run_id, props)
        try:
            session.execute(self.sql_plan()["catalog"])
        except BaseException:
            session.close()
            raise
        return session

    def create_pipeline(self):
        if not self.live:
            return self._skip("create_pipeline")
        if not self._bootstrapped:
            raise RuntimeError("Run bootstrap() first")
        if self.job_id or self.write_session:
            raise RuntimeError("Pipeline creation was already attempted; clean up and use a new run_id")
        self._command(self.compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                     "--bootstrap-server", "kafka:9092", "--create", "--topic", self.topic,
                     "--partitions", "1", "--replication-factor", "1"], "topic_create", 90)
        self.write_session = self._new_session("streaming")
        sql = self.sql_plan()
        for name in ["namespace", "source", "sink"]:
            self.write_session.execute(sql[name])
        self.read_session = self._new_session("batch")
        self._submission_attempted = True
        result = self.write_session.execute(sql["insert"])
        self.job_id = result["job_id"]
        if not self.job_id and result["rows"]:
            self.job_id = next((value for key, value in result["rows"][0].items()
                                if key.lower().replace(" ", "") in {"jobid", "job_id"}), None)
        if not isinstance(self.job_id, str) or not re.fullmatch(r"[a-f0-9]{32}", self.job_id):
            raise RuntimeError(f"INSERT returned no job id: {result}")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            state = self._job_state()
            if state == "RUNNING":
                break
            time.sleep(1)
        else:
            raise TimeoutError("Flink streaming job never reached RUNNING")
        return self._record("pipeline", {"status": "LIVE_RUNNING", "job_id": self.job_id,
            "table": f"{self.catalog}.{self.namespace}.{self.table}", "topic": self.topic,
            "flink_ui": self.config["flink_url"] + "/#/job/" + self.job_id + "/overview"})

    def _job_state(self):
        result = http("GET", self.config["flink_url"] + "/jobs/" + self.job_id)
        state = result.get("state")
        if state in {"FAILED", "CANCELED", "FINISHED", "SUSPENDED"}:
            details = http("GET", self.config["flink_url"] + f"/jobs/{self.job_id}/exceptions")
            raise RuntimeError(f"Streaming job is {state}: {json.dumps(details)[:2500]}")
        return state

    def _kafka_end_offset(self, label):
        output = self._command(self.compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server", "kafka:9092", "--topic", self.topic, "--time", "-1"], label, 45)
        found = re.findall(r"^" + re.escape(self.topic) + r":0:(\d+)\s*$", output, re.MULTILINE)
        if len(found) != 1:
            raise RuntimeError("Expected one Kafka partition-0 end offset; see " + label + ".log")
        return int(found[0])

    def publish_batch(self, name):
        if not self.live:
            return self._skip("publish_" + name)
        if name not in {"batch1", "batch2"}:
            raise ValueError("Choose batch1 or batch2")
        if not self.job_id:
            raise RuntimeError("Run create_pipeline() first")
        if name in self._sent:
            raise RuntimeError(f"{name} was already attempted ({self._sent[name]}). Do not resend; use a fresh run.")
        records = self.batch1 if name == "batch1" else self.batch2
        payload = "\n".join(json.dumps(row) for row in records) + "\n"
        before = self._kafka_end_offset("offset_before_" + name)
        expected_before = 0 if name == "batch1" else len(self.batch1)
        if before != expected_before:
            raise RuntimeError(f"Unexpected Kafka offset {before}; expected {expected_before}. Use a new run; no messages sent.")
        self._sent[name] = "ATTEMPTED_OR_UNCERTAIN"
        self._record("sent_batches", self._sent)
        self._command(self.compose + ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", self.topic,
            "--producer-property", "acks=all", "--producer-property", "enable.idempotence=true",
            "--producer-property", "delivery.timeout.ms=30000", "--producer-property", "request.timeout.ms=10000"],
            "publish_" + name, 90, payload)
        after = self._kafka_end_offset("offset_after_" + name)
        if after != before + len(records):
            raise RuntimeError(f"Kafka append uncertain: offset moved {before}->{after}, expected {before+len(records)}. Do not resend.")
        self._sent[name] = "KAFKA_OFFSETS_VERIFIED_PENDING_TABLE_VERIFICATION"
        self._kafka_batches[name] = {"status": self._sent[name], "batch": name, "source_records": len(records),
                                     "start_offset": before, "end_offset": after,
                                     "note": "Kafka append verified; transformed Iceberg data is checked by compare_engines()"}
        self._record("sent_batches", self._sent)
        self._record("kafka_delivery", self._kafka_batches)
        return self._kafka_batches[name]

    def doris_query(self, sql, timeout=180):
        """Execute one SQL statement via Doris FE's buffered HTTP API.

        The HTTP request has a bounded client timeout; transport failures do not
        imply that a submitted server-side statement was cancelled.
        """
        if not self.live:
            raise RuntimeError("doris_query is a live operation; use sql_plan() offline")
        headers = {"Authorization": "Basic " + base64.b64encode(b"root:").decode("ascii"),
                   "X-Doris-Stream": "false"}
        response = http("POST", self.config["doris_url"] + "/api/query/default_cluster/information_schema",
                        payload={"stmt": sql, "is_sync": True, "limit": DORIS_HTTP_ROW_LIMIT},
                        headers=headers, timeout=timeout)
        return doris_result_rows(response)

    def _refresh_doris_table(self):
        self.doris_query(f"REFRESH TABLE lake.{self.namespace}.{self.table}")

    def inspect_table(self):
        if not self.live:
            return self._skip("inspect_table")
        result = self._api("GET", f"/api/catalog/v1/{self.catalog}/namespaces/{self.namespace}/tables/{self.table}")
        metadata = result["metadata"]
        return {"status": "LIVE_OBSERVED", "table_uuid": metadata["table-uuid"],
                "metadata_location": result.get("metadata-location"), "location": metadata["location"],
                "format_version": metadata["format-version"],
                "snapshot_id": metadata.get("current-snapshot-id"),
                "snapshots": metadata.get("snapshots", []), "schemas": metadata.get("schemas", []),
                "partition_specs": metadata.get("partition-specs", []), "properties": metadata.get("properties", {})}

    def compare_engines(self, expected_rows, previous_snapshot=None, timeout=240):
        if not self.live:
            return self._skip("compare_engines")
        expected = canonical_rows(expected_rows)
        deadline, last = time.monotonic() + timeout, None
        query = self.sql_plan()["query"]
        while time.monotonic() < deadline:
            self._job_state()
            self._refresh_doris_table()
            doris = canonical_rows(self.doris_query(query))
            meta = self.inspect_table()
            if meta["format_version"] != 2:
                raise AssertionError("This exercise requires Iceberg format-version=2")
            checkpoints = http("GET", self.config["flink_url"] + f"/jobs/{self.job_id}/checkpoints")
            completed = int(checkpoints.get("counts", {}).get("completed", 0))
            last = {"rows": len(doris), "snapshot_id": meta["snapshot_id"], "completed_checkpoints": completed}
            if doris == expected and meta["snapshot_id"] and meta["snapshot_id"] != previous_snapshot and completed > 0:
                flink = canonical_rows(self.read_session.execute(query)["rows"])
                if flink != expected:
                    raise AssertionError(f"Flink and expected rows differ: {flink!r} != {expected!r}")
                result = {"status": "LIVE_TWO_ENGINES_VERIFIED", "flink_rows": flink, "doris_rows": doris,
                          "snapshot_id": meta["snapshot_id"], "table_uuid": meta["table_uuid"],
                          "metadata_location": meta["metadata_location"], "completed_checkpoints": completed}
                self._comparisons.append(result)
                return self._record("comparison_" + str(len(self._comparisons)), result)
            if any(row not in expected for row in doris):
                raise AssertionError(f"Unexpected committed data: {doris!r}")
            time.sleep(2)
        raise TimeoutError(f"Exact data not committed after {timeout}s; last observation: {last}")

    def time_travel(self, snapshot_id, expected_rows):
        if not self.live:
            return self._skip("time_travel")
        snapshot_id = int(snapshot_id)
        sql = f"SELECT {', '.join(FIELDS)} FROM lake.{self.namespace}.{self.table} FOR VERSION AS OF {snapshot_id} ORDER BY event_id"
        self._refresh_doris_table()
        rows = canonical_rows(self.doris_query(sql))
        if rows != canonical_rows(expected_rows):
            raise AssertionError("Historical snapshot rows differ from the expected first batch")
        self._history = {"status": "LIVE_TIME_TRAVEL_VERIFIED", "snapshot_id": snapshot_id, "doris_rows": rows}
        return self._record("time_travel", self._history)

    def check_readonly(self):
        if not self.live:
            return self._skip("check_readonly")
        base = "/api/management/v1"
        principal = "reader_" + self.run_id
        principal_role, catalog_role = "pr_" + self.run_id, "cr_" + self.run_id
        created = self._api("POST", base + "/principals",
                            {"principal": {"name": principal, "properties": {}}, "credentialRotationRequired": False})
        creds = created["credentials"]
        self._api("POST", base + "/principal-roles", {"principalRole": {"name": principal_role, "properties": {}}})
        self._api("POST", base + f"/catalogs/{self.catalog}/catalog-roles",
                  {"catalogRole": {"name": catalog_role, "properties": {}}})
        for privilege in ["CATALOG_READ_PROPERTIES", "CATALOG_READ_CONFIG", "NAMESPACE_LIST", "NAMESPACE_READ_PROPERTIES", "TABLE_LIST", "TABLE_READ_PROPERTIES", "TABLE_READ_DATA"]:
            self._api("PUT", base + f"/catalogs/{self.catalog}/catalog-roles/{catalog_role}/grants",
                      {"grant": {"type": "catalog", "privilege": privilege}})
        self._api("PUT", base + f"/principals/{principal}/principal-roles", {"principalRole": {"name": principal_role}})
        self._api("PUT", base + f"/principal-roles/{principal_role}/catalog-roles/{self.catalog}",
                  {"catalogRole": {"name": catalog_role}})
        token = self._token((creds["clientId"], creds["clientSecret"]))
        table_path = f"/api/catalog/v1/{self.catalog}/namespaces/{self.namespace}/tables/{self.table}"
        loaded = self._api("GET", table_path, token=token)
        before_probe = loaded["metadata"].get("properties", {}).get("rbac_probe")
        try:
            self._api("POST", table_path, {"requirements": [],
                      "updates": [{"action": "set-properties", "updates": {"rbac_probe": "must_be_denied"}}]}, token=token)
        except LabHTTPError as exc:
            if exc.status != 403:
                raise AssertionError(f"Expected authorization denial403, received{exc.status}; this is not a passing RBAC test") from exc
            status = exc.status
        else:
            raise AssertionError("READ-ONLY WRITE WAS ALLOWED: RBAC demonstration failed")
        current = self.inspect_table()
        if current.get("properties", {}).get("rbac_probe") != before_probe:
            raise AssertionError("Table property changed during the denied read-only update")
        self._rbac = {"status": "LIVE_CATALOG_RBAC_VERIFIED", "principal": principal,
                      "table_load_http": 200, "table_update_http": status,
                      "scope": "catalog API only; demo engines use static MinIO credentials; no claim of storage isolation"}
        return self._record("rbac", self._rbac)

    def report(self):
        if not self.live:
            result = {"status": "LIVE_INTEGRATION_SKIPPED", "run_id": self.run_id,
                      "reason": "Offline notebook execution does not test Docker or the engines", "plan": self.plan()}
        else:
            verified = (len(self._comparisons) >= 2 and self._history is not None and self._rbac is not None
                        and self._comparisons[0]["snapshot_id"] != self._comparisons[-1]["snapshot_id"]
                        and self._comparisons[0]["doris_rows"] == self.expected1
                        and self._comparisons[-1]["doris_rows"] == self.expected_all
                        and self._comparisons[0]["flink_rows"] == self.expected1
                        and self._comparisons[-1]["flink_rows"] == self.expected_all
                        and self._history["snapshot_id"] == self._comparisons[0]["snapshot_id"]
                        and self._history["doris_rows"] == self.expected1
                        and self._kafka_batches.get("batch1", {}).get("end_offset") == len(self.batch1)
                        and self._kafka_batches.get("batch2", {}).get("end_offset") == len(self.batch1) + len(self.batch2))
            result = {"status": "LIVE_INTEGRATION_VERIFIED" if verified else "LIVE_INCOMPLETE",
                      "run_id": self.run_id, "versions": VERSIONS, "topic": self.topic,
                      "namespace": self.namespace, "job_id": self.job_id,
                      "comparisons": self._comparisons, "kafka_delivery": self._kafka_batches,
                      "time_travel": self._history, "rbac": self._rbac}
        return self._record("run_report", result)

    def diagnostics(self):
        if not self.live:
            return self._skip("diagnostics")
        observations = {}
        for label, args in [("compose_ps", ["ps", "--all"]), ("compose_logs", ["logs", "--no-color", "--tail", "150"])]:
            try:
                self._command(self.compose + args, label, 90)
                observations[label] = str(self.output_dir / (label + ".log"))
            except Exception as exc:
                observations[label] = str(exc)
        # The all-in-one container's console does not include every BE message.
        # Compose cp also works after a crashed container has stopped.
        for role in ["fe", "be"]:
            label = "doris_" + role + "_logs"
            target = (self.output_dir / label).resolve()
            target.mkdir(exist_ok=True)
            try:
                self._command(self.compose + ["cp", f"doris:/opt/apache-doris/{role}/log/.", str(target)], label, 90)
                observations[label] = str(target)
            except Exception as exc:
                observations[label] = str(exc)
        return observations

    def cleanup(self, stop_stack=False):
        if not self.live:
            return self._skip("cleanup")
        errors = []
        if self._submission_attempted and not self.job_id:
            try:
                jobs = http("GET", self.config["flink_url"] + "/jobs/overview").get("jobs", [])
                own = [job for job in jobs if job.get("name") == "polaris_" + self.run_id + "_streaming"]
                if len(own) > 1:
                    raise RuntimeError("Several jobs have this run identifier; inspect the Flink UI")
                if own:
                    self.job_id = own[0]["jid"]
            except Exception as exc:
                errors.append("Could not discover an uncertain submission: " + str(exc))
        if self.job_id:
            try:
                url = self.config["flink_url"] + "/jobs/" + self.job_id
                state = http("GET", url).get("state")
                if state not in {"CANCELED", "FINISHED", "FAILED", "SUSPENDED"}:
                    http("PATCH", url + "?mode=cancel")
                    deadline = time.monotonic() + 90
                    while time.monotonic() < deadline:
                        state = http("GET", url).get("state")
                        if state == "CANCELED":
                            break
                        time.sleep(1)
                    else:
                        raise TimeoutError("Cancellation not confirmed for " + self.job_id)
                self.job_id = None
            except Exception as exc:
                errors.append(str(exc))
        for session in [self.write_session, self.read_session]:
            if session:
                try:
                    session.close()
                except Exception as exc:
                    errors.append(str(exc))
        if stop_stack:
            try:
                self._command(self.compose + ["stop"], "compose_stop", 180)
            except Exception as exc:
                errors.append(str(exc))
        if errors:
            raise RuntimeError("Cleanup incomplete: " + "; ".join(errors))
        return {"status": "LIVE_CLEANED_UP", "stack_stopped": stop_stack, "volumes_deleted": False}
