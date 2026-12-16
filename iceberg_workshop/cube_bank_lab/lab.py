"""Isolated, bounded Iceberg + Doris + Cube laboratories for notebooks 08/09.

No Docker, HTTP, port discovery, LLM call or signing secret disclosure occurs
in offline mode. Live success is recorded only after real service observations.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import tempfile
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

from polaris_stack.lab import LabHTTPError, PolarisLab, PORTS, http

from .auth import DemoAuthIssuer, MANAGERS
from .data import CURRENCY, PRODUCTS, SCHEMAS, SNAPSHOT_DATE, datasets, expected_metrics
from .models import DIMENSIONS, direct_metric_sql, render_model
from .startup import allocate_ports


class CubeHTTPError(RuntimeError):
    """Keep response bodies and tokens out of exceptions/notebook output."""
    def __init__(self, status):
        self.status = status
        super().__init__(f"Cube request failed with HTTP {status}; inspect the local service log")


def sql_literal(value, sql_type):
    if sql_type == "BIGINT":
        if type(value) is not int:
            raise ValueError("An integer is required")
        return str(value)
    if sql_type.startswith("DECIMAL"):
        number = Decimal(value)
        if not number.is_finite():
            raise ValueError("A finite decimal is required")
        return f"CAST('{number}' AS {sql_type})"
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError("A SQL string is required")
    quoted = "'" + value.replace("'", "''") + "'"
    return ("DATE " if sql_type == "DATE" else "") + quoted


def normalize_rows(rows, table):
    schema = SCHEMAS[table]
    result = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != {name for name, _ in schema}:
            raise AssertionError(f"Unexpected columns returned for {table}")
        item = {}
        for name, kind in schema:
            value = row[name]
            if kind == "BIGINT":
                if type(value) is int or isinstance(value, str) and re.fullmatch(r"-?\d+", value):
                    value = int(value)
                else:
                    raise AssertionError("A BIGINT was not returned exactly")
            elif kind.startswith("DECIMAL"):
                value = format(Decimal(str(value)), ".2f")
            else:
                value = str(value)
            item[name] = value
        result.append(item)
    key = schema[0][0]
    if len({row[key] for row in result}) != len(result):
        raise AssertionError(f"Duplicate source key in {table}")
    return sorted(result, key=lambda row: row[key])


def assert_metrics(actual, expected, prefix=""):
    if set(actual) != {prefix + key for key in expected}:
        raise AssertionError("Metric result has unexpected or missing members")
    for key, value in expected.items():
        observed = actual[prefix + key]
        if isinstance(observed, bool) or observed is None or Decimal(str(observed)) != Decimal(str(value)):
            raise AssertionError(f"Incorrect {prefix + key}: expected {value}, observed {observed}")


class BankLab:
    def __init__(self, live=False, restricted=False, run_id=None, output_dir=None):
        self.live, self.restricted = bool(live), bool(restricted)
        self.run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
        if not re.fullmatch(r"[a-z0-9_]{1,48}", self.run_id):
            raise ValueError("run_id must contain 1–48 lowercase letters, digits or underscores")
        self.folder = Path(__file__).resolve().parent
        number = "09" if self.restricted else "08"
        self.output_dir = (Path(output_dir) if output_dir else self.folder.parent / "outputs" / f"notebook{number}_{self.run_id}").resolve()
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.base_project = "ai-bank-base-" + self.run_id
        self.cube_project = "ai-bank-cube-" + self.run_id
        self.base = PolarisLab(live=self.live, run_id=self.run_id, output_dir=self.output_dir / "polaris")
        self.base.compose[3] = self.base_project
        self.base.config["project"] = self.base_project
        self.namespace = self.base.namespace
        self._ports = {name: default for name, (_, default) in PORTS.items()}
        self._ports["cube"] = 14100
        self._apply_ports(self._ports)
        self._api_secret, self._db_password = secrets.token_urlsafe(48), secrets.token_urlsafe(32)
        self._demo_passwords = {name: secrets.token_urlsafe(12) for name in MANAGERS}
        self._issuer = None
        self.db_user = "bank_" + hashlib.sha256(self.run_id.encode()).hexdigest()[:12]
        self._runtime = None
        self._env_file = None
        self._prepare_attempted = self._prepared = self._cube_attempted = self._cube_ready = False
        self._owns_base = self._owns_cube = self._closed = False
        self._seed_jobs = set()
        self._record("plan", self.plan())

    @property
    def cube_url(self):
        return f"http://127.0.0.1:{self._ports['cube']}"

    @property
    def issuer(self):
        if self._closed:
            raise RuntimeError("This lab was cleaned up; create a fresh BankLab")
        if self._issuer is None:
            self._issuer = DemoAuthIssuer(cube_url=self.cube_url, secret=self._api_secret,
                                          restricted=self.restricted, passwords=self._demo_passwords)
        return self._issuer

    @property
    def auth(self):
        return self.issuer

    def client_for(self, username=None):
        return self.issuer.session_for(username)

    def _apply_ports(self, ports):
        self._ports = dict(ports)
        self.base._port_env = {env: str(ports[name]) for name, (env, _) in PORTS.items()}
        for name in PORTS:
            if name not in {"kafka", "doris_mysql"}:
                self.base.config[name + "_url"] = f"http://127.0.0.1:{ports[name]}"
        self.base.config["kafka_bootstrap"] = f"127.0.0.1:{ports['kafka']}"
        self.base.config["doris_mysql"] = f"127.0.0.1:{ports['doris_mysql']}"
        self._issuer = None
        self.base._record("plan", self.base.plan())

    def _record(self, name, report):
        text = json.dumps(report, ensure_ascii=False, indent=2)
        for secret in (getattr(self, "_api_secret", None), getattr(self, "_db_password", None),
                       *getattr(self, "_demo_passwords", {}).values()):
            if secret and secret in text:
                raise RuntimeError("A credential was found in a public report")
        (self.output_dir / (name + ".json")).write_text(text, encoding="utf-8")
        return report

    def _skip(self, action):
        return {"status": "SKIPPED_LIVE", "action": action, "reason": "live=False; no Docker or network calls were made"}

    def plan(self):
        return {"status": "PLAN_ONLY", "live": self.live, "restricted": self.restricted,
                "run_id": self.run_id, "namespace": self.namespace,
                "base_project": self.base_project, "cube_project": self.cube_project,
                "cube_url": self.cube_url, "ports": self._ports,
                "versions": {"Cube Core": "1.8.39", **self.base.plan()["versions"]},
                "tables": {table: len(rows) for table, rows in datasets().items()},
                "products": list(PRODUCTS), "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY,
                "identity": "two server-authenticated branch managers" if self.restricted else "demo_all: no business row restriction",
                "source": "bounded Flink INSERT VALUES into six fresh Iceberg tables",
                "storage": "MinIO holds Iceberg files; Polaris supplies metadata; Doris reads data directly",
                "security": "verified JWT -> Cube view access_policy; private base cubes; no MCP post-filtering",
                "cleanup": "only this run's Compose projects; volumes are retained"}

    def datasets(self):
        return datasets()

    def _project_containers(self, project):
        raw = self._command(["docker", "ps", "-a", "-q", "--filter", "label=com.docker.compose.project=" + project],
                            "containers_" + project, 30)
        ids = raw.split()
        if any(not re.fullmatch(r"[0-9a-f]{12,64}", value) for value in ids):
            raise RuntimeError("Unexpected Docker container identifier")
        return ids

    def _redact(self, text):
        for value in (self._api_secret, self._db_password, *self._demo_passwords.values()):
            text = text.replace(value, "[redacted]")
        return text

    def _command(self, args, label, timeout):
        """Sanitize both the saved log and an error even if Docker echoes env."""
        try:
            return self._redact(self.base._command(args, label, timeout))
        except Exception as exc:
            raise RuntimeError(self._redact(str(exc))) from None
        finally:
            log = self.base.output_dir / (label + ".log")
            if log.is_file():
                content = log.read_text(encoding="utf-8", errors="replace")
                sanitized = self._redact(content)
                if sanitized != content:
                    log.write_text(sanitized, encoding="utf-8")

    def prepare(self, build=True):
        if not self.live:
            return self._skip("prepare")
        if self._prepare_attempted or self._closed:
            raise RuntimeError("prepare was already attempted. Run cleanup(), then create a fresh BankLab; do not resend INSERTs")
        # Refuse a collision before claiming ownership of an existing project.
        if self._project_containers(self.base_project) or self._project_containers(self.cube_project):
            raise RuntimeError("This run_id already owns containers. Use a new BankLab run_id")
        self._prepare_attempted = True
        report = allocate_ports(live=True, output_dir=self.output_dir)
        self._apply_ports(report["ports"])
        self._record("port_selection", report)
        self._record("plan", self.plan())
        self._owns_base = True  # a partially failed up still requires scoped cleanup
        self.base.start(build=build)
        self.base.wait_ready()
        self.base.bootstrap()
        session = self.base._new_session("batch")
        self.base.write_session = session
        session.execute("SET 'table.dml-sync' = 'true'")
        session.execute(f"CREATE DATABASE lake.{self.namespace}")
        source = datasets()
        for table, schema in SCHEMAS.items():
            qualified = f"lake.{self.namespace}.{table}"
            columns = ", ".join(f"{name} {kind}" for name, kind in schema)
            session.execute(f"CREATE TABLE {qualified} ({columns}) WITH ('format-version'='2', 'write.format.default'='parquet')")
            values = ",\n".join("(" + ", ".join(sql_literal(row[name], kind) for name, kind in schema) + ")" for row in source[table])
            inserted = session.execute(f"INSERT INTO {qualified} VALUES\n{values}", timeout=300)
            if inserted.get("job_id"):
                self._seed_jobs.add(inserted["job_id"])
        verified = {}
        self.base.doris_query("REFRESH CATALOG lake")
        for table, schema in SCHEMAS.items():
            qualified = f"lake.{self.namespace}.{table}"
            query = f"SELECT {', '.join(name for name, _ in schema)} FROM {qualified} ORDER BY {schema[0][0]}"
            expected = normalize_rows(source[table], table)
            flink = normalize_rows(session.execute(query, timeout=180)["rows"], table)
            self.base.doris_query(f"REFRESH TABLE {qualified}")
            doris = normalize_rows(self.base.doris_query(query), table)
            if flink != expected or doris != expected:
                raise AssertionError(f"Seed verification failed for {table}: Python/Flink/Doris differ")
            metadata = self.base._api("GET", f"/api/catalog/v1/{self.base.catalog}/namespaces/{self.namespace}/tables/{table}")
            snapshot = metadata.get("metadata", {}).get("current-snapshot-id")
            if not isinstance(snapshot, (str, int)) or str(snapshot) in {"-1", "0"}:
                raise AssertionError(f"No committed Iceberg snapshot for {table}")
            verified[table] = {"rows": len(expected), "snapshot_id": snapshot, "python_flink_doris_equal": True}
        session.close()
        self.base.write_session = None
        self._prepared = True
        return self._record("seed_verification", {"status": "LIVE_BANK_DATA_READY", "namespace": self.namespace, "tables": verified})

    def _create_runtime(self):
        model_dir = self.output_dir / "cube_model"
        model_dir.mkdir(parents=True, exist_ok=True)
        (model_dir / "bank.js").write_text(render_model(self.namespace), encoding="utf-8")
        self._runtime = tempfile.TemporaryDirectory(prefix="cube-bank-private-")
        self._env_file = Path(self._runtime.name) / "run.env"
        values = {"BANK_API_SECRET": self._api_secret, "BANK_DB_PASSWORD": self._db_password,
                  "BANK_DB_USER": self.db_user, "BANK_RESTRICTED": str(self.restricted).lower(),
                  "BANK_RUN_ID": self.run_id, "BANK_NAMESPACE": self.namespace,
                  "BANK_CUBE_PORT": str(self._ports["cube"]), "BANK_MODEL_DIR": model_dir.as_posix(),
                  "BANK_BASE_NETWORK": self.base_project + "_default"}
        if any("\n" in value or "\r" in value or "'" in value for value in values.values()):
            raise ValueError("The runtime path contains unsupported dotenv characters")
        self._env_file.write_text("\n".join(key + "='" + value + "'" for key, value in values.items()) + "\n", encoding="utf-8")
        try:
            self._env_file.chmod(0o600)
        except OSError:
            pass  # Windows ACLs are inherited from the user's private temp folder.
        # Compose shell variables override --env-file. Explicit subprocess values
        # pin this run without changing os.environ or any other notebook instance.
        self.base._port_env.update(values)

    def _cube_compose(self):
        if self._env_file is None:
            raise RuntimeError("No private Cube runtime environment exists")
        return ["docker", "compose", "--project-name", self.cube_project,
                "--env-file", str(self._env_file), "-f", str(self.folder / "compose.yaml")]

    def _cube_request(self, method, path, *, config=None, token=None, payload=None):
        if not self.live:
            raise RuntimeError("Internal HTTP execution is blocked in offline mode")
        headers = {"Authorization": config.token} if config is not None else {"Authorization": token} if token is not None else {}
        try:
            return http(method, self.cube_url + path, headers=headers, payload=payload, timeout=40)
        except LabHTTPError as exc:
            raise CubeHTTPError(exc.status) from None

    def start_cube(self):
        if not self.live:
            return self._skip("start_cube")
        if not self._prepared or self._closed:
            raise RuntimeError("Run prepare() successfully before start_cube()")
        if self._cube_attempted:
            raise RuntimeError("Cube startup was already attempted; cleanup and start a fresh lab after a failure")
        if self._project_containers(self.cube_project):
            raise RuntimeError("Cube project already exists; refusing to replace another run")
        self._cube_attempted = True
        try:
            self.base.doris_query(f"CREATE USER '{self.db_user}'@'%' IDENTIFIED BY '{self._db_password}'")
            for table in SCHEMAS:
                self.base.doris_query(f"GRANT SELECT_PRIV ON `lake`.`{self.namespace}`.`{table}` TO '{self.db_user}'@'%'")
        except Exception as exc:
            message = str(exc).replace(self._db_password, "[redacted]")
            raise RuntimeError("Could not create the namespace-scoped Doris reader: " + message) from None
        self._create_runtime()
        self._command(self._cube_compose() + ["config", "--quiet"], "bank_cube_config", 60)
        self._owns_cube = True
        self._command(self._cube_compose() + ["up", "-d", "--wait", "--wait-timeout", "240", "cube"], "bank_cube_start", 600)
        self._cube_request("GET", "/readyz")
        configs = [self.client_for(user) for user in MANAGERS] if self.restricted else [self.client_for()]
        for config in configs:
            metadata = self._cube_request("GET", "/cubejs-api/v1/meta", config=config)
            names = {item["name"] for item in metadata.get("cubes", [])}
            if names != set(PRODUCTS):
                raise AssertionError(f"The authorized catalog must expose only seven public views: {sorted(names)}")
        self._cube_ready = True
        return self._record("cube_readiness", {"status": "LIVE_CUBE_READY", "cube_url": self.cube_url,
                            "restricted": self.restricted, "public_views": list(PRODUCTS),
                            "private_base_cubes": [spec["base"] for spec in PRODUCTS.values()],
                            "doris_grants": "SELECT only on this run's six source tables"})

    def _load(self, config, query):
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            result = self._cube_request("POST", "/cubejs-api/v1/load", config=config,
                                        payload={"query": query, "cache": "no-cache"})
            if result.get("error") == "Continue wait":
                time.sleep(0.3)
                continue
            if result.get("error") or not isinstance(result.get("data"), list):
                raise RuntimeError("Cube rejected the semantic query or omitted data")
            return result["data"]
        raise TimeoutError("Cube verification exceeded 180 seconds")

    def _sql_evidence(self, config, query):
        response = self._cube_request("GET", "/cubejs-api/v1/sql?" + urlencode({"query": json.dumps(query)}), config=config)
        sql = response.get("sql", {}).get("sql")
        if not isinstance(sql, list) or len(sql) != 2 or not isinstance(sql[0], str) or not isinstance(sql[1], list):
            raise AssertionError("Cube did not return a SQL statement and parameter list")
        text, parameters = sql
        if config.restricted:
            # Require a predicate, not just a selected branch_id column. MySQL
            # driver keeps the actual branch value in a bound parameter.
            predicate = re.search(r"branch_id[`\"]?\s*=\s*\?", text, re.IGNORECASE)
            if not predicate or str(config.branch_id) not in {str(value) for value in parameters}:
                raise AssertionError("Generated SQL omitted the authenticated branch predicate")
        return {"statement": text, "parameters": parameters, "branch_scope_verified": config.restricted}

    def verify(self):
        if not self.live:
            return self._skip("verify")
        if not self._cube_ready or self._closed:
            raise RuntimeError("Run start_cube() successfully before verify()")
        configs = [self.client_for(user) for user in MANAGERS] if self.restricted else [self.client_for()]
        observations = {}
        for config in configs:
            expected = expected_metrics(config.branch_id)
            products = {}
            for product, metrics in expected.items():
                query = {"measures": [product + "." + key for key in metrics], "limit": 100}
                cube_rows = self._load(config, query)
                doris_rows = self.base.doris_query(direct_metric_sql(self.namespace, product, config.branch_id))
                if len(cube_rows) != 1 or len(doris_rows) != 1:
                    raise AssertionError("A totals query must return one row")
                assert_metrics(cube_rows[0], metrics, product + ".")
                assert_metrics(doris_rows[0], metrics)
                products[product] = {"query_without_user_filter": query, "expected": metrics,
                                     "cube": cube_rows[0], "doris": doris_rows[0], "equal": True}
            identities = {}
            for product in ("Customers", "Service", "Customer360"):
                query = {"measures": [product + "." + PRODUCTS[product]["measures"][0]],
                         "dimensions": [product + "." + member for member in ("customer_id", "branch_id", "representative_id", "manager_id")],
                         "order": {product + ".customer_id": "asc"}, "limit": 100}
                rows = self._load(config, query)
                observed = {(row[product + ".customer_id"], row[product + ".branch_id"], row[product + ".representative_id"], row[product + ".manager_id"]) for row in rows}
                allowed = {(info["customer_id"], info["branch_id"], info["representative_id"], manager)
                           for manager, info in MANAGERS.items() if config.branch_id is None or info["branch_id"] == config.branch_id}
                if observed != allowed or len(rows) != len(allowed):
                    raise AssertionError(f"{product} returned the wrong ownership rows")
                identities[product] = rows
            negatives = []
            if config.restricted:
                other = MANAGERS["manager_202" if config.branch_id == "101" else "manager_101"]
                for product in ("Service", "Customer360"):
                    for dimension, forbidden in (("customer_id", other["customer_id"]), ("branch_id", other["branch_id"])):
                        query = {"measures": [product + "." + PRODUCTS[product]["measures"][0]],
                                 "dimensions": [product + ".customer_id"],
                                 "filters": [{"member": product + "." + dimension, "operator": "equals", "values": [forbidden]}], "limit": 100}
                        if self._load(config, query) != []:
                            raise AssertionError("A conflicting user filter exposed another branch")
                        negatives.append({"product": product, "forbidden_filter": dimension, "returned_rows": 0})
            sql_query = {"measures": ["Customer360.total_deposits", "Customer360.service_event_count"], "limit": 100}
            evidence = self._sql_evidence(config, sql_query)
            # Query private cubes directly: hiding only their /meta listing is insufficient.
            for product, spec in PRODUCTS.items():
                try:
                    rows = self._load(config, {"measures": [spec["base"] + "." + spec["measures"][0]], "limit": 1})
                except (CubeHTTPError, RuntimeError):
                    pass
                else:
                    raise AssertionError(f"Private base cube was queryable: {spec['base']}")
            observations[config.principal] = {"identity": config.public_context(), "products": products,
                                             "ownership_rows": identities, "negative_filters": negatives,
                                             "sql_evidence": evidence, "private_cube_queries_rejected": True}
        auth_checks = {}
        for label, token in (("missing_token", None), ("forged_token", self._tampered_token(configs[0].token))):
            try:
                self._cube_request("GET", "/cubejs-api/v1/meta", token=token)
            except CubeHTTPError as exc:
                if exc.status not in {401, 403}:
                    raise AssertionError(f"{label} failed with {exc.status}, not an authentication rejection")
                auth_checks[label] = {"http_status": exc.status, "rejected": True}
            else:
                raise AssertionError(f"Cube accepted {label}")
        return self._record("verification", {"status": "LIVE_BANK_VERIFIED", "restricted": self.restricted,
                             "principals": observations, "authentication": auth_checks,
                             "no_model_calls": True, "authorization_layer": "Cube view access_policy; no Python row filtering"})

    @staticmethod
    def _tampered_token(token):
        header, body, signature = token.split(".")
        claims = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
        claims["branch_id"] = "202" if claims.get("branch_id") == "101" else "101"
        changed = base64.urlsafe_b64encode(json.dumps(claims, separators=(",", ":")).encode()).rstrip(b"=").decode()
        return header + "." + changed + "." + signature

    def cleanup(self):
        if not self.live:
            return self._skip("cleanup")
        if self._closed:
            return {"status": "LIVE_CLEANED_UP", "already_closed": True, "volumes_deleted": False}
        errors = []
        # Each command explicitly selects the unique project that this instance
        # created. No global docker prune, shared project stop, or volume deletion.
        if self._owns_cube:
            try:
                ids = self._project_containers(self.cube_project)
                if ids:
                    labels = self._command(["docker", "inspect", "--format", '{{index .Config.Labels "workshop.bank.run_id"}}', *ids], "cube_owner_check", 30)
                    if any(value != self.run_id for value in labels.splitlines()):
                        raise RuntimeError("Cube ownership label differs; refusing cleanup")
                self._command(self._cube_compose() + ["down", "--remove-orphans"], "bank_cube_down", 180)
                self._owns_cube = False
            except Exception as exc:
                errors.append(str(exc))
        if self._owns_base:
            try:
                # down cancels bounded jobs too, including an INSERT whose client
                # timed out before receiving its job id. This base is run-private.
                for session in (self.base.write_session, self.base.read_session):
                    if session:
                        try:
                            session.close()
                        except Exception:
                            pass  # the isolated services are stopped next
                self._command(self.base.compose + ["down", "--remove-orphans"], "bank_base_down", 240)
                self._owns_base = False
            except Exception as exc:
                errors.append(str(exc))
        if errors:
            message = "; ".join(errors)
            for secret in (self._api_secret, self._db_password):
                message = message.replace(secret, "[redacted]")
            raise RuntimeError("Cleanup incomplete: " + message)
        if self._runtime is not None:
            self._runtime.cleanup()
            self._runtime = None
        self._closed = True
        self._cube_ready = self._prepared = False
        return self._record("cleanup", {"status": "LIVE_CLEANED_UP", "base_project": self.base_project,
                            "cube_project": self.cube_project, "volumes_deleted": False,
                            "private_runtime_removed": True})
