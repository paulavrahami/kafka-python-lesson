"""Run an actual, isolated Ontop -> Doris -> Iceberg compatibility experiment.

The default is a plan only.  --live starts the existing disposable BankLab,
loads the original six tables with Flink, and executes HTTP SPARQL queries.
No Cube, LLM, RDF materialization, production data or user credentials are used.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import traceback
from decimal import Decimal
from pathlib import Path

from cube_bank_lab.data import CURRENCY, SCHEMAS, SNAPSHOT_DATE, datasets
from cube_bank_lab.lab import BankLab, sql_literal
from .cases import build_cases
from .mapping import build_mapping
from .runtime import OntopEndpoint

HERE = Path(__file__).resolve().parent
IMAGE = "ontop/ontop:5.5.0"
METADATA_MODES = {"external_explicit_metadata", "external_explicit_metadata_doris_types"}
DORIS_TYPES_MODE = "external_explicit_metadata_doris_types"
EMPTY_ONTOLOGY = '@prefix owl: <http://www.w3.org/2002/07/owl#> .\n<urn:bank-poc:no-inference> a owl:Ontology .\n'


def normalize(rows, case):
    expected_keys = set(case["expected"][0])
    result = []
    for row in rows:
        if set(row) != expected_keys:
            raise AssertionError(f"Column mismatch: {sorted(row)} != {sorted(expected_keys)}")
        item = {}
        for key, value in row.items():
            if value is None or isinstance(value, bool):
                raise AssertionError(f"Unexpected null/bool in {key}")
            if key in case["decimal_columns"]:
                amount = Decimal(str(value))
                if not amount.is_finite() or amount != amount.quantize(Decimal('0.01')):
                    raise AssertionError(f"Invalid money precision in {key}: {value}")
                item[key] = format(amount, ".2f")
            elif key in case["integer_columns"]:
                number = Decimal(str(value))
                if not number.is_finite() or number != number.to_integral_value():
                    raise AssertionError(f"Expected exact integer in {key}: {value}")
                item[key] = int(number)
            else:
                item[key] = str(value)
        result.append(item)
    return sorted(result, key=lambda row: json.dumps(row, sort_keys=True))


def sparql_rows(payload, case):
    if not isinstance(payload, dict) or not isinstance(payload.get("results", {}).get("bindings"), list):
        raise AssertionError("Expected SPARQL SELECT results JSON")
    rows = []
    for binding in payload["results"]["bindings"]:
        row = {}
        for key, item in binding.items():
            if not isinstance(item, dict) or "value" not in item:
                raise AssertionError("Malformed SPARQL binding")
            if item.get("type") != "literal":
                raise AssertionError(f"Expected a scalar RDF literal for {key}")
            datatype = item.get("datatype")
            if datatype is None and item.get("type") == "literal" and not item.get("xml:lang"):
                datatype = "http://www.w3.org/2001/XMLSchema#string"
            expected_type = case["expected_datatypes"].get(key)
            if key in case["decimal_columns"]:
                expected_type = "http://www.w3.org/2001/XMLSchema#decimal"
            elif key in case["integer_columns"]:
                expected_type = "http://www.w3.org/2001/XMLSchema#integer"
            if expected_type is not None and datatype != expected_type:
                raise AssertionError(f"Incorrect RDF datatype for {key}: {datatype}")
            row[key] = item["value"]
        rows.append(row)
    return rows


class Experiment:
    def __init__(self, args):
        self.args = args
        self.output = args.output_dir.resolve()
        self.output.mkdir(parents=True, exist_ok=True)
        self.lab = BankLab(live=args.live, restricted=False, run_id=args.run_id,
                           output_dir=self.output / "bank_source")
        self.ep = None
        self.endpoints = []
        self.reader_created = False
        self.view_database = None
        self.private = tempfile.TemporaryDirectory(prefix="ontop-bank-private-")
        self.private_dir = Path(self.private.name)
        self.report = {
            "status": "PLANNED", "run_id": self.lab.run_id,
            "namespace": self.lab.namespace, "source_commit": os.getenv("GITHUB_SHA"),
            "ontop_image": IMAGE, "mysql_connector_j": "8.4.0",
            "source_versions": self.lab.base.plan()["versions"],
            "source": "Original cube_bank_lab.data fixtures, Flink -> Iceberg / Polaris / MinIO -> Doris",
            "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY,
            "source_tables": {key: len(rows) for key, rows in datasets().items()},
            "cube_used": False, "llm_used": False, "rdf_data_materialized": False,
            "security_scope": "SELECT-only technical database reader; branch-manager authentication and RLS are not implemented by this experiment",
            "modes": [], "inference_negative_controls": [], "live_source_change": None,
        }
        self.save_report()

    def redact(self, value):
        return self.lab._redact(str(value))

    def write_json(self, path, value):
        encoded = json.dumps(value, ensure_ascii=False, indent=2, default=str)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(self.redact(encoded), encoding="utf-8")

    def save_report(self):
        self.write_json(self.output / "report.json", self.report)

    def command(self, args, label, timeout=180, check=True):
        result = subprocess.run(args, capture_output=True, text=True, encoding="utf-8",
                                errors="replace", timeout=timeout)
        output = self.redact(result.stdout + result.stderr)
        (self.output / (label + ".log")).write_text(output, encoding="utf-8")
        if check and result.returncode:
            raise RuntimeError(f"{label} failed with exit {result.returncode}: {output[-8000:]}")
        return result.stdout

    def connection_properties(self, host, port, database, doris_types=False):
        return (f"jdbc.url=jdbc:mysql://{host}:{port}/{database}?useSSL=false&serverTimezone=UTC"
                "&useCursorFetch=true&readOnlyPropagatesToServer=false&connectTimeout=10000&socketTimeout=60000\n"
                f"jdbc.user={self.lab.db_user}\njdbc.password={self.lab._db_password}\n"
                "jdbc.driver=com.mysql.cj.jdbc.Driver\n"
                + ("it.unibz.inf.ontop.model.type.DBTypeFactory=workshop.ontop.DorisDBTypeFactory\n"
                   if doris_types else ""))

    def prepare_reader(self):
        self.lab.base.doris_query(
            f"CREATE USER '{self.lab.db_user}'@'%' IDENTIFIED BY '{self.lab._db_password}'")
        self.reader_created = True
        for table in SCHEMAS:
            self.lab.base.doris_query(
                f"GRANT SELECT_PRIV ON `lake`.`{self.lab.namespace}`.`{table}` TO '{self.lab.db_user}'@'%'")

    def export_jdbc_metadata(self):
        jdbc = sorted(self.args.jdbc_dir.glob("mysql-connector-j-8.4.0.jar"))
        if len(jdbc) != 1:
            raise RuntimeError("Run download_jdbc first; expected exactly one pinned Connector/J 8.4.0")
        local = self.private_dir / "metadata.properties"
        local.write_text(self.connection_properties("127.0.0.1", self.lab._ports["doris_mysql"], "information_schema"), encoding="utf-8")
        destination = self.output / "jdbc_metadata.json"
        self.command(["java", "-cp", str(jdbc[0].resolve()), str(HERE / "JdbcMetadata.java"),
                      str(local), self.lab.namespace, str(destination)], "jdbc_metadata_probe")
        parsed = json.loads(destination.read_text(encoding="utf-8"))
        if len(parsed.get("relations", [])) != len(SCHEMAS):
            raise AssertionError("JDBC metadata must describe all six real source tables")
        self.report["jdbc_metadata_export"] = {"status": "PASSED", "relations": len(parsed["relations"]),
                                                  "file": destination.name}
        return destination

    def create_views(self):
        name = "ontop_" + hashlib.sha256(self.lab.run_id.encode()).hexdigest()[:16]
        self.lab.base.doris_query(f"CREATE DATABASE `internal`.`{name}`")
        self.view_database = name
        definitions = {}
        for table, schema in SCHEMAS.items():
            columns = ", ".join("`" + column + "`" for column, _ in schema)
            sql = (f"CREATE VIEW `internal`.`{name}`.`{table}` AS SELECT {columns} "
                   f"FROM `lake`.`{self.lab.namespace}`.`{table}`")
            self.lab.base.doris_query(sql)
            self.lab.base.doris_query(f"GRANT SELECT_PRIV ON `internal`.`{name}`.`{table}` TO '{self.lab.db_user}'@'%'")
            definitions[table] = sql
        self.write_json(self.output / "internal_view_definitions.json", definitions)
        return name

    def start_endpoint(self, mode, metadata=None, no_ontology=False):
        name = mode + ("_without_ontology" if no_ontology else "")
        config = self.private_dir / name
        config.mkdir(exist_ok=True)
        source_namespace = self.view_database if mode == "internal_views_auto" else self.lab.namespace
        mapping = build_mapping(source_namespace, qualified=(mode != "internal_views_auto"))
        (config / "mapping.obda").write_text(mapping, encoding="utf-8")
        ontology = EMPTY_ONTOLOGY if no_ontology else (HERE / "ontology.ttl").read_text(encoding="utf-8")
        (config / "ontology.ttl").write_text(ontology, encoding="utf-8")
        database = self.view_database if mode == "internal_views_auto" else "information_schema"
        (config / "connection.properties").write_text(
            self.connection_properties("doris", 9030, database, doris_types=(mode == DORIS_TYPES_MODE)),
            encoding="utf-8")
        if metadata is not None:
            shutil.copyfile(metadata, config / "db-metadata.json")
        evidence = self.output / name
        evidence.mkdir(exist_ok=True)
        (evidence / "mapping.obda").write_text(mapping, encoding="utf-8")
        (evidence / "ontology.ttl").write_text(ontology, encoding="utf-8")
        endpoint = OntopEndpoint(image=IMAGE, network=self.lab.base_project + "_default",
                                 config_dir=config, jdbc_dir=self.args.jdbc_dir.resolve(),
                                 name="ontop-" + self.lab.run_id + "-" + name.replace("_", "-"),
                                 evidence_dir=evidence, redact=self.redact)
        self.endpoints.append(endpoint)
        endpoint.start()
        return endpoint, evidence

    def run_case(self, endpoint, evidence, case, expected=None, compare_sql=True):
        record = {"name": case["name"], "status": "FAILED"}
        (evidence / (case["name"] + ".rq")).write_text(case["query"], encoding="utf-8")
        (evidence / (case["name"] + ".reference.sql")).write_text(case["sql"], encoding="utf-8")
        try:
            target = normalize(case["expected"] if expected is None else expected, case)
            sql_rows = normalize(self.lab.base.doris_query(case["sql"]), case) if compare_sql else None
            if compare_sql and sql_rows != target:
                raise AssertionError(f"Direct SQL differs from fixture: expected={target!r}, observed={sql_rows!r}")
            # Save reformulation before executing, including when Doris rejects SQL.
            try:
                reformulation = endpoint.reformulate(case["query"])
                (evidence / (case["name"] + ".reformulation.txt")).write_text(
                    self.redact(reformulation), encoding="utf-8")
                sql_start = reformulation.find("\nSELECT ")
                sql = reformulation[sql_start + 1:] if sql_start >= 0 else reformulation
                (evidence / (case["name"] + ".generated.sql")).write_text(self.redact(sql), encoding="utf-8")
                record["generated_sql_saved"] = True
            except Exception as exc:
                record["generated_sql_saved"] = False
                record["generated_sql_error"] = self.redact(exc)
            payload = endpoint.query(case["query"])
            self.write_json(evidence / (case["name"] + ".sparql.json"), payload)
            actual = normalize(sparql_rows(payload, case), case)
            record.update(expected=target, sql=sql_rows, sparql=actual)
            if actual != target:
                raise AssertionError(f"SPARQL differs: expected={target!r}, observed={actual!r}")
            record["status"] = "PASSED"
        except Exception as exc:
            record["error"] = self.redact(f"{type(exc).__name__}: {exc}")
        self.write_json(evidence / (case["name"] + ".comparison.json"), record)
        print(f"{evidence.name}/{case['name']}: {record['status']}", flush=True)
        return record

    def negative_controls(self, mode, metadata):
        endpoint = None
        try:
            endpoint, evidence = self.start_endpoint(mode, metadata, no_ontology=True)
            control = build_cases(self.lab.namespace)[0]
            positive = self.run_case(endpoint, evidence, control)
            self.report["no_ontology_positive_control"] = positive
            if positive["status"] != "PASSED":
                raise AssertionError("The no-ontology endpoint cannot read the base customer mapping")
            for case in build_cases(self.lab.namespace):
                if case.get("inference_required"):
                    record = self.run_case(endpoint, evidence, case,
                                           expected=case["expected_without_ontology"], compare_sql=False)
                    self.report["inference_negative_controls"].append(record)
        finally:
            if endpoint is not None:
                endpoint.stop()
        if len(self.report["inference_negative_controls"]) != 2 or any(
                x["status"] != "PASSED" for x in self.report["inference_negative_controls"]):
            raise AssertionError("Inference negative controls did not pass")

    def live_change(self, endpoint, evidence):
        table_url = f"/api/catalog/v1/{self.lab.base.catalog}/namespaces/{self.lab.namespace}/tables/deposits"
        before = self.lab.base._api("GET", table_url)["metadata"]["current-snapshot-id"]
        inserted_row = {"deposit_id": "D_POC_LIVE", "customer_id": "C001", "balance": "123.45",
                        "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY}
        values = ", ".join(sql_literal(inserted_row[column], kind) for column, kind in SCHEMAS["deposits"])
        sql = f"INSERT INTO lake.{self.lab.namespace}.deposits VALUES ({values})"
        self.report["live_source_change"] = {"status": "INSERT_ATTEMPTED_ONCE", "source_snapshot_before": before,
                                             "inserted_deposit": inserted_row, "ontop_restart": False,
                                             "rdf_import": False}
        self.save_report()
        session = self.lab.base._new_session("batch")
        try:
            session.execute("SET 'table.dml-sync' = 'true'")
            session.execute(sql, timeout=300)
        finally:
            session.close()
        self.lab.base.doris_query(f"REFRESH TABLE lake.{self.lab.namespace}.deposits")
        after = self.lab.base._api("GET", table_url)["metadata"]["current-snapshot-id"]
        if str(before) == str(after):
            raise AssertionError("Flink INSERT did not create a new Iceberg snapshot")
        case = next(c for c in build_cases(self.lab.namespace) if c["name"].startswith("04_"))
        case = copy.deepcopy(case)
        case["name"] = "11_live_source_change_without_ontop_restart"
        for row in case["expected"]:
            if row["branch_id"] == "101":
                row.update(deposit_count=3, total_deposits="20123.45")
        comparison = self.run_case(endpoint, evidence, case)
        self.report["live_source_change"].update(status=comparison["status"],
             source_snapshot_after=after, comparison=comparison)
        if comparison["status"] != "PASSED":
            raise AssertionError("Live source update was not reflected correctly by the same Ontop endpoint")

    def run(self):
        print(json.dumps(self.report, ensure_ascii=False, indent=2), flush=True)
        if not self.args.live:
            self.private.cleanup()
            return 0
        self.report["status"] = "RUNNING"
        metadata = None
        winner = None
        winning_evidence = None
        try:
            if not shutil.which("docker"):
                raise RuntimeError("Docker is required for --live. Run the committed GitHub Actions workflow or Docker Desktop.")
            adapter_manifest = self.args.jdbc_dir / "adapter_build.json"
            if adapter_manifest.is_file():
                self.report["doris_type_adapter_build"] = json.loads(adapter_manifest.read_text(encoding="utf-8"))
            self.report["seed_verification"] = self.lab.prepare(build=not self.args.no_build)
            self.prepare_reader()
            self.report["ontop_image_digests"] = self.command(
                ["docker", "image", "inspect", IMAGE, "--format", "{{json .RepoDigests}}"], "ontop_image_digests").strip()
            try:
                metadata = self.export_jdbc_metadata()
            except Exception as exc:
                self.report["jdbc_metadata_export"] = {"status": "FAILED", "error": self.redact(exc)}
            for mode in ["external_auto", "external_explicit_metadata", DORIS_TYPES_MODE, "internal_views_auto"]:
                mode_result = {"name": mode, "status": "FAILED", "cases": []}
                self.report["modes"].append(mode_result)
                try:
                    if mode in METADATA_MODES and metadata is None:
                        mode_result.update(status="SKIPPED", reason="JDBC metadata export failed")
                        continue
                    if mode == DORIS_TYPES_MODE and not (self.args.jdbc_dir / "ontop-doris-types-5.5.0.jar").is_file():
                        mode_result.update(status="SKIPPED", reason="Build the narrow Doris string-cast adapter first")
                        continue
                    if mode == "internal_views_auto":
                        self.create_views()
                    candidate_metadata = metadata if mode in METADATA_MODES else None
                    endpoint, evidence = self.start_endpoint(mode, candidate_metadata)
                    for case in build_cases(self.lab.namespace):
                        mode_result["cases"].append(self.run_case(endpoint, evidence, case))
                    if all(c["status"] == "PASSED" for c in mode_result["cases"]):
                        mode_result["status"] = "PASSED"
                        winner, self.ep, winning_evidence = mode, endpoint, evidence
                        break
                    endpoint.stop()
                except Exception as exc:
                    mode_result["error"] = self.redact(f"{type(exc).__name__}: {exc}")
                    for endpoint in self.endpoints:
                        endpoint.stop()
                finally:
                    self.save_report()
            if winner is None:
                raise AssertionError("No tested Ontop mapping mode passed all bank cases")
            self.report["successful_mode"] = winner
            self.report["compatibility_adjustments"] = {
                "explicit_jdbc_metadata": winner in METADATA_MODES,
                "doris_string_cast_adapter": winner == DORIS_TYPES_MODE,
                "internal_sql_views": winner == "internal_views_auto",
            }
            self.negative_controls(winner, metadata if winner in METADATA_MODES else None)
            self.live_change(self.ep, winning_evidence)
            self.report["status"] = "LIVE_VIRTUAL_GRAPH_VERIFIED"
            self.report["limitations"] = [
                "Only the pinned versions, six synthetic tables and recorded queries were verified.",
                "This is a technical SELECT reader, not a replacement for Cube branch-manager authorization.",
                "OWL 2 QL subclass inference is tested; property-chain rules are not tested or assumed.",
                "The fixture has one balance snapshot; multi-snapshot observation modeling is out of scope.",
            ]
            return 0
        except Exception as exc:
            self.report.update(status="FAILED", error=self.redact(f"{type(exc).__name__}: {exc}"))
            (self.output / "exception.log").write_text(self.redact(traceback.format_exc()), encoding="utf-8")
            return 1
        finally:
            cleanup_errors = []
            for endpoint in self.endpoints:
                try:
                    endpoint.stop()
                except Exception as exc:
                    cleanup_errors.append(self.redact(exc))
            if self.lab._owns_base:
                try:
                    self.command(self.lab.base.compose + ["logs", "--no-color", "--tail", "150"],
                                 "base_services", timeout=60, check=False)
                except Exception as exc:
                    cleanup_errors.append(self.redact(exc))
                try:
                    if self.view_database:
                        self.lab.base.doris_query(f"DROP DATABASE `internal`.`{self.view_database}`")
                    if self.reader_created:
                        self.lab.base.doris_query(f"DROP USER '{self.lab.db_user}'@'%'")
                except Exception as exc:
                    cleanup_errors.append(self.redact(exc))
                try:
                    self.report["source_cleanup"] = self.lab.cleanup()
                except Exception as exc:
                    cleanup_errors.append(self.redact(exc))
            self.private.cleanup()
            self.report["cleanup_errors"] = cleanup_errors
            self.save_report()
            print("EXPERIMENT_RESULT " + json.dumps({"status": self.report["status"],
                  "successful_mode": self.report.get("successful_mode"), "report": str(self.output / "report.json")}), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--run-id")
    parser.add_argument("--jdbc-dir", type=Path, default=Path("outputs/ontop_jdbc"))
    parser.add_argument("--output-dir", type=Path, default=Path("outputs/ontop_bank_poc"))
    args = parser.parse_args()
    return Experiment(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
