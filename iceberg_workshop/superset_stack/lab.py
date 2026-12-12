"""Notebook 07: verify saved Superset charts through Cube's SQL API.

The host needs only Python's standard library. A successful live report requires
authenticated SQL, saved dashboard definitions, real chart-data API responses,
and agreement with Cube REST, Doris and Python for two committed batches.
"""
from __future__ import annotations

import copy
import json
import math
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from http.cookiejar import CookieJar
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import HTTPCookieProcessor, Request, build_opener

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from cube_stack.lab import BUSINESS_TITLES, CubeDorisLab, normalize_metrics

SUPERSET_VERSION = "6.1.0"
SUPERSET_PROJECT = "ai-superset-cube-lab"
ADMIN_USER = "admin"
ADMIN_PASSWORD = "superset-local-demo"
SQL_USER = "superset"
SQL_PASSWORD = "cube-sql-local-demo"
SQLALCHEMY_URI = f"postgresql+psycopg2://{SQL_USER}:{SQL_PASSWORD}@cube-superset:15432/cube"
METRIC_EXPRESSIONS = {"event_count": 'MEASURE("event_count")',
                      "ticket_count": 'MEASURE("ticket_count")'}


def chart_specs():
    """Each card is a separate semantic request at its actual display grain."""
    return {
        "events": {"title": "מספר אירועים תקינים", "case": "totals", "viz_type": "big_number_total",
                   "metrics": ["event_count"], "columns": [], "filters": []},
        "tickets": {"title": "מספר פניות ייחודיות באירועים", "case": "totals", "viz_type": "big_number_total",
                    "metrics": ["ticket_count"], "columns": [], "filters": []},
        "by_priority": {"title": "מדדים לפי עדיפות בעת האירוע", "case": "by_priority", "viz_type": "table",
                        "metrics": ["event_count", "ticket_count"], "columns": ["priority"], "filters": []},
        "high_priority": {"title": "אירועים ופניות בעדיפות גבוהה", "case": "high_priority", "viz_type": "table",
                          "metrics": ["event_count", "ticket_count"], "columns": [],
                          "filters": [{"col": "priority", "op": "IN", "val": ["high"]}]},
    }


def normalize_chart_rows(rows, spec):
    """Normalize the few exact count columns; reject truncation or lost precision."""
    if not isinstance(rows, list) or len(rows) >= 1000:
        raise RuntimeError("Chart data is malformed or reached its completeness limit")
    keys = set(spec["metrics"] + spec["columns"])
    result = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != keys:
            raise RuntimeError("Chart returned different columns from its saved metric request")
        item = {}
        for key, value in row.items():
            if key == "priority":
                if value not in {"low", "medium", "high"}:
                    raise RuntimeError("Unexpected priority in chart data")
            elif type(value) is int or isinstance(value, str) and re.fullmatch(r"\d+", value):
                value = int(value)
                if value < 0:
                    raise RuntimeError("A chart count must be non-negative")
            elif type(value) is float and math.isfinite(value) and value.is_integer() and 0 <= value < 2**53:
                # Some SQLAlchemy/pandas paths serialize a safe small count as 5.0.
                # Never accept a floating count at or beyond the exact-int boundary.
                value = int(value)
            else:
                raise RuntimeError("Chart count was not an exact non-negative integer")
            item[key] = value
        result.append(item)
    if spec["columns"]:
        if len({row["priority"] for row in result}) != len(result):
            raise RuntimeError("Duplicate groups in chart data")
    elif len(result) != 1:
        raise RuntimeError("A total card must contain exactly one row")
    return sorted(result, key=lambda row: row.get("priority", ""))


class SupersetSession:
    """Bearer auth plus the session cookie to which Flask binds its CSRF token."""
    def __init__(self, base_url):
        self.base_url = base_url
        self.opener = build_opener(HTTPCookieProcessor(CookieJar()))
        self.token = None
        self.csrf = None

    def request(self, method, path, payload=None, *, timeout=180, authenticated=True, raw=False):
        if not path.startswith("/") or path.startswith("//"):
            raise ValueError("Superset requests must stay on the configured local service")
        headers = {"Accept": "application/json"}
        if authenticated and self.token:
            headers["Authorization"] = "Bearer " + self.token
        if method in {"POST", "PUT", "DELETE"} and self.csrf:
            headers["X-CSRFToken"] = self.csrf
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        request = Request(self.base_url + path, data=data, headers=headers, method=method)
        try:
            with self.opener.open(request, timeout=timeout) as response:
                body = response.read().decode("utf-8")
        except HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            for private in (self.token, self.csrf, ADMIN_PASSWORD, SQL_PASSWORD):
                if private:
                    body = body.replace(private, "[redacted]")
            raise RuntimeError(f"Superset {method} {path}: HTTP {exc.code}: {body[:2500]}") from None
        return body if raw else json.loads(body)

    def login(self):
        result = self.request("POST", "/api/v1/security/login", {
            "username": ADMIN_USER, "password": ADMIN_PASSWORD, "provider": "db", "refresh": False,
        }, authenticated=False)
        self.token = result.get("access_token")
        if not isinstance(self.token, str) or not self.token:
            raise RuntimeError("Superset login did not return an access token")
        self.csrf = self.request("GET", "/api/v1/security/csrf_token/").get("result")
        if not isinstance(self.csrf, str) or not self.csrf:
            raise RuntimeError("Superset did not provide a session-bound CSRF token")


class SupersetCubeLab:
    def __init__(self, live=False, run_id=None, output_dir=None):
        self.live = bool(live)
        self.run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid.uuid4().hex[:6]
        if not re.fullmatch(r"[a-z0-9_]{1,48}", self.run_id):
            raise ValueError("run_id must contain 1-48 lowercase letters, digits or underscores")
        self.folder = Path(__file__).resolve().parent
        self.output_dir = (Path(output_dir) if output_dir else WORKSHOP / "outputs" / ("notebook07_" + self.run_id)).resolve()
        self.output_dir.mkdir(parents=True, exist_ok=True)
        # Cube's environment-file port and Python URL must refer to the same port.
        cube_port = int(os.getenv("CUBE_LAB_API_PORT", "14001"))
        self.port = int(os.getenv("SUPERSET_LAB_HTTP_PORT", "18088"))
        self.sql_port = int(os.getenv("SUPERSET_LAB_SQL_PORT", "15432"))
        if any(not 1024 <= p <= 65535 for p in (cube_port, self.port, self.sql_port)):
            raise ValueError("The local lab ports must be between 1024 and 65535")
        if len({cube_port, self.port, self.sql_port}) != 3:
            raise ValueError("The Cube REST, SQL and Superset ports must be different")
        self.cube = CubeDorisLab(live=self.live, run_id=self.run_id,
                                output_dir=self.output_dir / "cube", compose_file=self.folder / "compose.yaml",
                                project_name=SUPERSET_PROJECT, api_port=cube_port)
        self.base = self.cube.base
        self.cube_url = self.cube.cube_url
        self.superset_url = f"http://127.0.0.1:{self.port}"
        self.dashboard_url = None
        self._session = None
        self._superset_started = False
        self._creation_attempted = False
        self._dashboard = None
        self._sql_probe = None
        self._verified = {}
        self._charts = {}
        self._record("superset_plan", self.plan())

    def _record(self, name, value):
        (self.output_dir / (name + ".json")).write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")
        return value

    def _skip(self, action):
        return {"status": "SKIPPED_LIVE", "action": action, "reason": "live=False; no process or network request was attempted"}

    def login_info(self):
        return {"url": self.dashboard_url or self.superset_url, "username": ADMIN_USER,
                "password": ADMIN_PASSWORD, "scope": "Public teaching credentials, local loopback lab only"}

    def plan(self):
        return {"status": "PLAN_ONLY", "live": self.live, "run_id": self.run_id,
                "superset_version": SUPERSET_VERSION, "superset_url": self.superset_url,
                "cube_url": self.cube_url, "cube_sql_host_port": self.sql_port,
                "sql_connection": "PostgreSQL protocol: cube-superset:15432/cube",
                "metric_expressions": METRIC_EXPRESSIONS, "chart_specs": chart_specs(),
                "cache": "Superset chart cache disabled; Cube PostgreSQL sessions use cube_cache=no-cache",
                "expected_metrics": {b: self.cube.expected_metrics(b) for b in ("batch1", "batch2")},
                "semantics": "Counts over accepted event history, not current ticket status; distinct counts are nonadditive",
                "cube_plan": self.cube.plan()}

    def prepare_base(self, start_stack=True, build=True):
        return self.cube.prepare_base(start_stack=start_stack, build=build)

    def publish_batch(self, batch):
        if self.live and batch == "batch2" and "batch1" not in self._verified:
            raise RuntimeError("Verify the first saved Superset charts before publishing batch2")
        return self.cube.publish_batch(batch)

    def compare_base(self, batch):
        return self.cube.compare_base(batch)

    def _command(self, args, label, timeout=120):
        return self.base._command(args, "superset_" + label, timeout)

    def _assert_project_ownership(self):
        output = self._command(["docker", "ps", "-a", "--filter", "label=com.docker.compose.project=" + SUPERSET_PROJECT,
                                "--format", '{{.ID}} {{.Label "workshop.cube.run_id"}}'], "ownership", 30)
        containers = []
        for line in output.splitlines():
            fields = line.split()
            if len(fields) != 2 or fields[1] != self.run_id:
                raise RuntimeError("Another run owns a service in the Superset Compose project; run its cleanup first")
            containers.append(fields[0])
        return containers

    def start_cube(self):
        if not self.live:
            return self._skip("start_cube")
        self._assert_project_ownership()
        return self.cube.start_cube()

    def start_superset(self, build=True):
        if not self.live:
            return self._skip("start_superset")
        if not self.cube._cube_started:
            raise RuntimeError("Start Cube after comparing batch1 before starting Superset")
        if self._superset_started:
            raise RuntimeError("Superset is already started for this run")
        self._assert_project_ownership()
        if build:
            print("Building Superset with its PostgreSQL driver...", flush=True)
            self._command(self.cube.compose + ["build", "superset"], "build", 1200)
        print("Initializing the local Superset account and metadata...", flush=True)
        self._command(self.cube.compose + ["up", "-d", "--wait", "--wait-timeout", "420", "superset"], "start", 600)
        if self.cube._identity() != self.cube._instance:
            raise AssertionError("Starting Superset restarted Cube; keep one Cube process for this experiment")
        self._session = SupersetSession(self.superset_url)
        self._session.login()
        self._superset_started = True
        output = self._command(self.cube.compose + ["exec", "-T", "superset", "python", "/app/workshop/sql_probe.py"], "sql_probe", 180)
        probe = json.loads(output.strip())
        if probe.get("status") != "LIVE_SQL_AUTH_AND_QUERY_VERIFIED" or probe.get("invalid_password_rejected") is not True:
            raise AssertionError("The SQL API auth/query probe did not pass")
        if normalize_metrics(probe.get("rows")) != self.cube.expected_metrics("batch1")["totals"]:
            raise AssertionError("SQL API totals differ from the committed first batch")
        self._sql_probe = probe
        return self._record("superset_started", {"status": "LIVE_SUPERSET_READY", "superset_url": self.superset_url,
                            "sql_probe": probe, "http_auth": "Bearer login and session-bound CSRF obtained"})

    def _request(self, method, path, payload=None):
        if not self.live:
            raise RuntimeError("Internal Superset HTTP is blocked in offline mode")
        if not self._superset_started or self._session is None:
            raise RuntimeError("Start and authenticate Superset first")
        return self._session.request(method, path, payload)

    @staticmethod
    def _new_id(response, kind):
        value = response.get("id")
        if type(value) is not int or value <= 0:
            raise RuntimeError(f"Superset did not confirm the new {kind} ID")
        return value

    def _chart_configuration(self, spec, dataset_id, chart_id=None):
        form = {"datasource": f"{dataset_id}__table", "viz_type": spec["viz_type"],
                "time_range": "No filter", "row_limit": 1000, "extra_form_data": {},
                "adhoc_filters": [{"clause": "WHERE", "subject": f["col"], "operator": f["op"],
                                   "comparator": f["val"], "expressionType": "SIMPLE",
                                   "filterOptionName": "priority_high"} for f in spec["filters"]]}
        if chart_id is not None:
            form["slice_id"] = chart_id
        if spec["viz_type"] == "big_number_total":
            form.update({"metric": spec["metrics"][0], "subheader": "הגדרה מרכזית ב־Cube", "y_axis_format": ",d",
                         "header_font_size": 0.45, "subheader_font_size": 0.16})
        else:
            form.update({"query_mode": "aggregate", "groupby": spec["columns"], "metrics": spec["metrics"],
                         "all_columns": [], "order_by_cols": [], "page_length": 10,
                         "include_search": False, "show_cell_bars": True, "server_pagination": False,
                         "table_timestamp_format": "smart_date", "order_desc": False})
        query = {"time_range": "No filter", "columns": spec["columns"], "metrics": spec["metrics"],
                 "filters": spec["filters"], "row_limit": 1000, "row_offset": 0,
                 "is_timeseries": False, "extras": {"where": "", "having": ""},
                 "orderby": [["priority", True]] if spec["columns"] else [], "post_processing": []}
        context = {"datasource": {"id": dataset_id, "type": "table"}, "queries": [query], "force": True,
                   "result_format": "json", "result_type": "full", "form_data": form}
        return form, context

    def create_dashboard(self):
        if not self.live:
            return self._skip("create_dashboard")
        if not self._sql_probe:
            raise RuntimeError("Start Superset and verify the SQL connection first")
        if self._creation_attempted:
            raise RuntimeError("Dashboard creation was already attempted; inspect its result or start a fresh run after cleanup")
        self._creation_attempted = True
        metadata = self.cube.metadata()
        model = next(item for item in metadata["cubes"] if item["name"] == "TicketEvents")
        members = {m["name"].split(".", 1)[1]: m for m in model["measures"] + model["dimensions"]}
        database_id = self._new_id(self._request("POST", "/api/v1/database/", {
            "database_name": "Cube semantics " + self.run_id, "sqlalchemy_uri": SQLALCHEMY_URI,
            "expose_in_sqllab": True, "allow_run_async": False, "allow_ctas": False, "allow_cvas": False,
            "allow_dml": False, "allow_file_upload": False, "cache_timeout": -1,
            "extra": json.dumps({"engine_params": {"pool_size": 2, "max_overflow": 0, "pool_pre_ping": True}}),
        }), "database")
        dataset_id = self._new_id(self._request("POST", "/api/v1/dataset/", {
            "database": database_id, "schema": "public", "table_name": "TicketEvents", "normalize_columns": False,
        }), "dataset")
        dataset = self._request("GET", f"/api/v1/dataset/{dataset_id}")["result"]
        columns = []
        for col in dataset.get("columns", []):
            name = col["column_name"]
            if name in members:
                item = {"id": col["id"], "column_name": name, "verbose_name": members[name].get("shortTitle"),
                        "description": members[name].get("description"), "is_dttm": False,
                        "groupby": name not in METRIC_EXPRESSIONS, "filterable": name not in METRIC_EXPRESSIONS}
                columns.append(item)
        if "priority" not in {c["column_name"] for c in columns}:
            raise RuntimeError("Cube SQL introspection omitted the priority dimension")
        metrics = [{"metric_name": key, "expression": expression, "verbose_name": members[key].get("shortTitle"),
                    "description": members[key].get("description"), "d3format": ",d",
                    "warning_text": "אין לסכם ספירות ייחודיות בין קבוצות חופפות" if key == "ticket_count" else None}
                   for key, expression in METRIC_EXPRESSIONS.items()]
        self._request("PUT", f"/api/v1/dataset/{dataset_id}", {
            "description": model.get("description"), "columns": columns, "metrics": metrics,
            "cache_timeout": -1, "main_dttm_col": None,
        })
        # Confirm that the saved dataset retained the formulas and the live Hebrew labels.
        stored = self._request("GET", f"/api/v1/dataset/{dataset_id}")["result"]
        saved_metrics = {m["metric_name"]: m for m in stored.get("metrics", [])}
        for metric in metrics:
            saved = saved_metrics.get(metric["metric_name"], {})
            if saved.get("expression") != metric["expression"] or saved.get("verbose_name") != metric["verbose_name"]:
                raise AssertionError("Superset did not preserve Cube's metric expression and business title")
        dashboard_id = self._new_id(self._request("POST", "/api/v1/dashboard/", {
            "dashboard_title": "פניות שירות — מדדים ארגוניים מ־Cube", "slug": "cube-lab-" + self.run_id,
            "published": True, "json_metadata": json.dumps({"refresh_frequency": 0}),
        }), "dashboard")
        for name, spec in chart_specs().items():
            if name in {"events", "tickets"}:
                spec["title"] = members[spec["metrics"][0]].get("shortTitle", spec["title"])
            form, context = self._chart_configuration(spec, dataset_id)
            chart_id = self._new_id(self._request("POST", "/api/v1/chart/", {
                "slice_name": spec["title"], "viz_type": spec["viz_type"], "datasource_id": dataset_id,
                "datasource_type": "table", "params": json.dumps(form, ensure_ascii=False),
                "query_context": json.dumps(context, ensure_ascii=False), "cache_timeout": -1,
                "dashboards": [dashboard_id], "description": "השאילתה משתמשת במדדי MEASURE שמוגדרים ב־Cube.",
            }), "chart")
            form, context = self._chart_configuration(spec, dataset_id, chart_id)
            self._request("PUT", f"/api/v1/chart/{chart_id}", {
                "params": json.dumps(form, ensure_ascii=False), "query_context": json.dumps(context, ensure_ascii=False),
            })
            self._charts[name] = {"id": chart_id, "spec": spec, "context": context}
        self._request("PUT", f"/api/v1/dashboard/{dashboard_id}", {
            "position_json": json.dumps(self._dashboard_layout(), ensure_ascii=False),
            "css": ".dashboard-component-header {direction:rtl;text-align:right;} .header-title {direction:rtl;}",
        })
        self.dashboard_url = f"{self.superset_url}/superset/dashboard/{dashboard_id}/"
        self._dashboard = {"id": dashboard_id, "dataset_id": dataset_id, "database_id": database_id,
                           "url": self.dashboard_url, "charts": {name: chart["id"] for name, chart in self._charts.items()},
                           "business_titles": {m["metric_name"]: m["verbose_name"] for m in metrics},
                           "metric_expressions": dict(METRIC_EXPRESSIONS)}
        return self._record("dashboard_created", {"status": "LIVE_DASHBOARD_CREATED", **self._dashboard})

    def _dashboard_layout(self):
        layout = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                  "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2"], "parents": ["ROOT_ID"]},
                  "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "פניות שירות — שפה ארגונית אחידה"}}}
        for i, names in enumerate((("events", "tickets"), ("by_priority", "high_priority")), 1):
            row_id = f"ROW-{i}"
            layout[row_id] = {"type": "ROW", "id": row_id, "children": ["CHART-" + n for n in names],
                              "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            for name in names:
                chart = self._charts[name]
                node = "CHART-" + name
                layout[node] = {"type": "CHART", "id": node, "children": [], "parents": ["ROOT_ID", "GRID_ID", row_id],
                                "meta": {"chartId": chart["id"], "sliceName": chart["spec"]["title"],
                                         "width": 6, "height": 25 if i == 1 else 45}}
        return layout

    def _query_saved_chart(self, name):
        chart = self._charts[name]
        saved = self._request("GET", f"/api/v1/chart/{chart['id']}")["result"]
        context = json.loads(saved["query_context"])
        if saved.get("datasource_id") != self._dashboard["dataset_id"] or context.get("datasource") != chart["context"]["datasource"]:
            raise AssertionError("The saved chart points to a different dataset")
        if self._dashboard["id"] not in {d["id"] for d in saved.get("dashboards", [])}:
            raise AssertionError("The saved chart is no longer attached to the verified dashboard")
        if context.get("queries") != chart["context"]["queries"]:
            raise AssertionError("The saved chart's query no longer matches the intended semantic request")
        context.update({"force": True, "result_type": "full", "result_format": "json"})
        response = self._request("POST", "/api/v1/chart/data", context)
        results = response.get("result")
        if not isinstance(results, list) or len(results) != 1:
            raise RuntimeError("Superset did not return exactly one chart-data result")
        result = results[0]
        if result.get("status") != "success" or result.get("error") or result.get("is_cached") is True:
            raise RuntimeError("Superset chart query failed or returned cached chart data: " + str(result.get("error")))
        sql = result.get("query", "")
        if not isinstance(sql, str) or '"TicketEvents"' not in sql:
            raise AssertionError("The actual chart SQL does not read the Cube semantic table")
        for metric in chart["spec"]["metrics"]:
            if not re.search(r'MEASURE\(\s*"' + re.escape(metric) + r'"\s*\)', sql, flags=re.I):
                raise AssertionError("The actual chart SQL did not delegate its measure to Cube")
        rows = normalize_chart_rows(result.get("data"), chart["spec"])
        return {"chart_id": chart["id"], "case": chart["spec"]["case"], "rows": rows,
                "sql": sql, "superset_cache_bypassed": True, "cube_session_cache_policy": "no-cache"}

    def verify_dashboard(self, batch):
        expected = self.cube.expected_metrics(batch)
        if not self.live:
            return self._skip("verify_dashboard_" + batch)
        if not self._dashboard or batch not in self.cube._baselines:
            raise RuntimeError("Create the saved dashboard and compare this committed batch first")
        if batch == "batch2" and "batch1" not in self._verified:
            raise RuntimeError("Verify the first saved charts before checking the second batch")
        self._verified.pop(batch, None)
        if batch == "batch1":
            self._verified.pop("batch2", None)
        if set(self._charts) != set(chart_specs()):
            raise AssertionError("Verification requires all four saved dashboard charts")
        dashboard = self._request("GET", f"/api/v1/dashboard/{self._dashboard['id']}")["result"]
        layout = json.loads(dashboard["position_json"])
        actual_chart_ids = {item["meta"]["chartId"] for item in layout.values()
                            if isinstance(item, dict) and item.get("type") == "CHART"}
        if actual_chart_ids != {chart["id"] for chart in self._charts.values()}:
            raise AssertionError("The saved dashboard layout does not contain exactly the intended charts")
        instance = self.cube._identity()
        if instance != self.cube._instance:
            raise AssertionError("Cube was restarted or replaced during the Superset experiment")
        # The saved chart path runs FIRST. A prior REST cache refresh must not be
        # able to mask stale results in the SQL path after the second batch.
        charts = {}
        for name, chart in self._charts.items():
            result = self._query_saved_chart(name)
            keys = chart["spec"]["metrics"] + chart["spec"]["columns"]
            wanted = [{key: row[key] for key in keys} for row in expected[chart["spec"]["case"]]]
            if result["rows"] != wanted:
                raise AssertionError(f"Saved chart {name} differs from Python: {result['rows']!r} != {wanted!r}")
            charts[name] = result
        cube_result = self.cube.verify_cube(batch)
        for name, result in charts.items():
            spec = self._charts[name]["spec"]
            keys = spec["metrics"] + spec["columns"]
            case = cube_result["cases"][spec["case"]]
            for engine in ("cube_rows", "doris_rows"):
                if result["rows"] != [{key: row[key] for key in keys} for row in case[engine]]:
                    raise AssertionError(f"Saved chart {name} disagrees with {engine}")
        if self.cube._identity() != instance:
            raise AssertionError("Cube changed process while the saved charts were being verified")
        snapshot = cube_result["snapshot_id"]
        freshness = {"status": "BASELINE_ESTABLISHED"}
        if batch == "batch2":
            prior = self._verified["batch1"]
            if snapshot == prior["snapshot_id"] or instance != prior["cube_instance"]:
                raise AssertionError("Fresh chart data requires a new snapshot and the same Cube instance")
            freshness = {"status": "LIVE_CHART_FRESHNESS_VERIFIED", "same_cube_process": True,
                         "snapshot_before": prior["snapshot_id"], "snapshot_after": snapshot,
                         "chart_data_queried_before_rest_verification": True}
        result = {"status": "LIVE_SAVED_CHARTS_VERIFIED", "batch": batch, "snapshot_id": snapshot,
                  "cube_instance": instance, "charts": charts, "freshness": freshness,
                  "compared_with": ["Cube REST no-cache", "Doris direct SQL", "independent Python"],
                  "dashboard_url": self.dashboard_url}
        self._verified[batch] = result
        return self._record("superset_" + batch, result)

    def report(self):
        complete = bool(self.live and self._dashboard and self._sql_probe
                        and set(self._verified) == {"batch1", "batch2"}
                        and self._verified["batch2"]["freshness"]["status"] == "LIVE_CHART_FRESHNESS_VERIFIED")
        status = "LIVE_SUPERSET_CUBE_INTEGRATION_VERIFIED" if complete else ("LIVE_INCOMPLETE" if self.live else "LIVE_INTEGRATION_SKIPPED")
        return self._record("superset_report", {"status": status, "run_id": self.run_id,
                            "superset_version": SUPERSET_VERSION, "dashboard": self._dashboard,
                            "sql_probe": self._sql_probe, "verified_batches": self._verified,
                            "scope": "Saved dashboard charts via actual Superset chart-data API, SQL auth, two batches, same Cube process",
                            "not_tested": ["browser pixel rendering", "production sizing", "multi-user security", "general MySQL dialect compatibility"]})

    def diagnostics(self):
        if not self.live:
            return self._skip("diagnostics")
        result = {"cube_and_base": self.cube.diagnostics()}
        if self.cube.env_file.exists():
            try:
                self._command(self.cube.compose + ["logs", "--no-color", "--tail", "350", "superset", "superset-init"], "diagnostics", 60)
                result["superset_log"] = str(self.base.output_dir / "superset_diagnostics.log")
            except Exception as exc:
                result["superset_log_error"] = str(exc)
        return result

    def cleanup(self):
        if not self.live:
            return self._skip("cleanup")
        errors = []
        containers = []
        try:
            containers = self._assert_project_ownership()
        except Exception as exc:
            errors.append(str(exc))
        if containers and not errors:
            try:
                # Stop the owned web/init services even if somebody removed the
                # Cube container already. No run env-file is needed for down.
                self._command(["docker", "compose", "--project-name", SUPERSET_PROJECT,
                               "-f", str(self.folder / "compose.yaml"), "down", "--timeout", "20"], "cleanup", 90)
                self._superset_started = False
            except Exception as exc:
                errors.append("Superset project: " + str(exc))
        try:
            base = self.base.cleanup(stop_stack=False)
        except Exception as exc:
            base = None
            errors.append("Flink: " + str(exc))
        if errors:
            raise RuntimeError("Cleanup incomplete: " + "; ".join(errors))
        return {"status": "CLEANED_UP", "base": base, "superset_metadata_volume": "preserved",
                "dashboard_available": False}
