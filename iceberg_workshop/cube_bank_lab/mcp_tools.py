"""Authorized live Cube discovery and bounded read-only semantic queries.

Every HTTP request uses the session JWT; no shared catalog/data cache or signing
secret. Catalog metadata never enumerates customers, branches or representatives.
"""
from __future__ import annotations

import json
import math
import os
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .auth import SessionConfig

PRODUCT_IDS = frozenset({"Customers", "Deposits", "Loans", "Service", "Customer360",
                         "Representatives", "BranchManagers"})
QUERY_KEYS = {"measures", "dimensions", "filters", "order", "limit", "timeDimensions"}
GRAIN_NOTE = (
    "Synthetic workshop data. Balances are snapshots as of a date and currency, "
    "not event totals over time. Customer360 aggregates each fact separately before "
    "joining by common customer/branch keys. Service counts events and distinct tickets; "
    "never sum distinct counts across overlapping groups. Authorization is enforced "
    "by the verified Cube identity, not by the question or tool arguments."
)


class _RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def session_from_environment():
    """Child process bootstrap: the parent passes a JWT, never the signing secret."""
    return SessionConfig(
        cube_url=os.environ.get("BANK_CUBE_URL", ""),
        token=os.environ.get("BANK_CUBE_TOKEN", ""),
        principal=os.environ.get("BANK_CUBE_PRINCIPAL", ""),
        restricted=os.environ.get("BANK_CUBE_RESTRICTED") == "1",
        branch_id=os.environ.get("BANK_CUBE_BRANCH") or None,
    )


class BankReadTools:
    def __init__(self, config: SessionConfig | None = None, *, query_timeout=90):
        self.config = config if config is not None else session_from_environment()
        if not isinstance(self.config, SessionConfig):
            raise TypeError("config must be a SessionConfig issued by the bank lab.")
        if type(query_timeout) not in {int, float} or not 0 < query_timeout <= 180:
            raise ValueError("query_timeout must be between zero and 180 seconds.")
        self.query_timeout = query_timeout

    def _request(self, method, path, *, payload=None, timeout=30):
        raw = None if payload is None else json.dumps(payload).encode("utf-8")
        req = Request(self.config.cube_url + path, data=raw, method=method,
                      headers={"Authorization": self.config.token, "Accept": "application/json",
                               "Content-Type": "application/json"})
        try:
            with build_opener(ProxyHandler({}), _RejectRedirects()).open(req, timeout=timeout) as response:
                body = response.read(2_000_001)
            if len(body) > 2_000_000:
                raise RuntimeError("Cube response exceeded the demo response size limit.")
            return json.loads(body.decode("utf-8"))
        except HTTPError as exc:
            if exc.code in {401, 403}:
                raise PermissionError("Cube rejected the session identity or its permissions; sign in again.") from None
            raise RuntimeError(f"Cube HTTP {exc.code}; check service readiness.") from None
        except (json.JSONDecodeError, UnicodeError):
            raise RuntimeError("Cube returned invalid JSON.") from None
        except (URLError, OSError, TimeoutError):
            raise RuntimeError("Cannot reach the local bank Cube service; run the startup cells.") from None

    def _authorized_models(self):
        response = self._request("GET", "/cubejs-api/v1/meta")
        cubes = response.get("cubes") if isinstance(response, dict) else None
        if not isinstance(cubes, list):
            raise RuntimeError("The authorized Cube metadata omitted its cubes list.")
        models = {}
        for cube in cubes:
            if not isinstance(cube, dict) or cube.get("name") not in PRODUCT_IDS:
                continue
            name = cube["name"]
            if name in models:
                raise RuntimeError("Cube returned duplicate product names.")
            members = {}
            for kind in ("measures", "dimensions"):
                values = cube.get(kind, [])
                if not isinstance(values, list):
                    raise RuntimeError("Cube returned malformed semantic members.")
                members[kind] = [
                    {k: m[k] for k in ("name", "title", "shortTitle", "description", "type") if k in m}
                    for m in values if isinstance(m, dict) and isinstance(m.get("name"), str)
                    and m["name"].startswith(name + ".") and m.get("public") is not False
                ]
            models[name] = {
                "cube": {k: cube[k] for k in ("name", "title", "description") if k in cube},
                **members, "grain_note": GRAIN_NOTE,
                "constraints": {"max_rows": 100, "measures_required": True,
                                "allowed_query_keys": sorted(QUERY_KEYS),
                                "identity_from_server": True},
            }
        return models

    def list_data_products(self):
        models = self._authorized_models()
        return {"status": "LIVE_AUTHORIZED_CATALOG", "products": [
            {**model["cube"], "measure_count": len(model["measures"]),
             "dimension_count": len(model["dimensions"])} for model in models.values()
        ]}

    def get_semantic_model(self, product):
        if not isinstance(product, str) or product not in PRODUCT_IDS:
            raise ValueError("Choose a product returned by list_data_products.")
        models = self._authorized_models()
        if product not in models:
            raise PermissionError("This data product is not available to the signed-in identity.")
        return models[product]

    def validate_query(self, product, query):
        if not isinstance(query, dict) or set(query) - QUERY_KEYS:
            raise ValueError("Use only supported semantic query fields; SQL and identity/role fields are not accepted.")
        model = self.get_semantic_model(product)
        measures = {m["name"] for m in model["measures"]}
        dimensions = {m["name"]: m for m in model["dimensions"]}

        def selected(value, available, required=False):
            if (not isinstance(value, list) or len(value) > 20
                    or any(not isinstance(v, str) or v not in available for v in value)
                    or len(value) != len(set(value)) or required and not value):
                raise ValueError("Select distinct members from this product's authorized metadata.")
            return list(value)

        chosen_measures = selected(query.get("measures", []), measures, True)
        chosen_dimensions = selected(query.get("dimensions", []), dimensions)
        limit = query.get("limit", 100)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be an integer from 1 to 100.")
        clean = {"measures": chosen_measures, "limit": limit}
        if chosen_dimensions:
            clean["dimensions"] = chosen_dimensions
        filters = query.get("filters", [])
        if not isinstance(filters, list) or len(filters) > 12:
            raise ValueError("filters must contain at most twelve simple filters.")
        cleaned_filters = []
        for item in filters:
            if not isinstance(item, dict) or set(item) != {"member", "operator", "values"}:
                raise ValueError("Each filter must specify member, operator, values only.")
            member, op, values = item["member"], item["operator"], item["values"]
            if (not isinstance(member, str) or member not in dimensions
                    or op not in {"equals", "notEquals", "contains"}
                    or not isinstance(values, list) or not 1 <= len(values) <= 20
                    or any(not isinstance(v, str) or not v or len(v) > 160 for v in values)):
                raise ValueError("Use bounded string filters on authorized dimensions only.")
            cleaned_filters.append({"member": member, "operator": op, "values": list(values)})
        if cleaned_filters:
            clean["filters"] = cleaned_filters
        order = query.get("order", {})
        if (not isinstance(order, dict) or len(order) > 12
                or any(k not in chosen_measures + chosen_dimensions or v not in {"asc", "desc"}
                       for k, v in order.items())):
            raise ValueError("order must map selected members to asc or desc.")
        if order:
            clean["order"] = dict(order)
        time_dimensions = query.get("timeDimensions", [])
        if not isinstance(time_dimensions, list) or len(time_dimensions) > 2:
            raise ValueError("Use at most two bounded date filters.")
        cleaned_dates = []
        for item in time_dimensions:
            if not isinstance(item, dict) or set(item) != {"dimension", "dateRange"}:
                raise ValueError("Time filters support dimension and a two-date dateRange only.")
            member, dates = item["dimension"], item["dateRange"]
            if (member not in dimensions or dimensions[member].get("type") != "time"
                    or not isinstance(dates, list) or len(dates) != 2
                    or any(not isinstance(v, str) or len(v) != 10 for v in dates)):
                raise ValueError("Select an authorized time dimension and two ISO dates.")
            from datetime import date
            try:
                parsed = [date.fromisoformat(v) for v in dates]
            except ValueError:
                raise ValueError("dateRange requires ISO dates YYYY-MM-DD.") from None
            if parsed[0] > parsed[1]:
                raise ValueError("dateRange must start before it ends.")
            cleaned_dates.append({"dimension": member, "dateRange": list(dates)})
        if cleaned_dates:
            clean["timeDimensions"] = cleaned_dates
        return clean

    def query_metrics(self, product, query):
        clean = self.validate_query(product, query)
        deadline, attempts = time.monotonic() + self.query_timeout, 0
        while time.monotonic() < deadline:
            attempts += 1
            response = self._request("POST", "/cubejs-api/v1/load", payload={"query": clean, "cache": "no-cache"},
                                     timeout=max(.1, min(30, deadline - time.monotonic())))
            if not isinstance(response, dict):
                raise RuntimeError("Cube returned a malformed query response.")
            if response.get("error") == "Continue wait":
                time.sleep(min(.25, max(0, deadline-time.monotonic())))
                continue
            if response.get("error"):
                raise RuntimeError("Cube rejected the semantic query; check its model and permissions.")
            rows = response.get("data")
            expected = set(clean["measures"] + clean.get("dimensions", []))
            if (not isinstance(rows, list) or len(rows) > clean["limit"]
                    or any(not isinstance(row, dict) or set(row) != expected for row in rows)):
                raise RuntimeError("Cube returned unexpected columns or too many rows.")
            for row in rows:
                for value in row.values():
                    if (value is not None and not isinstance(value, (str, int, float, bool))
                            or isinstance(value, str) and len(value) > 2000
                            or isinstance(value, float) and not math.isfinite(value)):
                        raise RuntimeError("Cube returned an unsupported scalar value.")
            if len(json.dumps(rows, ensure_ascii=False)) > 100_000:
                raise RuntimeError("Cube result exceeded the evidence size limit.")
            return {"status": "LIVE_CUBE_QUERY", "product": product, "query": clean, "data": rows,
                    "returned_rows": len(rows), "limit_reached": bool(clean.get("dimensions")) and len(rows) >= clean["limit"],
                    "cache_policy": "no-cache", "attempts": attempts, "grain_note": GRAIN_NOTE}
        raise TimeoutError("Cube query exceeded the bank demo time limit.")

    def explain_query(self, product, query):
        clean = self.validate_query(product, query)
        result = self._request("GET", "/cubejs-api/v1/sql?" + urlencode({"query": json.dumps(clean)}))
        sql = result.get("sql", {}).get("sql") if isinstance(result, dict) else None
        if not isinstance(sql, list) or len(sql) != 2 or not isinstance(sql[0], str) or not isinstance(sql[1], list):
            raise RuntimeError("Cube omitted its generated SQL and parameters.")
        return {"product": product, "query": clean, "sql": sql[0], "parameters": sql[1]}
