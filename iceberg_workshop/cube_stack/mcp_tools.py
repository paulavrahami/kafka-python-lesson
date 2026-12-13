"""Read-only semantic operations shared by the local Cube MCP server and tests.

No request is sent at import or construction. This adapter is deliberately scoped
to the workshop's authenticated localhost Cube and aggregate event-history model.
"""
from __future__ import annotations

import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from .lab import MEASURES, demo_token

FILTER_VALUES = {
    "TicketEvents.priority": ["low", "medium", "high"],
    "TicketEvents.status": ["open", "assigned"],
}
QUERY_KEYS = {"measures", "dimensions", "filters", "order", "limit"}
GRAIN_NOTE = (
    "The grain is an accepted ticket event. event_count counts events; ticket_count "
    "counts distinct ticket IDs within the selected event history. A filter on status "
    "or priority selects event values, not each ticket's current state. A ticket can "
    "appear in several status or priority groups, so never sum grouped ticket_count "
    "values: request an ungrouped ticket_count query with the same filters for the "
    "distinct total. Current open "
    "ticket counts and time-based questions are not supported by this tool model."
)


class _RejectRedirects(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class CubeReadTools:
    def __init__(self, cube_url=None, *, query_timeout=120):
        value = cube_url if cube_url is not None else os.getenv("CUBE_MCP_URL", "http://127.0.0.1:14000")
        if not isinstance(value, str):
            raise ValueError("CUBE_MCP_URL must be a localhost HTTP URL")
        url = urlsplit(value)
        if (url.scheme != "http" or url.hostname not in {"127.0.0.1", "localhost", "::1"}
                or url.username or url.password or url.path not in {"", "/"}
                or url.query or url.fragment or not 1 <= (url.port or 80) <= 65535):
            raise ValueError("This workshop MCP server only accepts a localhost HTTP Cube URL")
        self.cube_url = value.rstrip("/")
        if not isinstance(query_timeout, (int, float)) or isinstance(query_timeout, bool) or not 0 < query_timeout <= 600:
            raise ValueError("query_timeout must be between 0 and 600 seconds")
        self.query_timeout = query_timeout

    def _request(self, method, path, *, payload=None, timeout=30):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Authorization": demo_token(), "Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = Request(self.cube_url + path, data=data, headers=headers, method=method)
        try:
            # No environment proxies or redirects: the demo JWT stays on loopback.
            with build_opener(ProxyHandler({}), _RejectRedirects()).open(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except HTTPError as exc:
            # Do not echo response bodies or request headers into an LLM trace.
            raise RuntimeError(f"Cube HTTP {exc.code} on {path.split('?')[0]}; check Cube readiness and authentication") from None
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise RuntimeError("Cube returned an invalid JSON response") from None
        except (URLError, OSError, TimeoutError):
            raise RuntimeError("Could not reach the configured local Cube service; run the Cube startup cells first") from None

    def get_semantic_model(self):
        response = self._request("GET", "/cubejs-api/v1/meta")
        cubes = response.get("cubes") if isinstance(response, dict) else None
        if not isinstance(cubes, list):
            raise RuntimeError("Cube metadata omitted its cubes array")
        cube = next((item for item in cubes if isinstance(item, dict) and item.get("name") == "TicketEvents"), None)
        if cube is None:
            raise RuntimeError("The running Cube has no TicketEvents semantic model")

        def members(kind, permitted):
            result = []
            for member in cube.get(kind, []):
                if isinstance(member, dict) and member.get("name") in permitted:
                    result.append({key: member[key] for key in ("name", "title", "shortTitle", "description", "type") if key in member})
            if {item["name"] for item in result} != set(permitted):
                raise RuntimeError(f"Cube metadata omitted required {kind} for the workshop")
            return result

        return {
            "cube": {key: cube[key] for key in ("name", "title", "description") if key in cube},
            "measures": members("measures", MEASURES),
            "dimensions": members("dimensions", FILTER_VALUES),
            "filter_values": {member: list(values) for member, values in FILTER_VALUES.items()},
            "constraints": {"max_rows": 100, "measures_required": True,
                            "allowed_query_keys": sorted(QUERY_KEYS),
                            "filter_operators": ["equals", "notEquals"]},
            "grain_note": GRAIN_NOTE,
        }

    def validate_query(self, query):
        if not isinstance(query, dict) or set(query) - QUERY_KEYS:
            raise ValueError("Use a semantic query object with measures, dimensions, filters, order and limit only; SQL is not accepted")
        model = self.get_semantic_model()
        available_measures = {item["name"] for item in model["measures"]}
        available_dimensions = {item["name"] for item in model["dimensions"]}

        def checked_members(value, permitted, label, required=False):
            if (not isinstance(value, list) or len(value) > len(permitted)
                    or any(not isinstance(item, str) or item not in permitted for item in value)
                    or len(set(value)) != len(value) or required and not value):
                raise ValueError(f"{label} must contain distinct allowed semantic members: {', '.join(sorted(permitted))}")
            return list(value)

        measures = checked_members(query.get("measures", []), available_measures, "measures", required=True)
        dimensions = checked_members(query.get("dimensions", []), available_dimensions, "dimensions")
        limit = query.get("limit", 100)
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be an integer between 1 and 100")
        filters = query.get("filters", [])
        if not isinstance(filters, list) or len(filters) > 8:
            raise ValueError("filters must be a list with at most eight entries")
        clean_filters = []
        for item in filters:
            if not isinstance(item, dict) or set(item) != {"member", "operator", "values"}:
                raise ValueError("Each filter must contain exactly member, operator and values")
            member, operator, values = item["member"], item["operator"], item["values"]
            if (not isinstance(member, str) or member not in available_dimensions
                    or not isinstance(operator, str) or operator not in {"equals", "notEquals"}):
                raise ValueError("Only equals/notEquals filters on priority or status are supported")
            if (not isinstance(values, list) or not 1 <= len(values) <= len(FILTER_VALUES[member])
                    or any(not isinstance(value, str) or value not in FILTER_VALUES[member] for value in values)
                    or len(set(values)) != len(values)):
                raise ValueError(f"Filter values for {member} must come from {FILTER_VALUES[member]}")
            clean_filters.append({"member": member, "operator": operator, "values": list(values)})
        order = query.get("order", {})
        if (not isinstance(order, dict) or len(order) > len(measures) + len(dimensions)
                or any(member not in measures + dimensions or not isinstance(direction, str) or direction not in {"asc", "desc"}
                       for member, direction in order.items())):
            raise ValueError("order must map selected measures/dimensions to asc or desc")
        result = {"measures": measures, "limit": limit}
        if dimensions:
            result["dimensions"] = dimensions
        if clean_filters:
            result["filters"] = clean_filters
        if order:
            result["order"] = dict(order)
        return result

    def query_metrics(self, query):
        query = self.validate_query(query)
        deadline = time.monotonic() + self.query_timeout
        attempts = 0
        while time.monotonic() < deadline:
            attempts += 1
            response = self._request("POST", "/cubejs-api/v1/load",
                                     payload={"query": query, "cache": "no-cache"},
                                     timeout=max(0.1, min(30, deadline - time.monotonic())))
            if not isinstance(response, dict):
                raise RuntimeError("Cube returned a malformed metric response")
            if response.get("error") == "Continue wait":
                time.sleep(min(0.5, max(0, deadline - time.monotonic())))
                continue
            if response.get("error"):
                raise RuntimeError("Cube rejected the semantic query; inspect the Cube service logs")
            rows = response.get("data")
            expected = set(query["measures"] + query.get("dimensions", []))
            if (not isinstance(rows, list) or len(rows) > query["limit"]
                    or any(not isinstance(row, dict) or set(row) != expected for row in rows)):
                raise RuntimeError("Cube metric result has unexpected fields or exceeds the requested limit")
            if not query.get("dimensions") and len(rows) != 1:
                raise RuntimeError("An ungrouped count query must return exactly one aggregate row")
            for row in rows:
                for member in query["measures"]:
                    value = row[member]
                    if not (type(value) is int and value >= 0 or isinstance(value, str) and value.isascii() and value.isdigit()):
                        raise RuntimeError("Cube returned a count that is not an exact non-negative integer")
                for member in query.get("dimensions", []):
                    if row[member] not in FILTER_VALUES[member]:
                        raise RuntimeError("Cube returned an unknown event status or priority")
            groups = [tuple(row[member] for member in query.get("dimensions", [])) for row in rows]
            if len(set(groups)) != len(groups):
                raise RuntimeError("Cube returned duplicate aggregate groups")
            return {"status": "LIVE_CUBE_QUERY", "query": query, "data": rows,
                    "cache_policy": "no-cache", "attempts": attempts,
                    "returned_rows": len(rows),
                    "limit_reached": bool(query.get("dimensions")) and len(rows) >= query["limit"],
                    "last_refresh_time": response.get("lastRefreshTime"),
                    "used_pre_aggregations": response.get("usedPreAggregations", {}),
                    "grain_note": GRAIN_NOTE}
        raise TimeoutError(f"Cube did not finish the semantic query within {self.query_timeout}s")

    def explain_query(self, query):
        query = self.validate_query(query)
        response = self._request("GET", "/cubejs-api/v1/sql?" + urlencode({"query": json.dumps(query)}))
        statement = response.get("sql", {}).get("sql") if isinstance(response, dict) else None
        if (not isinstance(statement, list) or len(statement) != 2
                or not isinstance(statement[0], str) or not isinstance(statement[1], list)):
            raise RuntimeError("Cube omitted its generated parameterized SQL")
        return {"query": query, "sql": statement[0], "parameters": statement[1]}
