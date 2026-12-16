"""Render explicit Cube models and independent direct-SQL verification queries.

The SQL engine reads Iceberg through Doris. Cube's public views are the only
semantic query surface; raw cubes stay private in both teaching modes.
"""
from __future__ import annotations

import json
import re

from .data import PRODUCTS


def valid_namespace(namespace):
    if not isinstance(namespace, str) or not re.fullmatch(r"lab_[a-z0-9_]{1,48}", namespace):
        raise ValueError("A validated lab namespace is required")
    return namespace


def product_sql(namespace):
    """One row per source fact, or per customer for the independently aggregated 360."""
    prefix = "lake." + valid_namespace(namespace)
    owner_join = f"""JOIN {prefix}.representatives r
  ON r.representative_id = c.representative_id AND r.branch_id = c.branch_id
JOIN {prefix}.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = c.branch_id"""
    owner_columns = """c.customer_id, c.customer_name, c.branch_id,
  c.representative_id, r.representative_name, r.manager_id,
  m.manager_name, m.branch_name"""
    result = {
        "Customers": f"""SELECT {owner_columns}, c.snapshot_date, c.currency
FROM {prefix}.customers c
{owner_join}""",
        "Service": f"""SELECT e.event_id, e.ticket_id, e.event_time_ms, e.status, e.priority,
  {owner_columns}
FROM {prefix}.service_events e
JOIN {prefix}.customers c ON c.customer_id = e.customer_id
  AND c.representative_id = e.representative_id
{owner_join}""",
        "Representatives": f"""SELECT r.representative_id, r.representative_name,
  r.manager_id, r.branch_id, m.manager_name, m.branch_name
FROM {prefix}.representatives r
JOIN {prefix}.branch_managers m
  ON m.manager_id = r.manager_id AND m.branch_id = r.branch_id""",
        "BranchManagers": f"SELECT manager_id, manager_name, branch_id, branch_name FROM {prefix}.branch_managers",
    }
    for product, table, key in (("Deposits", "deposits", "deposit_id"), ("Loans", "loans", "loan_id")):
        result[product] = f"""SELECT f.{key}, f.balance, f.snapshot_date, f.currency,
  {owner_columns}
FROM {prefix}.{table} f
JOIN {prefix}.customers c ON c.customer_id = f.customer_id
  AND c.snapshot_date = f.snapshot_date AND c.currency = f.currency
{owner_join}"""
    # Each fact is aggregated BEFORE any fact-to-fact join. Two deposits x two
    # loans x three service events must never multiply a customer's balances.
    result["Customer360"] = f"""SELECT {owner_columns}, c.snapshot_date, c.currency,
  COALESCE(d.total_deposits, 0) AS total_deposits,
  COALESCE(l.total_loans, 0) AS total_loans,
  COALESCE(s.service_event_count, 0) AS service_event_count,
  COALESCE(s.service_ticket_count, 0) AS service_ticket_count
FROM {prefix}.customers c
{owner_join}
LEFT JOIN (
  SELECT customer_id, snapshot_date, currency, SUM(balance) AS total_deposits
  FROM {prefix}.deposits GROUP BY customer_id, snapshot_date, currency
) d ON d.customer_id = c.customer_id
  AND d.snapshot_date = c.snapshot_date AND d.currency = c.currency
LEFT JOIN (
  SELECT customer_id, snapshot_date, currency, SUM(balance) AS total_loans
  FROM {prefix}.loans GROUP BY customer_id, snapshot_date, currency
) l ON l.customer_id = c.customer_id
  AND l.snapshot_date = c.snapshot_date AND l.currency = c.currency
LEFT JOIN (
  SELECT customer_id, COUNT(*) AS service_event_count,
    COUNT(DISTINCT ticket_id) AS service_ticket_count
  FROM {prefix}.service_events GROUP BY customer_id
) s ON s.customer_id = c.customer_id"""
    return result


OWNER_DIMENSIONS = ["customer_id", "customer_name", "branch_id", "branch_name",
                    "representative_id", "representative_name", "manager_id", "manager_name"]
DIMENSIONS = {
    "Customers": OWNER_DIMENSIONS + ["snapshot_date", "currency"],
    "Deposits": ["deposit_id"] + OWNER_DIMENSIONS + ["snapshot_date", "currency"],
    "Loans": ["loan_id"] + OWNER_DIMENSIONS + ["snapshot_date", "currency"],
    "Service": ["event_id", "ticket_id", "event_time_ms", "status", "priority"] + OWNER_DIMENSIONS,
    "Customer360": OWNER_DIMENSIONS + ["snapshot_date", "currency"],
    "Representatives": ["representative_id", "representative_name", "manager_id", "manager_name", "branch_id", "branch_name"],
    "BranchManagers": ["manager_id", "manager_name", "branch_id", "branch_name"],
}
KEYS = {"Customers": "customer_id", "Deposits": "deposit_id", "Loans": "loan_id",
        "Service": "event_id", "Customer360": "customer_id",
        "Representatives": "representative_id", "BranchManagers": "manager_id"}
GRAINS = {
    "Customers": "לקוח אחד בתאריך החתך; השיוך לנציג ולמנהל חד־ערכי.",
    "Deposits": "פיקדון אחד בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
    "Loans": "הלוואה אחת בתאריך החתך 2026-12-15, במטבע ILS; יתרות אינן מצטברות לאורך זמן.",
    "Service": "אירוע שירות תקין אחד; מספר פניות ייחודיות הוא COUNT DISTINCT. סטטוס ועדיפות בעת האירוע, לא בהכרח המצב הנוכחי.",
    "Customer360": "לקוח אחד: כל טבלת עובדות סוכמה בנפרד לפני החיבור. יתרות בתאריך החתך ובמטבע ILS; שירות הוא היסטוריית כל האירועים בדוגמה.",
    "Representatives": "נציג אחד הכפוף למנהל סניף אחד.",
    "BranchManagers": "מנהל סניף אחד לכל סניף סינתטי.",
}
TITLES = {
    "customer_id": "מזהה לקוח", "customer_name": "שם לקוח", "branch_id": "מזהה סניף",
    "branch_name": "שם סניף", "representative_id": "מזהה נציג", "representative_name": "שם נציג",
    "manager_id": "מזהה מנהל", "manager_name": "שם מנהל", "snapshot_date": "תאריך חתך",
    "currency": "מטבע", "deposit_id": "מזהה פיקדון", "loan_id": "מזהה הלוואה",
    "event_id": "מזהה אירוע", "ticket_id": "מזהה פנייה", "event_time_ms": "זמן אירוע במילישניות UTC",
    "status": "סטטוס בעת האירוע", "priority": "עדיפות בעת האירוע",
    "customer_count": "מספר לקוחות", "deposit_count": "מספר פיקדונות", "loan_count": "מספר הלוואות",
    "total_balance": "סך יתרה בשקלים", "event_count": "מספר אירועי שירות",
    "ticket_count": "מספר פניות ייחודיות", "total_deposits": "סך יתרות פיקדונות בשקלים",
    "total_loans": "סך יתרות הלוואות בשקלים", "service_event_count": "מספר אירועי שירות",
    "service_ticket_count": "מספר פניות ייחודיות", "representative_count": "מספר נציגים",
    "manager_count": "מספר מנהלים",
}


def metric_definition(product, member):
    result = {"title": TITLES[member]}
    if member == "ticket_count":
        result.update(sql="ticket_id", type="countDistinct")
    elif member in {"total_balance", "total_deposits", "total_loans", "service_event_count", "service_ticket_count"}:
        result.update(sql="balance" if member == "total_balance" else member, type="sum")
    else:
        result.update(type="count")
    if product == "Service" or member.startswith("service_"):
        result["description"] = GRAINS["Service"]
    return result


def render_model(namespace):
    sql = product_sql(namespace)
    output = ["// Generated from cube_bank_lab.models; no credentials are embedded.\n"
              "// Production mode + private base cubes + view policies are required.\n"]
    dump = lambda value: json.dumps(value, ensure_ascii=False, indent=2)
    for name, spec in PRODUCTS.items():
        dimensions = {}
        for member in DIMENSIONS[name]:
            dimensions[member] = {"sql": member, "type": "number" if member == "event_time_ms" else "time" if member == "snapshot_date" else "string",
                                  "title": TITLES[member]}
            if member == KEYS[name]:
                dimensions[member].update(primaryKey=True, public=True)
        measures = {m: metric_definition(name, m) for m in spec["measures"]}
        output.append(f"cube('{spec['base']}', {{\n  public: false,\n  sql: `{sql[name]}`,\n"
                      f"  title: {dump(spec['title'])},\n  description: {dump(GRAINS[name])},\n"
                      f"  measures: {dump(measures)},\n  dimensions: {dump(dimensions)},\n}});\n")
        includes = spec["measures"] + DIMENSIONS[name]
        output.append(f"view('{name}', {{\n  public: true,\n  title: {dump(spec['title'])},\n"
                      f"  description: {dump(GRAINS[name])},\n"
                      "  access_policy: [\n"
                      "    { group: 'demo_all', member_level: { includes: '*' },\n"
                      "      row_level: { allow_all: true } },\n"
                      "    { group: 'branch_manager', member_level: { includes: '*' },\n"
                      "      row_level: { filters: [\n"
                      "        { member: 'branch_id', operator: 'equals',\n"
                      "          values: [securityContext.branch_id] }\n"
                      "      ] } },\n"
                      "  ],\n"
                      f"  cubes: [{{ join_path: {spec['base']}, includes: {dump(includes)} }}],\n}});\n")
    return "\n".join(output)


def direct_metric_sql(namespace, product, branch_id=None):
    """Direct source-table totals are independent of the semantic model SQL."""
    prefix = "lake." + valid_namespace(namespace)
    if product not in PRODUCTS or branch_id not in {None, "101", "202"}:
        raise ValueError("Unknown product or branch")
    where = "" if branch_id is None else f" WHERE branch_id = '{branch_id}'"
    scope = f"SELECT customer_id FROM {prefix}.customers{where}"
    selected = f" WHERE customer_id IN ({scope})"
    if product in {"Customers", "Representatives", "BranchManagers"}:
        table, metric = {"Customers": ("customers", "customer_count"), "Representatives": ("representatives", "representative_count"),
                         "BranchManagers": ("branch_managers", "manager_count")}[product]
        return f"SELECT COUNT(*) AS {metric} FROM {prefix}.{table}{where}"
    if product in {"Deposits", "Loans"}:
        table, metric = ("deposits", "deposit_count") if product == "Deposits" else ("loans", "loan_count")
        return f"SELECT COUNT(*) AS {metric}, SUM(balance) AS total_balance FROM {prefix}.{table}{selected}"
    if product == "Service":
        return f"SELECT COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count FROM {prefix}.service_events{selected}"
    return f"""SELECT
  (SELECT COUNT(*) FROM {prefix}.customers{where}) AS customer_count,
  (SELECT SUM(balance) FROM {prefix}.deposits{selected}) AS total_deposits,
  (SELECT SUM(balance) FROM {prefix}.loans{selected}) AS total_loans,
  (SELECT COUNT(*) FROM {prefix}.service_events{selected}) AS service_event_count,
  (SELECT COUNT(DISTINCT ticket_id) FROM {prefix}.service_events{selected}) AS service_ticket_count"""
