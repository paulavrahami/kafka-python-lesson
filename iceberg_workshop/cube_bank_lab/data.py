"""Small, deterministic synthetic banking/service fixtures for notebooks 07–08.

Money uses decimal strings, not binary floats. Every service event names both
its customer and representative; validation proves their branch ownership agrees.
These fixtures contain invented identities only.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal

SNAPSHOT_DATE = "2026-12-15"
CURRENCY = "ILS"

SCHEMAS = {
    "branch_managers": [("manager_id", "STRING"), ("manager_name", "STRING"),
                        ("branch_id", "STRING"), ("branch_name", "STRING")],
    "representatives": [("representative_id", "STRING"), ("representative_name", "STRING"),
                        ("manager_id", "STRING"), ("branch_id", "STRING")],
    "customers": [("customer_id", "STRING"), ("customer_name", "STRING"),
                  ("branch_id", "STRING"), ("representative_id", "STRING"),
                  ("snapshot_date", "DATE"), ("currency", "STRING")],
    "deposits": [("deposit_id", "STRING"), ("customer_id", "STRING"),
                 ("balance", "DECIMAL(18, 2)"), ("snapshot_date", "DATE"), ("currency", "STRING")],
    "loans": [("loan_id", "STRING"), ("customer_id", "STRING"),
              ("balance", "DECIMAL(18, 2)"), ("snapshot_date", "DATE"), ("currency", "STRING")],
    "service_events": [("event_id", "STRING"), ("ticket_id", "STRING"),
                       ("customer_id", "STRING"), ("representative_id", "STRING"),
                       ("event_time_ms", "BIGINT"), ("status", "STRING"), ("priority", "STRING")],
}
PRIMARY_KEYS = {"branch_managers": "manager_id", "representatives": "representative_id",
                "customers": "customer_id", "deposits": "deposit_id", "loans": "loan_id",
                "service_events": "event_id"}

PRODUCTS = {
    "Customers": {"base": "BankCustomersBase", "title": "מגש לקוחות",
                  "measures": ["customer_count"]},
    "Deposits": {"base": "BankDepositsBase", "title": "מגש פיקדונות",
                 "measures": ["deposit_count", "total_balance"]},
    "Loans": {"base": "BankLoansBase", "title": "מגש הלוואות",
              "measures": ["loan_count", "total_balance"]},
    "Service": {"base": "BankServiceBase", "title": "מגש שירות",
                "measures": ["event_count", "ticket_count"]},
    "Customer360": {"base": "BankCustomer360Base", "title": "מגש לקוח 360",
                    "measures": ["customer_count", "total_deposits", "total_loans",
                                 "service_event_count", "service_ticket_count"]},
    "Representatives": {"base": "BankRepresentativesBase", "title": "נציגי שירות",
                        "measures": ["representative_count"]},
    "BranchManagers": {"base": "BankBranchManagersBase", "title": "מנהלי סניפים",
                       "measures": ["manager_count"]},
}


def datasets() -> dict[str, list[dict]]:
    """Return new mutable copies; modifying a notebook copy cannot alter fixtures."""
    stamp = int(datetime(2026, 12, 15, 10, tzinfo=timezone.utc).timestamp() * 1000)
    data = {
        "branch_managers": [
            {"manager_id": "manager_101", "manager_name": "Dana Barak", "branch_id": "101", "branch_name": "Tel Aviv"},
            {"manager_id": "manager_202", "manager_name": "Sagi Tal", "branch_id": "202", "branch_name": "Haifa"},
        ],
        "representatives": [
            {"representative_id": "R101", "representative_name": "Roni Dayan", "manager_id": "manager_101", "branch_id": "101"},
            {"representative_id": "R202", "representative_name": "Maya Levi", "manager_id": "manager_202", "branch_id": "202"},
        ],
        "customers": [
            {"customer_id": "C001", "customer_name": "Noa Cohen", "branch_id": "101", "representative_id": "R101", "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY},
            {"customer_id": "C002", "customer_name": "Uri Levi", "branch_id": "202", "representative_id": "R202", "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY},
        ],
        "deposits": [], "loans": [], "service_events": [],
    }
    for prefix, customer, balances in (
        ("101", "C001", ("12000.00", "8000.00", "30000.00", "5000.00")),
        ("202", "C002", ("25000.00", "15000.00", "50000.00", "10000.00")),
    ):
        for index, balance in enumerate(balances[:2], 1):
            data["deposits"].append({"deposit_id": f"D{prefix}{index}", "customer_id": customer,
                                     "balance": balance, "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY})
        for index, balance in enumerate(balances[2:], 1):
            data["loans"].append({"loan_id": f"L{prefix}{index}", "customer_id": customer,
                                  "balance": balance, "snapshot_date": SNAPSHOT_DATE, "currency": CURRENCY})
        events = [(1, "open", "low" if prefix == "101" else "high"),
                  (1, "assigned", "high"), (2, "open", "medium" if prefix == "101" else "low")]
        for index, (ticket, status, priority) in enumerate(events, 1):
            data["service_events"].append({"event_id": f"E{prefix}{index}", "ticket_id": f"T{prefix}{ticket}",
                                           "customer_id": customer, "representative_id": "R" + prefix,
                                           "event_time_ms": stamp + index * 60000,
                                           "status": status, "priority": priority})
    validate_datasets(data)
    return deepcopy(data)


def validate_datasets(data: dict) -> None:
    """Reject orphan/mismatched ownership and conflicting ticket ownership."""
    if set(data) != set(SCHEMAS):
        raise ValueError("The fixture must contain exactly the six declared tables")
    for table, schema in SCHEMAS.items():
        rows, fields = data[table], {name for name, _ in schema}
        if not isinstance(rows, list) or not rows or any(set(row) != fields for row in rows):
            raise ValueError(f"Invalid columns in {table}")
        key = PRIMARY_KEYS[table]
        if len({row[key] for row in rows}) != len(rows):
            raise ValueError(f"Duplicate primary key in {table}")
    managers = {row["manager_id"]: row for row in data["branch_managers"]}
    reps = {row["representative_id"]: row for row in data["representatives"]}
    customers = {row["customer_id"]: row for row in data["customers"]}
    if len(managers) != 2 or len(reps) != 2 or len(customers) != 2:
        raise ValueError("This teaching dataset needs two managers, representatives and customers")
    if len({row["manager_id"] for row in reps.values()}) != 2:
        raise ValueError("The two representatives must report to different managers")
    for rep in reps.values():
        manager = managers.get(rep["manager_id"])
        if manager is None or manager["branch_id"] != rep["branch_id"]:
            raise ValueError("Representative and manager branch ownership disagree")
    for customer in customers.values():
        rep = reps.get(customer["representative_id"])
        if rep is None or rep["branch_id"] != customer["branch_id"]:
            raise ValueError("Customer and representative branch ownership disagree")
        if customer["snapshot_date"] != SNAPSHOT_DATE or customer["currency"] != CURRENCY:
            raise ValueError("Customer and financial snapshots must use the same date/currency")
    for table in ("deposits", "loans"):
        for row in data[table]:
            if row["customer_id"] not in customers:
                raise ValueError("Financial fact has an unknown customer")
            if row["snapshot_date"] != SNAPSHOT_DATE or row["currency"] != CURRENCY:
                raise ValueError("Do not sum different snapshot dates or currencies")
            if not isinstance(row["balance"], str) or Decimal(row["balance"]) < 0:
                raise ValueError("Balances must be nonnegative decimal strings")
    owners = {}
    for event in data["service_events"]:
        customer, rep = customers.get(event["customer_id"]), reps.get(event["representative_id"])
        if customer is None or rep is None or customer["branch_id"] != rep["branch_id"]:
            raise ValueError("Service event customer and representative ownership disagree")
        if customer["representative_id"] != event["representative_id"]:
            raise ValueError("Service event must name the customer's assigned representative")
        owner = (event["customer_id"], event["representative_id"])
        if event["ticket_id"] in owners and owners[event["ticket_id"]] != owner:
            raise ValueError("One ticket cannot belong to different customers or representatives")
        owners[event["ticket_id"]] = owner
        if event["status"] not in {"open", "assigned"} or event["priority"] not in {"low", "medium", "high"}:
            raise ValueError("Service fixtures are accepted event history, not current ticket state")


def expected_metrics(branch_id: str | None = None) -> dict[str, dict]:
    data = datasets()
    selected = {row["customer_id"] for row in data["customers"]
                if branch_id is None or row["branch_id"] == branch_id}
    deposits = [row for row in data["deposits"] if row["customer_id"] in selected]
    loans = [row for row in data["loans"] if row["customer_id"] in selected]
    service = [row for row in data["service_events"] if row["customer_id"] in selected]
    total_deposits = sum((Decimal(row["balance"]) for row in deposits), Decimal(0))
    total_loans = sum((Decimal(row["balance"]) for row in loans), Decimal(0))
    counts = {"event_count": len(service), "ticket_count": len({row["ticket_id"] for row in service})}
    return {
        "Customers": {"customer_count": len(selected)},
        "Deposits": {"deposit_count": len(deposits), "total_balance": str(total_deposits)},
        "Loans": {"loan_count": len(loans), "total_balance": str(total_loans)},
        "Service": counts,
        "Customer360": {"customer_count": len(selected), "total_deposits": str(total_deposits),
                        "total_loans": str(total_loans), "service_event_count": counts["event_count"],
                        "service_ticket_count": counts["ticket_count"]},
        "Representatives": {"representative_count": sum(branch_id is None or r["branch_id"] == branch_id for r in data["representatives"])},
        "BranchManagers": {"manager_count": sum(branch_id is None or r["branch_id"] == branch_id for r in data["branch_managers"])},
    }
