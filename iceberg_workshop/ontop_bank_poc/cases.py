"""Independent SQL/SPARQL cases for the exact deterministic bank fixtures.

CASES contains unrendered SQL with a ``{prefix}`` placeholder.  Call
``build_cases(namespace, qualified=True)`` for executable SQL.  SQL column
aliases and SPARQL variable names agree.  Compare rows as an unordered multiset
of complete rows (or sort both sides by all columns); database collations can
order case-mixed IDs differently.

Financial strings must be normalized with Decimal, not float.  Integer columns
include the 13-digit millisecond timestamps and must remain exact.  Optional
``expected_datatypes`` checks apply to the SPARQL JSON binding datatype URI.

The expected values are constants independently read from cube_bank_lab.data;
they are not computed from the SQL or the virtual-graph results under test.
"""
from __future__ import annotations

from copy import deepcopy

from .mapping import BASE_IRI, XSD_IRI, sql_prefix

PREFIXES = f"PREFIX bank: <{BASE_IRI}>\nPREFIX xsd: <{XSD_IRI}>\n"
SNAPSHOT = "2026-12-15"


def _case(name: str, query: str, sql: str, expected: list[dict], *,
          decimals: tuple[str, ...] = (), integers: tuple[str, ...] = (),
          datatypes: dict[str, str] | None = None, inference: bool = False) -> dict:
    item = {
        "name": name,
        "query": PREFIXES + query.strip() + "\n",
        "sql": sql.strip(),
        "expected": expected,
        "decimal_columns": list(decimals),
        "integer_columns": list(integers),
        "expected_datatypes": {key: XSD_IRI + value for key, value in (datatypes or {}).items()},
    }
    if inference:
        item["inference_required"] = True
        item["expected_without_ontology"] = [{key: 0 for key in expected[0]}]
    return item


CASES = [
    _case(
        "01_customers",
        """
SELECT ?customer_id ?customer_name ?branch_id ?snapshot_date ?currency
WHERE {
  ?customer a bank:Customer ; bank:customerId ?customer_id ;
      bank:customerName ?customer_name ; bank:branchId ?branch_id ;
      bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
}
ORDER BY ?customer_id
""",
        """
SELECT customer_id, customer_name, branch_id, snapshot_date, currency
FROM {prefix}.customers ORDER BY customer_id
""",
        [
            {"customer_id": "C001", "customer_name": "Noa Cohen", "branch_id": "101", "snapshot_date": SNAPSHOT, "currency": "ILS"},
            {"customer_id": "C002", "customer_name": "Uri Levi", "branch_id": "202", "snapshot_date": SNAPSHOT, "currency": "ILS"},
        ],
        datatypes={"customer_id": "string", "branch_id": "string", "snapshot_date": "date"},
    ),
    _case(
        "02_loan_values_and_types",
        """
SELECT ?loan_id ?customer_id ?balance ?snapshot_date ?currency
WHERE {
  ?loan a bank:Loan ; bank:loanId ?loan_id ; bank:customer ?customer ;
      bank:balance ?balance ; bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
  ?customer bank:customerId ?customer_id .
  FILTER(?snapshot_date = "2026-12-15"^^xsd:date && ?currency = "ILS")
}
ORDER BY ?loan_id
""",
        """
SELECT l.loan_id, c.customer_id, l.balance, l.snapshot_date, l.currency
FROM {prefix}.loans l
JOIN {prefix}.customers c ON c.customer_id = l.customer_id
WHERE l.snapshot_date = DATE '2026-12-15' AND l.currency = 'ILS'
ORDER BY l.loan_id
""",
        [
            {"loan_id": "L1011", "customer_id": "C001", "balance": "30000.00", "snapshot_date": SNAPSHOT, "currency": "ILS"},
            {"loan_id": "L1012", "customer_id": "C001", "balance": "5000.00", "snapshot_date": SNAPSHOT, "currency": "ILS"},
            {"loan_id": "L2021", "customer_id": "C002", "balance": "50000.00", "snapshot_date": SNAPSHOT, "currency": "ILS"},
            {"loan_id": "L2022", "customer_id": "C002", "balance": "10000.00", "snapshot_date": SNAPSHOT, "currency": "ILS"},
        ],
        decimals=("balance",), datatypes={"balance": "decimal", "snapshot_date": "date"},
    ),
    _case(
        "03_service_values_bigint",
        """
SELECT ?event_id ?ticket_id ?event_time_ms ?status ?priority
WHERE {
  ?event a bank:ServiceEvent ; bank:eventId ?event_id ; bank:ticketId ?ticket_id ;
      bank:eventTimeMs ?event_time_ms ; bank:status ?status ; bank:priority ?priority .
}
ORDER BY ?event_id
""",
        """
SELECT event_id, ticket_id, event_time_ms, status, priority
FROM {prefix}.service_events ORDER BY event_id
""",
        [
            {"event_id": "E1011", "ticket_id": "T1011", "event_time_ms": 1797328860000, "status": "open", "priority": "low"},
            {"event_id": "E1012", "ticket_id": "T1011", "event_time_ms": 1797328920000, "status": "assigned", "priority": "high"},
            {"event_id": "E1013", "ticket_id": "T1012", "event_time_ms": 1797328980000, "status": "open", "priority": "medium"},
            {"event_id": "E2021", "ticket_id": "T2021", "event_time_ms": 1797328860000, "status": "open", "priority": "high"},
            {"event_id": "E2022", "ticket_id": "T2021", "event_time_ms": 1797328920000, "status": "assigned", "priority": "high"},
            {"event_id": "E2023", "ticket_id": "T2022", "event_time_ms": 1797328980000, "status": "open", "priority": "low"},
        ],
        integers=("event_time_ms",), datatypes={"event_time_ms": "integer"},
    ),
    _case(
        "04_deposits_by_branch",
        """
SELECT ?branch_id ?snapshot_date ?currency
       (COUNT(DISTINCT ?deposit) AS ?deposit_count) (SUM(?balance) AS ?total_deposits)
WHERE {
  ?deposit a bank:Deposit ; bank:customer ?customer ; bank:balance ?balance ;
      bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
  ?customer bank:branchId ?branch_id ; bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
  FILTER(?snapshot_date = "2026-12-15"^^xsd:date && ?currency = "ILS")
}
GROUP BY ?branch_id ?snapshot_date ?currency
ORDER BY ?branch_id
""",
        """
SELECT c.branch_id, d.snapshot_date, d.currency,
       COUNT(DISTINCT d.deposit_id) AS deposit_count, SUM(d.balance) AS total_deposits
FROM {prefix}.deposits d
JOIN {prefix}.customers c ON c.customer_id = d.customer_id
  AND c.snapshot_date = d.snapshot_date AND c.currency = d.currency
WHERE d.snapshot_date = DATE '2026-12-15' AND d.currency = 'ILS'
GROUP BY c.branch_id, d.snapshot_date, d.currency ORDER BY c.branch_id
""",
        [
            {"branch_id": "101", "snapshot_date": SNAPSHOT, "currency": "ILS", "deposit_count": 2, "total_deposits": "20000.00"},
            {"branch_id": "202", "snapshot_date": SNAPSHOT, "currency": "ILS", "deposit_count": 2, "total_deposits": "40000.00"},
        ],
        decimals=("total_deposits",), integers=("deposit_count",),
    ),
    _case(
        "05_loans_by_branch",
        """
SELECT ?branch_id ?snapshot_date ?currency
       (COUNT(DISTINCT ?loan) AS ?loan_count) (SUM(?balance) AS ?total_loans)
WHERE {
  ?loan a bank:Loan ; bank:customer ?customer ; bank:balance ?balance ;
      bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
  ?customer bank:branchId ?branch_id ; bank:snapshotDate ?snapshot_date ; bank:currency ?currency .
  FILTER(?snapshot_date = "2026-12-15"^^xsd:date && ?currency = "ILS")
}
GROUP BY ?branch_id ?snapshot_date ?currency
ORDER BY ?branch_id
""",
        """
SELECT c.branch_id, l.snapshot_date, l.currency,
       COUNT(DISTINCT l.loan_id) AS loan_count, SUM(l.balance) AS total_loans
FROM {prefix}.loans l
JOIN {prefix}.customers c ON c.customer_id = l.customer_id
  AND c.snapshot_date = l.snapshot_date AND c.currency = l.currency
WHERE l.snapshot_date = DATE '2026-12-15' AND l.currency = 'ILS'
GROUP BY c.branch_id, l.snapshot_date, l.currency ORDER BY c.branch_id
""",
        [
            {"branch_id": "101", "snapshot_date": SNAPSHOT, "currency": "ILS", "loan_count": 2, "total_loans": "35000.00"},
            {"branch_id": "202", "snapshot_date": SNAPSHOT, "currency": "ILS", "loan_count": 2, "total_loans": "60000.00"},
        ],
        decimals=("total_loans",), integers=("loan_count",),
    ),
    _case(
        "06_events_and_distinct_tickets",
        """
SELECT ?customer_id ?representative_id ?branch_id
       (COUNT(DISTINCT ?event) AS ?event_count) (COUNT(DISTINCT ?ticket_id) AS ?ticket_count)
WHERE {
  ?event a bank:ServiceEvent ; bank:customer ?customer ;
      bank:representative ?representative ; bank:ticketId ?ticket_id .
  ?customer bank:customerId ?customer_id ; bank:representative ?representative ; bank:branchId ?branch_id .
  ?representative bank:representativeId ?representative_id ; bank:branchId ?branch_id .
}
GROUP BY ?customer_id ?representative_id ?branch_id
ORDER BY ?customer_id
""",
        """
SELECT c.customer_id, r.representative_id, c.branch_id,
       COUNT(DISTINCT e.event_id) AS event_count, COUNT(DISTINCT e.ticket_id) AS ticket_count
FROM {prefix}.service_events e
JOIN {prefix}.customers c ON c.customer_id = e.customer_id
  AND c.representative_id = e.representative_id
JOIN {prefix}.representatives r ON r.representative_id = e.representative_id
  AND r.branch_id = c.branch_id
GROUP BY c.customer_id, r.representative_id, c.branch_id ORDER BY c.customer_id
""",
        [
            {"customer_id": "C001", "representative_id": "R101", "branch_id": "101", "event_count": 3, "ticket_count": 2},
            {"customer_id": "C002", "representative_id": "R202", "branch_id": "202", "event_count": 3, "ticket_count": 2},
        ],
        integers=("event_count", "ticket_count"),
    ),
    _case(
        "07_customer_representative_manager_join",
        """
SELECT ?customer_id ?representative_id ?manager_id ?branch_id ?branch_name
WHERE {
  ?customer a bank:Customer ; bank:customerId ?customer_id ;
      bank:representative ?representative ; bank:branch ?branch .
  ?representative a bank:Representative ; bank:representativeId ?representative_id ;
      bank:manager ?manager ; bank:branch ?branch .
  ?manager a bank:BranchManager ; bank:managerId ?manager_id ; bank:branch ?branch .
  ?branch a bank:Branch ; bank:branchId ?branch_id ; bank:branchName ?branch_name .
}
ORDER BY ?customer_id
""",
        """
SELECT c.customer_id, r.representative_id, m.manager_id, c.branch_id, m.branch_name
FROM {prefix}.customers c
JOIN {prefix}.representatives r ON r.representative_id = c.representative_id
  AND r.branch_id = c.branch_id
JOIN {prefix}.branch_managers m ON m.manager_id = r.manager_id
  AND m.branch_id = c.branch_id
ORDER BY c.customer_id
""",
        [
            {"customer_id": "C001", "representative_id": "R101", "manager_id": "manager_101", "branch_id": "101", "branch_name": "Tel Aviv"},
            {"customer_id": "C002", "representative_id": "R202", "manager_id": "manager_202", "branch_id": "202", "branch_name": "Haifa"},
        ],
    ),
    _case(
        "08_employee_subclass_inference",
        """
SELECT (COUNT(DISTINCT ?employee) AS ?employee_count)
WHERE { ?employee a bank:Employee . }
""",
        """
SELECT COUNT(*) AS employee_count
FROM (
  SELECT CONCAT('manager/', manager_id) AS employee_key FROM {prefix}.branch_managers
  UNION ALL
  SELECT CONCAT('representative/', representative_id) AS employee_key FROM {prefix}.representatives
) employees
""",
        [{"employee_count": 4}], integers=("employee_count",), inference=True,
    ),
    _case(
        "09_financial_product_subclass_inference",
        """
SELECT (COUNT(DISTINCT ?product) AS ?product_count)
WHERE { ?product a bank:FinancialProduct . }
""",
        """
SELECT COUNT(*) AS product_count
FROM (
  SELECT CONCAT('deposit/', deposit_id) AS product_key FROM {prefix}.deposits
  UNION ALL
  SELECT CONCAT('loan/', loan_id) AS product_key FROM {prefix}.loans
) products
""",
        [{"product_count": 8}], integers=("product_count",), inference=True,
    ),
    _case(
        "10_customer360_independent_aggregates",
        """
SELECT ?customer_id ?total_deposits ?total_loans ?event_count ?ticket_count
WHERE {
  ?customer a bank:Customer ; bank:customerId ?customer_id .
  {
    SELECT ?customer (SUM(?deposit_balance) AS ?total_deposits)
    WHERE {
      ?deposit a bank:Deposit ; bank:customer ?customer ; bank:balance ?deposit_balance ;
          bank:snapshotDate "2026-12-15"^^xsd:date ; bank:currency "ILS" .
    }
    GROUP BY ?customer
  }
  {
    SELECT ?customer (SUM(?loan_balance) AS ?total_loans)
    WHERE {
      ?loan a bank:Loan ; bank:customer ?customer ; bank:balance ?loan_balance ;
          bank:snapshotDate "2026-12-15"^^xsd:date ; bank:currency "ILS" .
    }
    GROUP BY ?customer
  }
  {
    SELECT ?customer (COUNT(DISTINCT ?event) AS ?event_count)
           (COUNT(DISTINCT ?ticket_id) AS ?ticket_count)
    WHERE {
      ?event a bank:ServiceEvent ; bank:customer ?customer ; bank:ticketId ?ticket_id .
    }
    GROUP BY ?customer
  }
}
ORDER BY ?customer_id
""",
        """
SELECT c.customer_id, d.total_deposits, l.total_loans, s.event_count, s.ticket_count
FROM {prefix}.customers c
JOIN (
  SELECT customer_id, SUM(balance) AS total_deposits
  FROM {prefix}.deposits
  WHERE snapshot_date = DATE '2026-12-15' AND currency = 'ILS'
  GROUP BY customer_id
) d ON d.customer_id = c.customer_id
JOIN (
  SELECT customer_id, SUM(balance) AS total_loans
  FROM {prefix}.loans
  WHERE snapshot_date = DATE '2026-12-15' AND currency = 'ILS'
  GROUP BY customer_id
) l ON l.customer_id = c.customer_id
JOIN (
  SELECT customer_id, COUNT(DISTINCT event_id) AS event_count,
         COUNT(DISTINCT ticket_id) AS ticket_count
  FROM {prefix}.service_events GROUP BY customer_id
) s ON s.customer_id = c.customer_id
ORDER BY c.customer_id
""",
        [
            {"customer_id": "C001", "total_deposits": "20000.00", "total_loans": "35000.00", "event_count": 3, "ticket_count": 2},
            {"customer_id": "C002", "total_deposits": "40000.00", "total_loans": "60000.00", "event_count": 3, "ticket_count": 2},
        ],
        decimals=("total_deposits", "total_loans"), integers=("event_count", "ticket_count"),
    ),
]


def build_cases(namespace: str, qualified: bool = True) -> list[dict]:
    """Render only SQL prefixes and return independent mutable case dictionaries."""
    prefix = sql_prefix(namespace, qualified)
    result = deepcopy(CASES)
    for case in result:
        case["sql"] = case["sql"].format(prefix=prefix)
    return result
