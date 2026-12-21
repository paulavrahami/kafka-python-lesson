"""Generate a read-only OBDA mapping over the six existing bank source tables.

``qualified=True`` uses the actual Iceberg catalog path ``lake.<namespace>``.
``qualified=False`` is an explicitly separate two-part SQL fallback, for example
when testing internal relational views.  It must not be reported as a successful
three-part-catalog test.

The original fixtures contain one snapshot (2026-12-15, ILS).  Product resources
are identified by loan/deposit ID here.  Before introducing multiple snapshots,
model balance observations with their own date/currency-aware identifiers.

No permission rule is expressed by this mapping.  A WHERE condition in a SPARQL
query is an analytical filter, not authentication or row-level authorization.
"""
from __future__ import annotations

import re

BASE_IRI = "https://example.org/bank/"
XSD_IRI = "http://www.w3.org/2001/XMLSchema#"


def sql_prefix(namespace: str, qualified: bool = True) -> str:
    """Validate a bare database/namespace identifier and return its SQL prefix."""
    if not isinstance(namespace, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,62}", namespace):
        raise ValueError("namespace must be a single SQL identifier")
    if type(qualified) is not bool:
        raise TypeError("qualified must be a bool")
    return ("lake." if qualified else "") + namespace


def _iri(kind: str, column: str) -> str:
    return "<" + BASE_IRI + kind + "/{" + column + "}>"


def _block(mapping_id: str, table: str, columns: tuple[str, ...], target: str,
           prefix: str) -> str:
    # Aliases intentionally keep every projected label explicit.  JDBC metadata
    # and SQL rewriting are part of the live compatibility test.
    projection = ", ".join(f"{column} AS {column}" for column in columns)
    return (f"mappingId\t{mapping_id}\n"
            f"target\t{target}\n"
            f"source\tSELECT {projection} FROM {prefix}.{table}")


def build_mapping(namespace: str, qualified: bool = True) -> str:
    """Return a complete native Ontop OBDA document; no data is materialized."""
    prefix = sql_prefix(namespace, qualified)
    customer = _iri("customer", "customer_id")
    representative = _iri("representative", "representative_id")
    manager = _iri("manager", "manager_id")
    branch = _iri("branch", "branch_id")

    specs = [
        (
            "branch_managers", "branch_managers",
            ("manager_id", "manager_name", "branch_id", "branch_name"),
            f"{manager} a bank:BranchManager ; bank:managerId {{manager_id}}^^xsd:string ; "
            "bank:personId {manager_id}^^xsd:string ; bank:personName {manager_name}^^xsd:string ; "
            f"bank:branch {branch} ; bank:branchId {{branch_id}}^^xsd:string . "
            f"{branch} a bank:Branch ; bank:branchId {{branch_id}}^^xsd:string ; "
            "bank:branchName {branch_name}^^xsd:string .",
        ),
        (
            "representatives", "representatives",
            ("representative_id", "representative_name", "manager_id", "branch_id"),
            f"{representative} a bank:Representative ; "
            "bank:representativeId {representative_id}^^xsd:string ; "
            "bank:personId {representative_id}^^xsd:string ; "
            "bank:personName {representative_name}^^xsd:string ; "
            f"bank:manager {manager} ; bank:branch {branch} ; "
            "bank:branchId {branch_id}^^xsd:string .",
        ),
        (
            "customers", "customers",
            ("customer_id", "customer_name", "branch_id", "representative_id", "snapshot_date", "currency"),
            f"{customer} a bank:Customer ; bank:customerId {{customer_id}}^^xsd:string ; "
            "bank:customerName {customer_name}^^xsd:string ; "
            f"bank:branch {branch} ; bank:branchId {{branch_id}}^^xsd:string ; "
            f"bank:representative {representative} ; "
            "bank:snapshotDate {snapshot_date}^^xsd:date ; bank:currency {currency}^^xsd:string .",
        ),
        (
            "deposits", "deposits",
            ("deposit_id", "customer_id", "balance", "snapshot_date", "currency"),
            f"{_iri('deposit', 'deposit_id')} a bank:Deposit ; "
            "bank:depositId {deposit_id}^^xsd:string ; "
            f"bank:customer {customer} ; bank:balance {{balance}}^^xsd:decimal ; "
            "bank:snapshotDate {snapshot_date}^^xsd:date ; bank:currency {currency}^^xsd:string .",
        ),
        (
            "loans", "loans",
            ("loan_id", "customer_id", "balance", "snapshot_date", "currency"),
            f"{_iri('loan', 'loan_id')} a bank:Loan ; bank:loanId {{loan_id}}^^xsd:string ; "
            f"bank:customer {customer} ; bank:balance {{balance}}^^xsd:decimal ; "
            "bank:snapshotDate {snapshot_date}^^xsd:date ; bank:currency {currency}^^xsd:string .",
        ),
        (
            "service_events", "service_events",
            ("event_id", "ticket_id", "customer_id", "representative_id", "event_time_ms", "status", "priority"),
            f"{_iri('event', 'event_id')} a bank:ServiceEvent ; "
            "bank:eventId {event_id}^^xsd:string ; bank:ticketId {ticket_id}^^xsd:string ; "
            f"bank:customer {customer} ; bank:representative {representative} ; "
            "bank:eventTimeMs {event_time_ms}^^xsd:integer ; "
            "bank:status {status}^^xsd:string ; bank:priority {priority}^^xsd:string .",
        ),
    ]
    header = (
        "[PrefixDeclaration]\n"
        f"bank:\t{BASE_IRI}\n"
        f"xsd:\t{XSD_IRI}\n"
        "rdf:\thttp://www.w3.org/1999/02/22-rdf-syntax-ns#\n"
        "rdfs:\thttp://www.w3.org/2000/01/rdf-schema#\n"
        "owl:\thttp://www.w3.org/2002/07/owl#\n\n"
        "[MappingDeclaration] @collection [[\n"
    )
    return header + "\n\n".join(_block(*spec, prefix) for spec in specs) + "\n]]\n"

