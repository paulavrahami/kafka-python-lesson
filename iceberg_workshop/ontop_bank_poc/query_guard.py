"""Validate a bounded SELECT over this lab's mapped bank vocabulary.

The RDFLib parser is the authority for query form, graph access, functions and
IRIs. A lexical mask is used only to locate an already parsed outer LIMIT; it
does not implement SPARQL validation. Re-parsing verifies the modified limit.
Nothing in this module executes SPARQL or dereferences an IRI.
"""
from __future__ import annotations

import re
from dataclasses import dataclass

from .mapping import BASE_IRI, XSD_IRI

MAX_ROWS = 200
FETCH_LIMIT = MAX_ROWS + 1
MAX_QUERY_CHARS = 20000
FN_IRI = "http://www.w3.org/2005/xpath-functions#"
STANDARD_NAMESPACES = frozenset({
    XSD_IRI, FN_IRI, "http://www.w3.org/1999/02/22-rdf-syntax-ns#",
    "http://www.w3.org/2000/01/rdf-schema#", "http://www.w3.org/2002/07/owl#",
})
SAFE_FUNCTION_IRIS = frozenset(
    XSD_IRI + name for name in (
        "string", "boolean", "integer", "decimal", "float", "double",
        "date", "dateTime", "time",
    )
) | frozenset(
    FN_IRI + name for name in (
        "abs", "ceiling", "floor", "round", "concat", "contains", "starts-with",
        "ends-with", "string-length", "substring", "substring-before",
        "substring-after", "upper-case", "lower-case", "encode-for-uri",
        "replace", "matches", "year-from-dateTime", "month-from-dateTime",
        "day-from-dateTime", "hours-from-dateTime", "minutes-from-dateTime",
        "seconds-from-dateTime", "timezone-from-dateTime",
    )
)


class QueryGuardError(ValueError):
    """A fixed, credential-free explanation of a rejected query."""


@dataclass(frozen=True)
class GuardedQuery:
    sparql: str
    requested_limit: int | None
    fetch_limit: int
    limit_applied: bool


def _parse(query):
    try:
        from rdflib.plugins.sparql.parser import parseQuery
    except ImportError:
        raise QueryGuardError(
            "Install ontop_bank_poc/chat_requirements.txt in this notebook kernel."
        ) from None
    try:
        parsed = parseQuery(query)
    except Exception:
        raise QueryGuardError("Only one well-formed SPARQL SELECT query is permitted.") from None
    if len(parsed) != 2 or getattr(parsed[1], "name", None) != "SelectQuery":
        raise QueryGuardError("Only SPARQL SELECT is permitted; updates and other query forms are blocked.")
    return parsed


def _walk(node):
    from pyparsing import ParseResults
    yield node
    if isinstance(node, dict):
        for value in node.values():
            yield from _walk(value)
    elif isinstance(node, (list, tuple, ParseResults)):
        for value in node:
            yield from _walk(value)


def _vocabulary(ontology, mapping):
    from rdflib import Graph, URIRef
    if not isinstance(ontology, str) or not ontology.strip() or not isinstance(mapping, str) or not mapping.strip():
        raise QueryGuardError("The running lab must expose its actual ontology and mapping.")
    try:
        graph = Graph().parse(data=ontology, format="turtle")
    except Exception:
        raise QueryGuardError("The lab ontology could not be parsed as Turtle.") from None
    terms = {str(term) for triple in graph for term in triple
             if isinstance(term, URIRef) and str(term).startswith(BASE_IRI)}
    if not terms:
        raise QueryGuardError("The lab ontology does not declare the bank vocabulary.")
    templates, namespaces = [], {BASE_IRI, *STANDARD_NAMESPACES}
    # Read only mapping targets, never connection properties or expected rows.
    targets = "\n".join(re.findall(r"^\s*target[ \t]+(.*)$", mapping, re.MULTILINE))
    for template in re.findall(r"<([^<>]+)>", targets):
        if not template.startswith(BASE_IRI) or "{" not in template:
            continue
        parts = re.split(r"(\{[A-Za-z_][A-Za-z0-9_]*\})", template)
        expression = "".join(r"[^/#?<>\\\s]+" if part.startswith("{")
                             else re.escape(part) for part in parts)
        templates.append(re.compile(expression))
        namespaces.add(template.split("{", 1)[0])
    return terms, templates, namespaces


def _validate_tree(parsed, vocabulary):
    from rdflib import URIRef, Literal
    from rdflib.namespace import RDF, RDFS, OWL, XSD
    from rdflib.plugins.sparql.parserutils import CompValue

    terms, templates, allowed_namespaces = vocabulary
    prefixes = {}
    for declaration in parsed[0]:
        if declaration.name != "PrefixDecl":
            raise QueryGuardError("BASE declarations are not permitted; use declared, absolute bank IRIs.")
        namespace = str(declaration["iri"])
        if namespace not in allowed_namespaces:
            raise QueryGuardError("A prefix refers to a namespace outside the actual bank model.")
        prefix = str(declaration["prefix"]) if "prefix" in declaration else ""
        if prefix in prefixes and prefixes[prefix] != namespace:
            raise QueryGuardError("A prefix must not be redefined within a query.")
        prefixes[prefix] = namespace

    def expand(value):
        if isinstance(value, URIRef):
            return str(value)
        if isinstance(value, CompValue) and value.name == "pname":
            prefix = str(value["prefix"]) if "prefix" in value else ""
            if prefix not in prefixes:
                raise QueryGuardError("Every SPARQL prefix must be explicitly declared.")
            return prefixes[prefix] + (str(value["localname"]) if "localname" in value else "")
        raise QueryGuardError("Unresolved or variable function IRIs are not permitted.")

    def check_iri(iri):
        if (iri in terms or iri in SAFE_FUNCTION_IRIS
                or any(pattern.fullmatch(iri) for pattern in templates)
                or any(iri in namespace for namespace in (RDF, RDFS, OWL, XSD))):
            return
        raise QueryGuardError("The query uses an IRI or bank term absent from the actual ontology and mapping.")

    for node in _walk(parsed[1]):
        if isinstance(node, CompValue):
            if node.name in {"ServiceGraphPattern", "DatasetClause", "GraphGraphPattern"}:
                raise QueryGuardError("SERVICE, FROM and named GRAPH access are not permitted.")
            if node.name == "Function":
                if "iri" not in node or expand(node["iri"]) not in SAFE_FUNCTION_IRIS:
                    raise QueryGuardError("External or unresolved function calls are not permitted.")
            if node.name == "pname":
                check_iri(expand(node))
        elif isinstance(node, URIRef):
            check_iri(str(node))
        elif isinstance(node, Literal) and node.datatype:
            check_iri(str(node.datatype))


def _code_mask(query):
    """Hide literals, comments and IRI references while retaining source spans."""
    masked = list(query)
    index = 0
    while index < len(query):
        start = index
        char = query[index]
        if char == "#":
            newline = query.find("\n", index)
            index = len(query) if newline < 0 else newline
        elif char in {"'", '"'}:
            delimiter = char * 3 if query.startswith(char * 3, index) else char
            index += len(delimiter)
            while index < len(query):
                if query[index] == "\\":
                    index += 2
                elif query.startswith(delimiter, index):
                    index += len(delimiter)
                    break
                else:
                    index += 1
            else:
                raise QueryGuardError("The query's literal spans could not be safely bounded.")
        elif char == "<" and (match := re.match(r'<https?://[^<>"{}|^`\x00-\x20]*>', query[index:])):
            index += match.end()
        else:
            index += 1
            continue
        masked[start:index] = " " * (index - start)
    return "".join(masked)


def _outer_tokens(query):
    mask, stack, tokens = _code_mask(query), [], []
    for match in re.finditer(r"[{}()\[\]]|[?$][\w]+|(?:[\w.-]+:)?[\w.-]+|:[\w.-]+", mask):
        value = match.group()
        if value in {"{", "(", "["}:
            stack.append(value)
        elif value in {"}", ")", "]"}:
            if not stack or stack.pop() != {"}": "{", ")": "(", "]": "["}[value]:
                raise QueryGuardError("The query's source spans could not be safely bounded.")
        elif not stack:
            tokens.append((value.upper(), match.start(), match.end()))
    if stack:
        raise QueryGuardError("The query's source spans could not be safely bounded.")
    return tokens


def _outer_limit(parsed):
    node = parsed[1]
    clause = node["limitoffset"] if "limitoffset" in node else {}
    return int(clause["limit"]) if "limit" in clause else None


def _bounded_query(query, parsed):
    requested, tokens = _outer_limit(parsed), _outer_tokens(query)
    limits = [i for i, token in enumerate(tokens) if token[0] == "LIMIT"]
    if requested is not None:
        if len(limits) != 1 or limits[0] + 1 >= len(tokens):
            raise QueryGuardError("The outer LIMIT could not be safely located.")
        number, start, end = tokens[limits[0] + 1]
        if not number.isascii() or not number.isdigit() or int(number) != requested:
            raise QueryGuardError("The outer LIMIT does not match the parsed query.")
        return (query[:start] + str(FETCH_LIMIT) + query[end:] if requested > FETCH_LIMIT else query), requested
    if limits:
        raise QueryGuardError("The query's LIMIT spans do not match its syntax tree.")
    values = [token for token in tokens if token[0] == "VALUES"]
    if "valuesClause" in parsed[1]:
        if len(values) != 1:
            raise QueryGuardError("The outer VALUES clause could not be safely located.")
        at = values[0][1]
        return query[:at] + f"\nLIMIT {FETCH_LIMIT}\n" + query[at:], None
    if values:
        raise QueryGuardError("The query's VALUES spans do not match its syntax tree.")
    return query + f"\nLIMIT {FETCH_LIMIT}\n", None


def validate_select(sparql: str, *, ontology: str, mapping: str) -> GuardedQuery:
    """Return the exact validated query to execute, preserving outer ordering.

    Only the outer LIMIT is inserted or reduced. Nested LIMITs, aggregates,
    DISTINCT, ORDER BY, OFFSET, VALUES and the original filtering remain intact.
    One extra row detects whether the UI's 200-row display is truncated.
    """
    if not isinstance(sparql, str) or not sparql.strip() or len(sparql) > MAX_QUERY_CHARS:
        raise QueryGuardError("Provide a nonempty SPARQL SELECT of at most 20000 characters.")
    try:
        original = sparql.strip()
        parsed = _parse(original)
        vocabulary = _vocabulary(ontology, mapping)
        _validate_tree(parsed, vocabulary)
        bounded, requested = _bounded_query(original, parsed)
        checked = _parse(bounded)
        _validate_tree(checked, vocabulary)
        effective = _outer_limit(checked)
        expected = min(requested, FETCH_LIMIT) if requested is not None else FETCH_LIMIT
        if effective != expected:
            raise QueryGuardError("A bounded outer LIMIT could not be verified.")
        return GuardedQuery(bounded, requested, effective, bounded != original)
    except QueryGuardError:
        raise
    except Exception:
        raise QueryGuardError("The SPARQL query could not be safely validated.") from None
