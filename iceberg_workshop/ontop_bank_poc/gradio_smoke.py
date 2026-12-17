"""Exercise the local Gradio HTTP API without a paid OpenAI request.

The model transport is deliberately mocked. A live notebook invocation still
executes every returned SPARQL query against its real Ontop/Doris/Iceberg stack.
The standalone command uses a clearly labelled source fixture instead.
"""
from __future__ import annotations

import argparse
import copy
import json
from pathlib import Path
from unittest.mock import patch

from .cases import build_cases
from .mapping import build_mapping
from .run import normalize

HERE = Path(__file__).resolve().parent
CI_KEY = "fixture-only-openai-key-never-a-real-secret"


def _response(value):
    return {
        "status": "completed",
        "output": [{"type": "message", "content": [{
            "type": "output_text", "text": json.dumps(value, ensure_ascii=False),
        }]}],
        "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2},
    }


class FixtureLab:
    """No Docker or database; only the standalone HTTP component smoke uses it."""
    live = True
    closed = False
    namespace = "gradio_fixture"
    state = {"live": True, "endpoint_ready": True, "closed": False, "live_change_verified": False}
    ontology = (HERE / "ontology.ttl").read_text(encoding="utf-8")
    mapping = build_mapping(namespace, qualified=True)
    cases = build_cases(namespace)

    def query(self, sparql):
        if "Employee" not in sparql or "LIMIT 201" not in sparql:
            raise AssertionError("The fixture received an unexpected or unbounded query")
        return {"head": {"vars": ["employee_count"]}, "results": {"bindings": [{
            "employee_count": {"type": "literal", "value": "4",
                               "datatype": "http://www.w3.org/2001/XMLSchema#integer"},
        }]}}

    def reformulate(self, sparql):
        return "SELECT COUNT(*) AS employee_count FROM fixture_only_employee_source"


def run_smoke(lab, *, output_path: str | Path, live_source: bool = True):
    """Launch loopback Gradio, use its HTTP /ask API, retain scoped evidence."""
    from gradio_client import Client
    from . import natural_language as nl
    from .chat_ui import launch_chat_interface, close_chat_interface

    if live_source and (not lab.live or not lab.state.get("endpoint_ready")):
        raise AssertionError("The live Gradio check requires a running Ontop lab")
    if live_source and not lab.state.get("live_change_verified"):
        raise AssertionError("Run this smoke after the notebook's live-change lesson")
    cases = [copy.deepcopy(lab.cases[7])]
    questions = ["כמה עובדים יש בבנק, כולל נציגים ומנהלי סניפים?"]
    if live_source:
        product = copy.deepcopy(lab.cases[8])
        product["expected"] = [{"product_count": 9}]
        combined = copy.deepcopy(lab.cases[9])
        for row in combined["expected"]:
            if row["customer_id"] == "C001":
                row["total_deposits"] = "20123.45"
        cases += [product, combined]
        questions += ["כמה מוצרים פיננסיים יש אחרי הוספת הפיקדון?",
                      "הצג לכל לקוח יתרות פיקדונות והלוואות לתאריך 15.12.2026 במטבע ILS, ואירועי שירות ופניות ייחודיות."]

    records, model_calls = [], []
    active_case = cases[0]

    async def model_fixture(payload, *, api_key):
        if api_key != CI_KEY:
            raise AssertionError("CI must not use a real OpenAI key")
        props = payload.get("text", {}).get("format", {}).get("schema", {}).get("properties", {})
        planning = "action" in props
        model_calls.append("planner_fixture" if planning else "summary_fixture")
        if planning:
            return _response({"action": "query", "sparql": active_case["query"],
                              "explanation_he": "שאילתת בדיקה מוגדרת מראש לפי האונטולוגיה של הבנק."})
        return _response({"answer_he": "הקריאה הסתיימה. ערכי התוצאה מופיעים בטבלה שהתקבלה ממקור הנתונים."})

    app = None
    try:
        with patch.object(nl, "_openai_response", side_effect=model_fixture):
            app = launch_chat_interface(lab=lab, api_key=CI_KEY, model="fixture-model", inline=False)
            if CI_KEY in json.dumps(app.config, ensure_ascii=False, default=str):
                raise AssertionError("An API key was included in the public Gradio configuration")
            if app.share or not app.local_url.startswith("http://127.0.0.1:"):
                raise AssertionError("The teaching UI must stay on loopback without a public share")
            client = Client(app.local_url, verbose=False)
            for active_case, question in zip(cases, questions):
                # Gradio's typed gr.api endpoint uses positional arguments in
                # gradio_client even though its server function has named args.
                result = client.predict(question, "fixture-model", True, api_name="/ask")
                if not isinstance(result, dict) or result.get("status") != "LIVE_ONTOP_ANSWER":
                    raise AssertionError(f"Gradio /ask did not complete: {result!r}")
                actual = normalize(result["rows"], active_case)
                expected = normalize(active_case["expected"], active_case)
                if actual != expected:
                    raise AssertionError(f"Gradio rows differ for {active_case['name']}: {actual!r}")
                if "LIMIT 201" not in result["sparql"].upper():
                    raise AssertionError("The executed query omitted the row limit")
                if not result.get("sql") or "SELECT" not in result["sql"].upper():
                    raise AssertionError("Actual SQL reformulation was not returned")
                if CI_KEY in json.dumps(result, ensure_ascii=False):
                    raise AssertionError("The public response leaked its server-side key")
                records.append({"case": active_case["name"], "status": "PASSED",
                                "question_he": question, "result": result})
            if len(model_calls) != 2 * len(cases):
                raise AssertionError("Expected exactly one planner and one summary per question")
    finally:
        if app is not None:
            close_chat_interface(app)

    summary = {
        "status": "GRADIO_HTTP_ONTOP_VERIFIED" if live_source else "GRADIO_HTTP_FIXTURE_VERIFIED",
        "gradio_http_exercised": True, "openai_api_exercised": False,
        "model_transport": "explicit mock of planner and summary responses",
        "data_source": "real Ontop -> Doris -> Iceberg" if live_source else "explicit in-process source fixture",
        "live_ontop_exercised": live_source, "case_count": len(records),
        "model_calls": model_calls, "cases": records,
        "ui_closed": not app.is_running,
    }
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({key: value for key, value in summary.items() if key != "cases"}, ensure_ascii=False))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run_smoke(FixtureLab(), output_path=args.output, live_source=False)


if __name__ == "__main__":
    main()
