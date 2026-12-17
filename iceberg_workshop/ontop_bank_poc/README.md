## Teaching notebook 09

[Hebrew notebook](../09_ontop_doris_virtual_graph_HE.ipynb) · [Windows setup and staged run](../ONTOP_DORIS_QUICKSTART_HE.md)

The notebook exposes the verified metadata + Doris string-cast mode through `NotebookLab`. It keeps the endpoint open between cells and performs 10 baseline comparisons, 3 inference controls, and 1 live source change. Default execution is offline. The base lesson needs neither an LLM nor Gradio. An optional Hebrew Gradio section follows the queries and live source change, immediately before cleanup. The CLI experiment below retains the earlier compatibility baselines for diagnostics.

## Optional natural-language interface

From `iceberg_workshop`, install the base dependencies and, separately, the chat dependencies into the notebook's selected Python environment:

```bash
python -m pip install -r ontop_bank_poc/requirements.txt
python -m pip install -r ontop_bank_poc/chat_requirements.txt
```

The separate chat requirements supply Gradio, HTTP support, `python-dotenv`, and RDFLib. The base requirements and default notebook execution do not import those optional packages. In the notebook's existing parameters cell, opt in before starting a fresh live run:

```python
RUN_LIVE_ONTOP = True
ENABLE_NATURAL_LANGUAGE = True
LAUNCH_GRADIO = True
```

All three default to `False`. The default run makes no Docker or network calls, does not load OpenAI settings, and performs its usual cleanup. The optional interface uses the existing live `NotebookLab` endpoint; it does not create another bank stack or use Cube/MCP.

Keep `OPENAI_API_KEY` in a local `.env` or the process environment; `OPENAI_MODEL` is optional. The notebook reuses `cube_stack.settings.load_openai_settings(WORKSHOP_DIR)`. For each setting, a nonempty process value wins over `iceberg_workshop/.env`, which wins over the repository-root `.env`. The loader does not export file values to the environment. Only the returned settings object's `public_context()` is displayed, never the settings object, key, or file contents.

The launch cell uses this API inside its optional branch:

```python
from ontop_bank_poc.chat_ui import launch_chat_interface

ontop_chat_ui = launch_chat_interface(
    lab=ontop_lab,
    api_key=ontop_openai_settings.api_key,
    model=ontop_openai_settings.model,
    previous=globals().get("ontop_chat_ui"),
    inline=True,
)
```

It returns the running Gradio `Blocks`. Use the inline notebook interface or the printed localhost URL. Set `inline=False` if the notebook editor cannot embed it. The launcher binds locally without a public sharing link; a missing key still permits ontology/mapping browsing and displays setup instructions while questions remain disabled. After updating local settings, rerun the settings and launch cells; `previous` closes the prior interface. Do not rerun the source preparation or the INSERT to update a key.

A normal data answer has two model calls: the planner receives the question and catalog and proposes SPARQL; after local SELECT validation and execution through `lab.query`, the summarizer receives the actual returned results. Ontop performs SPARQL-to-SQL reformulation. The model does not supply fixture values as query results. Questions and catalog context, then returned rows, are sent to OpenAI; the workshop bank records are synthetic. The UI exposes the SPARQL, raw rows/types, and ontology/mapping for review. Generated SQL is shown only after selecting the UI checkbox “הצגת SQL שנוצר בפועל ב־Ontop (קריאת reformulate נוספת)”. It is unchecked by default. Selecting it adds a `lab.reformulate` call and displays only SQL actually returned by Ontop. If reformulation is unavailable, a warning is shown and the query rows remain available.

| Status | Meaning |
|---|---|
| `LIVE_ONTOP_ANSWER` | A live Ontop query returned results and the model summarized them |
| `LIVE_ONTOP_ROWS_ONLY` | Live results are available but the model summary did not complete |
| `CLARIFICATION_REQUIRED` | The question needs clarification; no live data answer is claimed |
| `MODEL_EXPLANATION_ONLY` | An explanation of the model, with no live data query |
| `OFFLINE_SKIPPED` | The live path was not executed |

Example questions include “Which customers report through each representative to each branch manager?”, “What are the deposit balances by branch for 2026-12-15 in ILS?”, and “How many service events and distinct tickets does each branch have?” The notebook offers Hebrew versions. Because the interface appears after `live_change()`, branch 101's deposit total should now be ILS 20,123.45 and the financial-product count should be 9. Read the generated query and actual rows; fluent model wording is not a correctness check.

While `ontop_chat_ui.is_running` is true, the cleanup cell defers cleanup unless its local `CLEANUP_NOW` setting is changed to `True`. This keeps interactive Run All usable. At the end, change that line and rerun the cleanup cell: it calls `close_chat_interface(ontop_chat_ui)` before `ontop_lab.cleanup()`. Closing a browser tab alone does not stop the server. Without an active UI, Run All and CI retain the normal cleanup behavior. If an earlier Run All already closed the lab, restart the kernel and start a fresh run; opening the UI cannot revive a closed endpoint.

This is a localhost teaching interface. Cube notebook 08's branch-manager authentication and row-level policies are **not inherited** by the Ontop/JDBC path. A branch filter in a question is not an authorization boundary. The optional tests separate mocked OpenAI responses from real Ontop queries; their success does not certify a real OpenAI request, a personal key, or arbitrary model-generated queries.

# Ontop virtual graph over the bank's Doris / Iceberg tables

This isolated experiment tests the original synthetic bank fixtures used by
notebooks 07 and 08. It does not change those notebooks or start Cube.

The actual read path is SPARQL → Ontop 5.5.0 → MySQL Connector/J 8.4.0 →
Doris 4.1.5 → Iceberg tables registered in Polaris and stored in MinIO.
Flink writes the original six fixture tables and the live-change test row.
The endpoint has no materialized RDF data store.

## Running

From `iceberg_workshop`, a plan is available without Docker:

```bash
python -m ontop_bank_poc.run --run-id ontop_local_plan
```

For the live experiment, use Docker with enough resources for the existing bank
stack, host JDK 21 or 25 (matching `java` and `javac` majors on PATH), and the
bank lab's Python dependencies:

```bash
python -m pip install -r cube_bank_lab/requirements.txt
python -m ontop_bank_poc.download_jdbc outputs/ontop_jdbc
docker pull ontop/ontop:5.5.0
python -m ontop_bank_poc.build_adapter outputs/ontop_jdbc
python -m ontop_bank_poc.run --live --jdbc-dir outputs/ontop_jdbc
```

The host JDK compiles the adapter with `--release 11` and runs the JDBC metadata
source launcher. Ontop itself keeps the JVM bundled in `ontop/ontop:5.5.0`.
Updating only the notebook file does not update the version gate in
`ontop_bank_poc/notebook.py`; update the complete branch and restart the kernel.

On Linux, the existing Doris prerequisite is `vm.max_map_count=2000000`.
The workflow `.github/workflows/ontop-doris-bank-poc.yml` supplies this setting,
builds the existing images, and runs on an isolated GitHub Actions runner.

Each live invocation creates a new BankLab namespace and Compose projects.
Cleanup stops only resources owned by that invocation; it does not prune Docker
or affect another lab. The existing BankLab retains volumes for its scoped
cleanup policy; a hosted runner is disposed of at job completion.

## What is checked

- Ten SPARQL results are compared with both direct Doris SQL and independently
  specified expected fixture values, including exact money, DATE, and BIGINT.
- Joins cover customer → representative → manager → branch.
- Deposits, loans, service events, and distinct service tickets are aggregated.
- Customer 360 aggregates each fact separately before combining them, to prevent
  multiplication of money when joining several one-to-many relationships.
- Two RDFS subclass inferences within OWL 2 QL are checked: four employees and
  eight financial products. The mapping does not assert either superclass.
- An endpoint without those ontology axioms must still return the two customers,
  but must return zero instances for the two superclass queries.
- One additional deposit of ILS 123.45 is written once through Flink into
  Iceberg. A new snapshot must exist, and the same running Ontop endpoint must
  return branch 101's new total of ILS 20,123.45 without an RDF import or restart.

## Compatibility modes

The runner tries these modes in order and records every attempted mode:

1. `external_auto`: the original three-part Doris table names with automatic
   MySQL JDBC metadata discovery.
2. `external_explicit_metadata`: the same tables and query path, with a metadata
   JSON obtained from actual JDBC `SELECT ... LIMIT 0` results. No source rows,
   primary keys, foreign keys, or other constraints are invented by the adapter.
3. `external_explicit_metadata_doris_types`: the same external tables, metadata,
   ontology, and queries, plus a narrow Java type-factory adapter for Doris string
   casts. The first live run found that Ontop's MySQL type factory emitted
   `CHAR CHARACTER SET utf8`, which Doris rejected for Customer 360, after the
   other nine cases had passed. The adapter changes that string-cast target;
   the baseline mode is retained to expose the compatibility difference.
4. `internal_views_auto`: ordinary internal Doris SQL views over the same
   external tables, allowing two-part table names. The views contain no copied
   data. This is recorded as a separate workaround if it is required.

The runner stops at the first mode that passes all ten queries. It then runs the
ontology controls and live-change check against that successful mode.

The type adapter is built against the libraries of the exact Ontop Docker image,
without a separate Maven dependency resolution. Its build manifest records the
source and JAR hashes. It is enabled only in the explicitly named adapter mode;
it is not an officially supplied Ontop Doris driver.

## Evidence and interpretation

`outputs/ontop_bank_poc/report.json` (or the selected output directory) records
the actual status. Only `LIVE_VIRTUAL_GRAPH_VERIFIED` means the complete live
experiment passed. A plan or successful process startup is not a successful test.
Evidence includes mappings, ontology, SPARQL, reference SQL, result comparisons,
generated SQL when the debug endpoint provides it, image identity, JDBC metadata,
source snapshots, and sanitized container logs.

JDBC credentials are generated per run, kept outside the evidence directory,
and removed on exit. A technical reader receives SELECT access to the six lab
tables. This test does **not** implement branch-manager login or row-level access
control, and does not validate Cube's permissions through the Ontop path.

The ontology tests subclass reasoning; they do not claim support for arbitrary
OWL DL, property-chain reasoning, or every Doris SQL feature. The fixtures have
one balance snapshot in one currency. Multiple dates or currencies require
explicit observation identities and appropriate aggregate filters.

Passing is evidence for these pinned versions and queries, not a statement that
Doris is an officially supported Ontop database or a production certification.
