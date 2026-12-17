## Teaching notebook 10

[Hebrew notebook](../10_ontop_doris_virtual_graph_HE.ipynb) · [Windows setup and staged run](../ONTOP_DORIS_QUICKSTART_HE.md)

The notebook exposes the verified metadata + Doris string-cast mode through `NotebookLab`. It keeps the endpoint open between cells and performs 10 baseline comparisons, 3 inference controls, and 1 live source change. Default execution is offline. The CLI experiment below retains the earlier compatibility baselines for diagnostics.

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
stack, Java 21, and the bank lab's Python dependencies:

```bash
python -m pip install -r cube_bank_lab/requirements.txt
python -m ontop_bank_poc.download_jdbc outputs/ontop_jdbc
docker pull ontop/ontop:5.5.0
python -m ontop_bank_poc.build_adapter outputs/ontop_jdbc
python -m ontop_bank_poc.run --live --jdbc-dir outputs/ontop_jdbc
```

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
