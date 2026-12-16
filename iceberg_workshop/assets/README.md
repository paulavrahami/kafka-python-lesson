# Workshop architecture diagrams

These are precise architecture drawings of the corresponding workshop paths. SVG files are editable sources; PNG files are their rendered notebook attachments. Product names in English are kept left to right; Hebrew annotations are right to left.

| Asset stem | Notebook / purpose |
| --- | --- |
| `workshop_01_formats_architecture` | 01: local file-format experiment; no Docker or catalog |
| `workshop_02_local_pipeline_architecture` | 02: local Kafka, Flink, REST catalog, MinIO and PyIceberg |
| `workshop_03_confluent_architecture` | 03 and 03v2: managed Flink writes Kafka; Tableflow publishes Iceberg |
| `workshop_04_iceberg_architecture` | 04: PyIceberg, SQLite catalog and local file warehouse |
| `workshop_05c_doris_mcp_architecture` | 05c: Gradio/OpenAI, official Doris MCP server and external Iceberg |
| `workshop_06_nl_architecture` | 06: complementary natural-language/MCP path into Cube |
| `workshop_07_bank_products_architecture` | 07: five business products, two ownership views, two open branches |
| `workshop_08_branch_permissions_architecture` | 08: authenticated managers and Cube row-level security |
| `bank_service_league_architecture_he` | Assignment 3 target: full event pipeline, analytics and authenticated clients |

The existing, appropriate diagrams in 05, 05b and 09 remain embedded in those notebooks. The original data-path diagram in 06 is also retained. Existing notebook code was not changed when adding diagrams.

New notebook attachments use `image/png` and Markdown image syntax outside HTML blocks so they work in Jupyter and VS Code. They do not require the assets directory merely to display, although running a notebook requires the full repository.

Regenerate a PNG after editing the matching SVG:

```bash
inkscape workshop_07_bank_products_architecture.svg --export-type=png --export-filename=workshop_07_bank_products_architecture.png
```

After changing an asset, update the matching base64 PNG attachment in the notebook. The diagrams distinguish catalog/metadata calls from direct data-file access. Iceberg is the table format; Polaris is the catalog; MinIO stores files; Doris and Flink execute queries or processing. In 07/08 the seed is a bounded Flink batch, while the assignment target additionally requires the continuous Kafka/Flink event path.
