# AtomicAttributeGraph (AAG)

**A graph-native customer data model for field-level truth.**

AAG solves record-level timestamp pollution in Customer Data Platforms by modelling every distinct attribute value as an independent graph node, linked to entities through timestamped relationships that carry the field's own event time — not the record's write time.

```
CustomerNode(C001) ──HAS_EMAIL @ 09:05 (salesforce)──► ValueNode("alex@example.com")
                   ──HAS_PHONE @ 09:05 (salesforce)──► ValueNode("+49 111 000 0000")  ✗ loses
                   ──HAS_PHONE @ 09:00 (shopify)   ──► ValueNode("+49 987 654 3210")  ✓ wins
```

Two Delta tables. Any entity type. Any relationship type. No vendor lock-in.

→ [Framework blog post](https://pradhan.is/blogs/atomic-attribute-graph-cdp-framework)  
→ [Interactive demo](https://pradhan.is/app/aag-explorer)

---

## The Problem

Traditional CDPs timestamp entire records. When Salesforce syncs a full contact at 09:05, every field in that record — including phone numbers unchanged since 2024 — inherits a `LastModifiedDate` of 09:05. The CDP sees this as the freshest version and overwrites the correct value that Shopify wrote at 09:00 from an actual customer update.

AAG fixes this structurally: every relationship edge carries its own `updated_at` derived from the source event that changed *that specific field*, not the record that carried it.

---

## Data Model

Two Delta tables store the entire graph:

```sql
-- graph.nodes: any entity — customer, company, asset, or a discrete attribute value
graph.nodes (
  node_id     STRING,    -- UUID for entity nodes; SHA-256(node_type:value) for value nodes
  node_type   STRING,    -- "customer" | "company" | "asset" | "email" | "phone" | ...
  value       STRING,    -- NULL for entity nodes; raw value for attribute-value nodes
  checksum    STRING,    -- SHA-256(value) for dedup; NULL for entity nodes
  created_at  TIMESTAMP,
  properties  MAP<STRING, STRING>
)

-- graph.relationships: directed, timestamped edge between any two nodes
graph.relationships (
  source_node_id  STRING,    -- origin — any node type
  target_node_id  STRING,    -- destination — any node type
  rel_type        STRING,    -- HAS_EMAIL | HAS_PHONE | WORKS_AT | OWNS | ...
  updated_at      TIMESTAMP, -- field-level event time, not record write time
  confidence      FLOAT,
  is_current      BOOLEAN,
  source_system   STRING,
  source_event_id STRING,
  properties      MAP<STRING, STRING>
)
```

Neither table has a `customer_id` column. Any node — customer, company, asset — can be source or target. Multi-hop traversal (customer → company → asset) uses the same two tables with no schema change.

---

## Architecture

```
BRONZE   Raw source events (Fivetran CDC, Segment webhooks, API ingest)
           ↓  DLT Streaming — APPLY CHANGES INTO (SCD Type 2)
SILVER   graph.nodes + graph.relationships
           ↓  dbt — versioned SQL models, schema contracts, data tests
GOLD     customer_profile_v1 / v2  ·  company_assets  ·  consent_log
           ↓  Serverless SQL endpoint
SERVING  Hightouch reverse ETL  ·  BI tools  ·  REST APIs  ·  AI agents
```

---

## Quick Start

### Prerequisites
- Databricks workspace with Unity Catalog enabled
- Databricks CLI configured (`databricks configure`)
- Python 3.11+
- dbt-databricks 1.8+

### 1. Set up Unity Catalog schemas

```bash
databricks workspace import databricks/setup/00_unity_catalog_setup.sql
# Run interactively or via Databricks SQL
```

### 2. Seed configuration tables

```bash
cd dbt
dbt seed --select attribute_name_registry source_priority
```

### 3. Deploy the DLT pipeline

```bash
databricks pipelines create --json databricks/dlt/pipeline_config.json
```

### 4. Run dbt models

```bash
dbt run --select silver gold
dbt test --select silver gold
```

### 5. Point Hightouch at the Gold layer

Use `c360.gold.customer_profile_v2` as your Hightouch source. See [docs/hightouch-setup.md](docs/hightouch-setup.md).

---

## Source Systems

Out-of-the-box extractors:

| Source | Tier | Connector | Notes |
|--------|------|-----------|-------|
| Salesforce | 2 | Fivetran | CDF replay on `Contact`, `Account` |
| SAP ECC / S4HANA | 2 | Fivetran | `KNA1` + `ADR6` join; LAEDA as event time |
| Shopify | 2+1 | Fivetran + webhook | `updated_at` record-level; `accepts_marketing_updated_at` field-level |
| Segment | 1 | Databricks destination | `identify()` trait explosion — native field-level timestamps |
| Zendesk | 2 | Fivetran | `updated_at` record-level |

Adding a new source requires: one row per field in `attribute_name_registry`, one row in `source_priority`, one extraction notebook following the base class pattern.

---

## dbt Model Versioning

Gold models use dbt 1.5+ versioned models for backward-compatible schema evolution:

```yaml
# dbt/models/gold/schema.yml
models:
  - name: customer_profile
    latest_version: 2
    versions:
      - v: 1
        deprecation_date: "2027-01-01"
      - v: 2
```

Downstream consumers pin to a version: `ref('customer_profile', version=1)`.  
Breaking changes increment the version. Non-breaking additions go into the latest version.

---

## Project Structure

```
atomic-attribute-graph/
├── databricks/
│   ├── setup/          SQL: Unity Catalog + config table DDL
│   ├── notebooks/      PySpark: per-source CDF extraction
│   ├── dlt/            Delta Live Tables pipeline definition
│   ├── jobs/           Databricks Job YAML orchestration
│   └── monitoring/     Freshness + conflict detection dashboards
├── dbt/
│   ├── models/silver/  resolved_attributes view
│   ├── models/gold/    customer_profile v1/v2, company_assets
│   ├── seeds/          attribute_name_registry, source_priority CSVs
│   ├── macros/         resolve_winner, field_freshness helpers
│   └── tests/          custom data quality tests
├── src/aag/            Python library (ingestion base class, graph utilities)
├── tests/              pytest unit tests with fixture data
├── examples/           Quickstart notebook, custom source guide
└── .github/workflows/  CI: dbt compile+test, Python tests, SQLFluff
```

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). All SQL is linted with SQLFluff (dialect: `databricks`). Python follows `ruff` + `mypy`.

---

## License

Apache 2.0 — see [LICENSE](LICENSE).

Built by [Santosh Pradhan](https://pradhan.is) · MarTech Solutions Architect, Munich.
