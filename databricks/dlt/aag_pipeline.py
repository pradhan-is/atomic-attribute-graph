"""
AAG Delta Live Tables Pipeline
================================
Streaming ingestion from Bronze into the Silver graph tables.

Pipeline layout:
  bronze.* (source tables with CDF)
    → staging_field_events  (normalised, unioned stream)
    → graph.nodes           (deduplicated value nodes)
    → graph.relationships   (SCD Type 2 edges via APPLY CHANGES INTO)

Deploy via:
  databricks pipelines create --json databricks/dlt/pipeline_config.json
  databricks pipelines start  --pipeline-id <id>

Configuration is passed through pipeline parameters (set in pipeline_config.json):
  catalog          Unity Catalog name
  bronze_schema    Source schema (default: bronze)
  graph_schema     Target schema (default: graph)
  config_schema    Config schema (default: config)
"""

import dlt
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

# ── Pipeline parameters (injected at runtime) ─────────────────────────────
catalog       = spark.conf.get("catalog",       "c360")        # noqa: F821
bronze_schema = spark.conf.get("bronze_schema", "bronze")
graph_schema  = spark.conf.get("graph_schema",  "graph")
config_schema = spark.conf.get("config_schema", "config")

NODES_TABLE = f"{catalog}.{graph_schema}.nodes"
RELS_TABLE  = f"{catalog}.{graph_schema}.relationships"


# ── Registry helper ───────────────────────────────────────────────────────

@dlt.view(name="attribute_registry")
def attribute_registry():
    """Active attribute name registry entries for all source systems."""
    return (
        spark.table(f"{catalog}.{config_schema}.attribute_name_registry")  # noqa: F821
        .filter(F.col("is_active") == True)  # noqa: E712
        .select("source_system", "source_field", "canonical_name", "rel_type")
    )


# ── Per-source staging views ───────────────────────────────────────────────
# Each view reads from its Bronze table via Auto Loader (or streaming Delta).
# They all produce the same normalised schema so they can be unioned below.
#
# Normalised schema:
#   entity_id, source_field, value, event_time, source_system, event_id

def _make_staging_view(
    source_system: str,
    bronze_table: str,
    id_col: str,
    field_cols: list[str],
    event_time_col: str,
    change_types: list[str] | None = None,
) -> DataFrame:
    """Build a streaming staging view for a Tier 2 source."""
    change_types = change_types or ["insert", "update_postimage"]

    raw = (
        spark.readStream  # noqa: F821
        .option("readChangeData", "true")
        .table(f"{catalog}.{bronze_schema}.{bronze_table}")
        .filter(F.col("_change_type").isin(change_types))
    )

    rows = []
    for field in field_cols:
        rows.append(
            raw.select(
                F.col(id_col).cast("string").alias("entity_id"),
                F.lit(field).alias("source_field"),
                F.col(field).cast("string").alias("value"),
                F.col(event_time_col).cast("timestamp").alias("event_time"),
                F.lit(source_system).alias("source_system"),
                F.concat_ws(
                    "-", F.lit(source_system), F.col(id_col).cast("string"),
                    F.lit(field), F.col(event_time_col).cast("string"),
                ).alias("event_id"),
            )
        )

    return rows[0].unionAll(*rows[1:]).filter(F.col("value").isNotNull())


@dlt.view(name="staging_salesforce")
def staging_salesforce():
    return _make_staging_view(
        source_system="salesforce",
        bronze_table="salesforce_contact",
        id_col="Id",
        field_cols=["Email", "FirstName", "LastName", "Phone",
                    "MobilePhone", "MailingCity", "MailingCountry", "MailingStreet"],
        event_time_col="LastModifiedDate",
    )


@dlt.view(name="staging_sap")
def staging_sap():
    return _make_staging_view(
        source_system="sap",
        bronze_table="sap_kna1",
        id_col="KUNNR",
        field_cols=["NAME_FIRST", "NAME_LAST", "CITY1", "COUNTRY",
                    "TEL1_NUMBR", "SMTP_ADDR", "PSTLZ", "STRAS"],
        event_time_col="LAEDA",
    )


@dlt.view(name="staging_shopify")
def staging_shopify():
    # Standard fields
    standard = _make_staging_view(
        source_system="shopify",
        bronze_table="shopify_customer",
        id_col="id",
        field_cols=["email", "first_name", "last_name", "phone", "city", "country"],
        event_time_col="updated_at",
    )
    # Consent with its own field-level timestamp
    raw = (
        spark.readStream  # noqa: F821
        .option("readChangeData", "true")
        .table(f"{catalog}.{bronze_schema}.shopify_customer")
        .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        .filter(F.col("accepts_marketing_updated_at").isNotNull())
    )
    consent = raw.select(
        F.col("id").cast("string").alias("entity_id"),
        F.lit("accepts_marketing").alias("source_field"),
        F.col("accepts_marketing").cast("string").alias("value"),
        F.col("accepts_marketing_updated_at").cast("timestamp").alias("event_time"),
        F.lit("shopify").alias("source_system"),
        F.concat_ws("-", F.lit("shopify-consent"), F.col("id").cast("string"),
                    F.col("accepts_marketing_updated_at").cast("string")).alias("event_id"),
    )
    return standard.union(consent)


@dlt.view(name="staging_segment")
def staging_segment():
    """Segment identify calls — Tier 1: traits MAP is already field-level events."""
    raw = (
        spark.readStream  # noqa: F821
        .option("readChangeData", "true")
        .table(f"{catalog}.{bronze_schema}.segment_identifies")
        .filter(F.col("_change_type") == "insert")
        .filter(F.col("user_id").isNotNull())
    )
    return (
        raw.select(
            F.col("user_id").alias("entity_id"),
            F.col("timestamp").alias("event_time"),
            F.col("message_id").alias("event_id"),
            F.lit("segment").alias("source_system"),
            F.explode(
                F.col("traits").cast(MapType(StringType(), StringType()))
            ).alias("source_field", "value"),
        )
        .filter(F.col("value").isNotNull())
    )


@dlt.view(name="staging_zendesk")
def staging_zendesk():
    return _make_staging_view(
        source_system="zendesk",
        bronze_table="zendesk_users",
        id_col="id",
        field_cols=["email", "name", "phone"],
        event_time_col="updated_at",
    )


# ── Unified normalised event stream ───────────────────────────────────────

@dlt.view(name="staging_field_events_raw")
def staging_field_events_raw():
    """Union all per-source staging views into one event stream."""
    return (
        dlt.read_stream("staging_salesforce")
        .union(dlt.read_stream("staging_sap"))
        .union(dlt.read_stream("staging_shopify"))
        .union(dlt.read_stream("staging_segment"))
        .union(dlt.read_stream("staging_zendesk"))
    )


@dlt.view(name="staging_field_events")
def staging_field_events():
    """Join with registry to get canonical_name and rel_type."""
    return (
        dlt.read_stream("staging_field_events_raw")
        .join(
            dlt.read("attribute_registry"),
            on=["source_system", "source_field"],
            how="inner",
        )
        .select(
            "entity_id",
            "canonical_name",
            "rel_type",
            "value",
            "event_time",
            "source_system",
            "event_id",
            F.sha2(
                F.concat(F.col("canonical_name"), F.lit(":"), F.col("value")), 256
            ).alias("target_node_id"),
        )
    )


# ── Silver: graph.nodes ───────────────────────────────────────────────────

@dlt.table(
    name="nodes",
    comment="Deduplicated graph nodes — entity nodes and attribute value nodes.",
    table_properties={
        "delta.enableChangeDataFeed": "true",
        "quality": "silver",
    },
)
@dlt.expect_or_drop("non_null_node_id", "node_id IS NOT NULL")
def graph_nodes():
    return (
        dlt.read_stream("staging_field_events")
        .select(
            F.col("target_node_id").alias("node_id"),
            F.col("canonical_name").alias("node_type"),
            F.col("value"),
            F.sha2(F.col("value"), 256).alias("checksum"),
            F.col("event_time").alias("created_at"),
        )
        .dropDuplicates(["node_type", "checksum"])
    )


# ── Silver: graph.relationships ───────────────────────────────────────────
# APPLY CHANGES INTO with SCD Type 2 maintains the full edge history.
# The sequence_by column is event_time (field-level), not ingestion time.

dlt.apply_changes(
    target="relationships",
    source="staging_field_events",
    keys=["entity_id", "rel_type", "source_system"],
    sequence_by="event_time",
    stored_as_scd_type=2,
    column_list=["entity_id", "target_node_id", "rel_type", "event_time",
                 "source_system", "event_id"],
    apply_as_truncates=None,
    track_history_column_list=None,
)
