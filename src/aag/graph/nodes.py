"""
graph.nodes table operations.

Responsibilities:
- Build a deduplicated DataFrame of new value nodes from a batch of field events.
- Entity nodes (customer, company, asset) are written once at entity creation time;
  this module handles value nodes only.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, TimestampType, MapType

from aag.utils.checksum import value_node_id


# DDL ------------------------------------------------------------------

CREATE_NODES_TABLE = """
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.nodes (
    node_id     STRING    NOT NULL COMMENT 'UUID for entity nodes; SHA-256(node_type:value) for value nodes',
    node_type   STRING    NOT NULL COMMENT 'customer | company | asset | email | phone | city | ...',
    value       STRING             COMMENT 'NULL for entity nodes; raw value for attribute-value nodes',
    checksum    STRING             COMMENT 'SHA-256(value) for value nodes; deduplication key',
    created_at  TIMESTAMP NOT NULL,
    properties  MAP<STRING, STRING> COMMENT 'Arbitrary entity metadata'
)
USING DELTA
CLUSTER BY (node_type, checksum)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
"""


# DataFrame helpers ----------------------------------------------------

def build_value_nodes_df(
    field_events: DataFrame,
    spark: SparkSession,
) -> DataFrame:
    """
    Given a normalised field_events DataFrame, produce a deduplicated set of
    new value nodes to write into graph.nodes.

    Expected input columns:
        node_type   STRING  -- canonical attribute type (email, phone, city, ...)
        value       STRING  -- the attribute value
        updated_at  TIMESTAMP

    Returns columns matching graph.nodes schema (minus properties).
    """
    node_id_udf = F.udf(value_node_id, StringType())

    return (
        field_events
        .select(
            node_id_udf(F.col("node_type"), F.col("value")).alias("node_id"),
            F.col("node_type"),
            F.col("value"),
            F.sha2(F.col("value"), 256).alias("checksum"),
            F.col("updated_at").alias("created_at"),
        )
        .dropDuplicates(["node_type", "checksum"])
    )


def upsert_value_nodes(
    new_nodes: DataFrame,
    target_table: str,
) -> None:
    """
    Merge new value nodes into graph.nodes.
    Only inserts rows where (node_type, checksum) does not already exist —
    never updates, because a value node is immutable once written.
    """
    new_nodes.createOrReplaceTempView("_aag_new_nodes")

    new_nodes.sparkSession.sql(f"""
        MERGE INTO {target_table} AS target
        USING _aag_new_nodes AS source
        ON target.node_type = source.node_type
        AND target.checksum  = source.checksum
        WHEN NOT MATCHED THEN
            INSERT (node_id, node_type, value, checksum, created_at, properties)
            VALUES (source.node_id, source.node_type, source.value,
                    source.checksum, source.created_at, NULL)
    """)


def create_entity_node(
    spark: SparkSession,
    target_table: str,
    node_id: str,
    node_type: str,
    properties: dict[str, str] | None = None,
) -> None:
    """
    Write a single entity node (customer, company, asset) if it does not exist.
    Entity nodes have no value or checksum.
    """
    spark.sql(f"""
        MERGE INTO {target_table} AS target
        USING (SELECT '{node_id}' AS node_id) AS source
        ON target.node_id = source.node_id
        WHEN NOT MATCHED THEN
            INSERT (node_id, node_type, value, checksum, created_at, properties)
            VALUES ('{node_id}', '{node_type}', NULL, NULL,
                    CURRENT_TIMESTAMP(), {_map_literal(properties)})
    """)


def _map_literal(d: dict[str, str] | None) -> str:
    if not d:
        return "NULL"
    pairs = ", ".join(f"'{k}', '{v}'" for k, v in d.items())
    return f"MAP({pairs})"
