"""
Resolution algorithm: pick the winning edge per (source_node_id, rel_type).

Resolution order:
  1. Most recent field-level updated_at (the core AAG guarantee)
  2. Highest confidence (for ML-derived attributes)
  3. Lowest source_priority rank (source trust configuration)

This module provides both a SQL view definition (for materialised Gold tables)
and a PySpark DataFrame implementation (for notebook / unit-test use).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# SQL view -------------------------------------------------------------

RESOLVED_ATTRIBUTES_VIEW_SQL = """
CREATE OR REPLACE VIEW {catalog}.{schema}.resolved_attributes AS
SELECT
    r.source_node_id,
    r.rel_type,
    n.value          AS attribute_value,
    r.source_system,
    r.updated_at     AS field_updated_at,
    r.confidence
FROM (
    SELECT
        r.*,
        sp.priority AS source_priority,
        ROW_NUMBER() OVER (
            PARTITION BY r.source_node_id, r.rel_type
            ORDER BY
                r.updated_at      DESC NULLS LAST,
                r.confidence      DESC,
                sp.priority       ASC   NULLS LAST
        ) AS rn
    FROM {catalog}.{schema}.relationships r
    LEFT JOIN {config_catalog}.{config_schema}.source_priority sp
        ON r.source_system = sp.source_system
    WHERE r.is_current = TRUE
) r
JOIN {catalog}.{schema}.nodes n
    ON r.target_node_id = n.node_id
WHERE r.rn = 1
"""


# DataFrame implementation (for testing without a full Spark cluster) --

def resolve_attributes(
    relationships: DataFrame,
    nodes: DataFrame,
    source_priority: DataFrame,
) -> DataFrame:
    """
    Pure DataFrame implementation of the resolution algorithm.

    Parameters
    ----------
    relationships   DataFrame from graph.relationships (is_current=TRUE only)
    nodes           DataFrame from graph.nodes
    source_priority DataFrame with columns: source_system, priority (INT)

    Returns
    -------
    DataFrame with one row per (source_node_id, rel_type):
        source_node_id, rel_type, attribute_value, source_system,
        field_updated_at, confidence
    """
    current_rels = relationships.filter(F.col("is_current") == True)  # noqa: E712

    rels_with_priority = current_rels.join(
        source_priority.select("source_system", "priority"),
        on="source_system",
        how="left",
    )

    window = Window.partitionBy("source_node_id", "rel_type").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("confidence").desc(),
        F.col("priority").asc_nulls_last(),
    )

    winners = (
        rels_with_priority
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn", "priority")
    )

    return (
        winners
        .join(
            nodes.select(
                F.col("node_id").alias("target_node_id"),
                F.col("value").alias("attribute_value"),
            ),
            on="target_node_id",
            how="inner",
        )
        .select(
            "source_node_id",
            "rel_type",
            "attribute_value",
            "source_system",
            F.col("updated_at").alias("field_updated_at"),
            "confidence",
        )
    )


def pivot_customer_profile(
    resolved: DataFrame,
    attributes: list[str],
) -> DataFrame:
    """
    Pivot resolved attributes into a wide customer profile row.
    Produces one row per source_node_id with one column per attribute.

    The pivot includes both the resolved value and the source system
    for each attribute, enabling full lineage in the Gold table.

    Parameters
    ----------
    resolved    Output of resolve_attributes()
    attributes  List of rel_type values to include (e.g. ["HAS_EMAIL", "HAS_PHONE"])
    """
    agg_exprs = []
    for attr in attributes:
        col_name = attr.lower().removeprefix("has_")
        agg_exprs += [
            F.max(
                F.when(F.col("rel_type") == attr, F.col("attribute_value"))
            ).alias(col_name),
            F.max(
                F.when(F.col("rel_type") == attr, F.col("source_system"))
            ).alias(f"{col_name}_source"),
            F.max(
                F.when(F.col("rel_type") == attr, F.col("field_updated_at"))
            ).alias(f"{col_name}_updated_at"),
        ]

    return (
        resolved
        .groupBy("source_node_id")
        .agg(*agg_exprs)
        .withColumnRenamed("source_node_id", "customer_id")
        .withColumn("profile_resolved_at", F.current_timestamp())
    )
