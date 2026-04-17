"""
graph.relationships table operations.

Responsibilities:
- DDL for the relationships table (SCD Type 2 via Delta).
- MERGE logic: close the previous current edge, insert the new one.
- Batch upsert from a normalised field_events DataFrame.
"""

from __future__ import annotations

from pyspark.sql import DataFrame


# DDL ------------------------------------------------------------------

CREATE_RELATIONSHIPS_TABLE = """
CREATE TABLE IF NOT EXISTS {catalog}.{schema}.relationships (
    source_node_id  STRING    NOT NULL COMMENT 'Origin node — any node type',
    target_node_id  STRING    NOT NULL COMMENT 'Destination node — any node type',
    rel_type        STRING    NOT NULL COMMENT 'HAS_EMAIL | HAS_PHONE | WORKS_AT | OWNS | ...',
    updated_at      TIMESTAMP NOT NULL COMMENT 'Field-level event time, NOT record write time',
    confidence      DOUBLE    NOT NULL DEFAULT 1.0,
    is_current      BOOLEAN   NOT NULL,
    source_system   STRING,
    source_event_id STRING,
    properties      MAP<STRING, STRING>
)
USING DELTA
CLUSTER BY (source_node_id, rel_type)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true'
)
"""


# MERGE ----------------------------------------------------------------

MERGE_RELATIONSHIPS_SQL = """
MERGE INTO {target} AS target
USING (
    -- Deduplicate: one event per (source, rel_type, source_system),
    -- keeping the latest by updated_at within this micro-batch.
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY source_node_id, rel_type, source_system
                ORDER BY updated_at DESC
            ) AS rn
        FROM {staging}
        WHERE source_node_id IS NOT NULL
          AND target_node_id IS NOT NULL
    )
    WHERE rn = 1
) AS source

ON  target.source_node_id = source.source_node_id
AND target.rel_type        = source.rel_type
AND target.source_system   = source.source_system
AND target.is_current      = TRUE

-- Close the current edge when the target node has changed
WHEN MATCHED
    AND source.target_node_id != target.target_node_id
    AND source.updated_at      > target.updated_at
THEN UPDATE SET
    target.is_current  = FALSE

-- Insert new or changed edges
WHEN NOT MATCHED THEN INSERT (
    source_node_id, target_node_id, rel_type,
    updated_at, confidence, is_current,
    source_system, source_event_id, properties
)
VALUES (
    source.source_node_id, source.target_node_id, source.rel_type,
    source.updated_at, source.confidence, TRUE,
    source.source_system, source.source_event_id, source.properties
)
"""


def upsert_relationships(
    events: DataFrame,
    target_table: str,
    staging_view: str = "_aag_rel_staging",
) -> None:
    """
    Merge a batch of field events into graph.relationships as SCD Type 2 edges.

    Expected input columns:
        source_node_id  STRING
        target_node_id  STRING
        rel_type        STRING
        updated_at      TIMESTAMP   -- field-level event time
        confidence      DOUBLE
        source_system   STRING
        source_event_id STRING
        properties      MAP<STRING, STRING>  (optional, may be NULL)
    """
    events.createOrReplaceTempView(staging_view)

    events.sparkSession.sql(
        MERGE_RELATIONSHIPS_SQL.format(
            target=target_table,
            staging=staging_view,
        )
    )


def invalidate_entity_edges(
    spark_session,
    target_table: str,
    source_node_id: str,
    reason: str = "gdpr_erasure",
) -> None:
    """
    Invalidate all current edges originating from a node.
    Used for GDPR right-to-erasure requests.

    Only edges are invalidated — shared value nodes used by other
    entities are never touched.
    """
    spark_session.sql(f"""
        UPDATE {target_table}
        SET    is_current  = FALSE,
               updated_at  = CURRENT_TIMESTAMP(),
               properties  = MAP('invalidated_reason', '{reason}',
                                 'invalidated_at', CAST(CURRENT_TIMESTAMP() AS STRING))
        WHERE  source_node_id = '{source_node_id}'
          AND  is_current     = TRUE
    """)
