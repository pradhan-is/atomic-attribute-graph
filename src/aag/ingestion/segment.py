"""
Segment extractor — Tier 1 (field-level timestamps natively).

Segment's identify() call carries:
  - user_id:    the resolved user identifier
  - traits:     MAP of only the fields that changed in this call
  - timestamp:  source event time (when the event fired in the client)
  - received_at: Segment ingestion time (not used for resolution)
  - message_id: idempotency key

Because traits contains only changed fields and timestamp reflects
when those changes occurred, Segment is the only Tier 1 source
out-of-the-box. No CDF replay needed — each row is already a
field-level event.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

from aag.ingestion.base import BaseExtractor, ExtractorConfig


class SegmentExtractor(BaseExtractor):

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        config.source_system = "segment"
        super().__init__(spark, config)

    def extract_raw_changes(self, start_version: int | None = None) -> DataFrame:
        """
        Segment identify calls land as INSERT-only rows; we read new inserts
        since the last checkpoint version.
        """
        table = f"{self.config.catalog}.{self.config.bronze_schema}.segment_identifies"
        return (
            self._read_cdf(table, start_version)
            .filter(F.col("_change_type") == "insert")
            .filter(F.col("user_id").isNotNull())
        )

    def normalise(self, raw: DataFrame) -> DataFrame:
        """
        Explode the traits MAP into one row per trait key/value pair.
        timestamp is the field-level source event time.
        """
        return (
            raw
            .select(
                F.col("user_id").alias("_entity_id"),
                F.col("timestamp").alias("_event_time"),
                F.col("message_id").alias("_message_id"),
                F.explode(
                    F.col("traits").cast(MapType(StringType(), StringType()))
                ).alias("source_field", "value"),
            )
            .select(
                F.col("_entity_id").alias("entity_id"),
                F.col("source_field"),
                F.col("value"),
                F.col("_event_time").alias("event_time"),
                F.concat_ws(
                    "-",
                    F.lit("seg"),
                    F.col("_entity_id"),
                    F.col("source_field"),
                    F.col("_message_id"),
                ).alias("event_id"),
            )
            .filter(F.col("value").isNotNull())
        )
