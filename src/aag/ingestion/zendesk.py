"""
Zendesk extractor — Tier 2.

Fivetran replicates the Zendesk Users table with updated_at at the record level.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aag.ingestion.base import BaseExtractor, ExtractorConfig

USER_FIELDS = ["email", "name", "phone"]


class ZendeskExtractor(BaseExtractor):

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        config.source_system = "zendesk"
        super().__init__(spark, config)

    def extract_raw_changes(self, start_version: int | None = None) -> DataFrame:
        table = f"{self.config.catalog}.{self.config.bronze_schema}.zendesk_users"
        return (
            self._read_cdf(table, start_version)
            .filter(
                F.col("_fivetran_deleted").isNull()
                | (F.col("_fivetran_deleted") == False)  # noqa: E712
            )
        )

    def normalise(self, raw: DataFrame) -> DataFrame:
        rows = []
        for field in USER_FIELDS:
            rows.append(
                raw.select(
                    F.col("id").cast("string").alias("entity_id"),
                    F.lit(field).alias("source_field"),
                    F.col(field).cast("string").alias("value"),
                    F.col("updated_at").cast("timestamp").alias("event_time"),
                    F.concat_ws(
                        "-",
                        F.lit("zd"),
                        F.col("id").cast("string"),
                        F.lit(field),
                        F.col("updated_at").cast("string"),
                    ).alias("event_id"),
                )
            )
        return rows[0].unionAll(*rows[1:]).filter(F.col("value").isNotNull())
