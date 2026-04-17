"""
Shopify extractor — Tier 2 with one Tier 1 exception.

Most fields use the record-level updated_at timestamp.
Exception: accepts_marketing uses accepts_marketing_updated_at,
which Shopify provides as a field-level timestamp for consent.
This field is extracted separately and merged into the same event stream.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aag.ingestion.base import BaseExtractor, ExtractorConfig

CUSTOMER_FIELDS = [
    "email",
    "first_name",
    "last_name",
    "phone",
    "city",
    "country",
]


class ShopifyExtractor(BaseExtractor):

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        config.source_system = "shopify"
        super().__init__(spark, config)

    def extract_raw_changes(self, start_version: int | None = None) -> DataFrame:
        table = f"{self.config.catalog}.{self.config.bronze_schema}.shopify_customer"
        return self._read_cdf(table, start_version)

    def normalise(self, raw: DataFrame) -> DataFrame:
        """
        Produce two streams:
          1. Standard fields using record-level updated_at.
          2. accepts_marketing using its own field-level timestamp.
        Union them before returning.
        """
        # --- Standard fields (Tier 2) ------------------------------------
        standard_rows = []
        for field in CUSTOMER_FIELDS:
            standard_rows.append(
                raw.select(
                    F.col("id").cast("string").alias("entity_id"),
                    F.lit(field).alias("source_field"),
                    F.col(field).cast("string").alias("value"),
                    F.col("updated_at").cast("timestamp").alias("event_time"),
                    F.concat_ws(
                        "-",
                        F.lit("shopify"),
                        F.col("id").cast("string"),
                        F.lit(field),
                        F.col("updated_at").cast("string"),
                    ).alias("event_id"),
                )
            )
        standard_df = standard_rows[0].unionAll(*standard_rows[1:])

        # --- Consent field (Tier 1 embedded in Tier 2) -------------------
        consent_df = raw.select(
            F.col("id").cast("string").alias("entity_id"),
            F.lit("accepts_marketing").alias("source_field"),
            F.col("accepts_marketing").cast("string").alias("value"),
            # Field-level timestamp — use it instead of updated_at
            F.col("accepts_marketing_updated_at").cast("timestamp").alias("event_time"),
            F.concat_ws(
                "-",
                F.lit("shopify-consent"),
                F.col("id").cast("string"),
                F.col("accepts_marketing_updated_at").cast("string"),
            ).alias("event_id"),
        ).filter(F.col("accepts_marketing_updated_at").isNotNull())

        return standard_df.union(consent_df).filter(F.col("value").isNotNull())
