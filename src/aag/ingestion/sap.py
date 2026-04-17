"""
SAP ECC / S4HANA extractor — Tier 2.

Fivetran replicates KNA1 (general customer master) joined with ADR6 (email).
SAP provides LAEDA (last change date) at the record level — no field-level
timestamps are available. All fields use LAEDA cast to TIMESTAMP as event_time.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aag.ingestion.base import BaseExtractor, ExtractorConfig

# KNA1 + ADR6 join fields available from Fivetran SAP connector
KNA1_FIELDS = [
    "NAME_FIRST",
    "NAME_LAST",
    "CITY1",
    "COUNTRY",
    "REGIO",       # region/state
    "PSTLZ",       # postal code
    "STRAS",       # street address
    "TEL1_NUMBR",
    "SMTP_ADDR",   # from ADR6 join
]


class SAPExtractor(BaseExtractor):

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        config.source_system = "sap"
        super().__init__(spark, config)

    def extract_raw_changes(self, start_version: int | None = None) -> DataFrame:
        table = f"{self.config.catalog}.{self.config.bronze_schema}.sap_kna1"
        return self._read_cdf(table, start_version)

    def normalise(self, raw: DataFrame) -> DataFrame:
        """
        Unpivot KNA1 + ADR6 fields using LAEDA as record-level event_time.
        LAEDA is a date (YYYYMMDD) — cast to timestamp.
        """
        rows = []
        for field in KNA1_FIELDS:
            if field not in raw.columns:
                continue
            rows.append(
                raw.select(
                    F.col("KUNNR").alias("entity_id"),
                    F.lit(field).alias("source_field"),
                    F.col(field).cast("string").alias("value"),
                    # LAEDA is DATE type from Fivetran — cast to TIMESTAMP
                    F.to_timestamp(F.col("LAEDA").cast("string"), "yyyyMMdd")
                     .alias("event_time"),
                    F.concat_ws(
                        "-",
                        F.lit("sap"),
                        F.col("KUNNR"),
                        F.lit(field),
                        F.col("LAEDA").cast("string"),
                    ).alias("event_id"),
                )
            )

        if not rows:
            raise ValueError("No matching SAP fields found in Bronze table schema.")

        return rows[0].unionAll(*rows[1:]).filter(F.col("value").isNotNull())
