"""
Salesforce CRM extractor — Tier 2 (record-level timestamps via Fivetran CDC).

Fivetran writes to bronze.salesforce_contact with:
  - _fivetran_synced: when Fivetran wrote the row
  - _fivetran_deleted: soft-delete flag
  - LastModifiedDate: Salesforce record-level modified timestamp (used as event_time)

Because Salesforce does not emit field-level timestamps on the Contact object,
all fields in a sync batch share the same LastModifiedDate. CDF replay extracts
only rows that changed since the last checkpoint version, which reduces (but does
not eliminate) record-level timestamp pollution for unchanged fields.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from aag.ingestion.base import BaseExtractor, ExtractorConfig

# Fields to extract from the Salesforce Contact object.
# Must have corresponding rows in attribute_name_registry for source_system='salesforce'.
CONTACT_FIELDS = [
    "Email",
    "FirstName",
    "LastName",
    "Phone",
    "MobilePhone",
    "MailingCity",
    "MailingPostalCode",
    "MailingCountry",
    "MailingStreet",
]


class SalesforceExtractor(BaseExtractor):

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        config.source_system = "salesforce"
        super().__init__(spark, config)

    def extract_raw_changes(self, start_version: int | None = None) -> DataFrame:
        table = f"{self.config.catalog}.{self.config.bronze_schema}.salesforce_contact"
        return (
            self._read_cdf(table, start_version)
            .filter(F.col("_fivetran_deleted").isNull() | (F.col("_fivetran_deleted") == False))  # noqa: E712
        )

    def normalise(self, raw: DataFrame) -> DataFrame:
        """
        Unpivot the wide Contact row into one row per field.
        Uses LastModifiedDate as event_time (record-level — Tier 2).
        """
        rows = []
        for field in CONTACT_FIELDS:
            rows.append(
                raw.select(
                    F.col("Id").alias("entity_id"),
                    F.lit(field).alias("source_field"),
                    F.col(field).cast("string").alias("value"),
                    F.col("LastModifiedDate").cast("timestamp").alias("event_time"),
                    F.concat_ws(
                        "-",
                        F.lit("sf"),
                        F.col("Id"),
                        F.lit(field),
                        F.col("LastModifiedDate").cast("string"),
                    ).alias("event_id"),
                )
            )

        return rows[0].unionAll(*rows[1:]).filter(F.col("value").isNotNull())
