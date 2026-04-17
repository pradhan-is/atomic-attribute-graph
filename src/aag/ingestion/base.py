"""
Abstract base class for AAG source extractors.

All source extractors must:
1. Read incremental changes from Bronze (via CDF or full-diff).
2. Normalise to a standard FieldEvent schema.
3. Join against the attribute_name_registry to produce canonical rel_type values.
4. Return a DataFrame ready for graph.nodes + graph.relationships upsert.

The normalised FieldEvent schema:
    source_node_id  STRING   -- canonical customer / entity ID
    target_node_id  STRING   -- SHA-256(rel_type:value) — computed by base class
    rel_type        STRING   -- canonical rel type from registry (e.g. HAS_EMAIL)
    value           STRING   -- the attribute value (for value node creation)
    node_type       STRING   -- value node type (email, phone, city, ...)
    updated_at      TIMESTAMP
    confidence      DOUBLE
    source_system   STRING
    source_event_id STRING
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from aag.utils.checksum import value_node_id


@dataclass
class ExtractorConfig:
    """Configuration shared by all source extractors."""
    catalog: str               # Unity Catalog name, e.g. "c360"
    bronze_schema: str = "bronze"
    config_schema: str = "config"
    registry_version: str = "v1"
    source_system: str = ""    # Set by each subclass


class BaseExtractor(ABC):
    """
    Abstract base class. Subclasses implement `extract_raw_changes()`
    and `normalise()`. The base class handles registry joins and node ID
    generation.
    """

    def __init__(self, spark: SparkSession, config: ExtractorConfig) -> None:
        self.spark = spark
        self.config = config
        self._registry: DataFrame | None = None

    # ── Public API ────────────────────────────────────────────────────

    def run(self, start_version: int | None = None) -> DataFrame:
        """
        Full extraction pipeline for one source.
        Returns a normalised FieldEvent DataFrame ready for graph upsert.
        """
        raw = self.extract_raw_changes(start_version)
        unpivoted = self.normalise(raw)
        return self._enrich(unpivoted)

    # ── Abstract methods (implement per source) ───────────────────────

    @abstractmethod
    def extract_raw_changes(self, start_version: int | None) -> DataFrame:
        """
        Read incremental changes from Bronze.
        For Tier 2 sources: use table_changes() CDF replay.
        For Tier 1 sources (Segment): read new insert rows directly.
        """
        ...

    @abstractmethod
    def normalise(self, raw: DataFrame) -> DataFrame:
        """
        Unpivot the raw source DataFrame into one row per changed field.

        Required output columns:
            entity_id    STRING  -- source system's entity identifier
            source_field STRING  -- source-specific field name (pre-registry)
            value        STRING
            event_time   TIMESTAMP  -- field-level event time
            event_id     STRING     -- idempotency key
        """
        ...

    # ── Private helpers ───────────────────────────────────────────────

    def _load_registry(self) -> DataFrame:
        if self._registry is None:
            self._registry = (
                self.spark.table(
                    f"{self.config.catalog}.{self.config.config_schema}"
                    ".attribute_name_registry"
                )
                .filter(
                    (F.col("source_system") == self.config.source_system)
                    & (F.col("is_active") == True)  # noqa: E712
                    & (F.col("registry_version") == self.config.registry_version)
                )
                .select("source_field", "canonical_name", "rel_type")
            )
        return self._registry

    def _enrich(self, unpivoted: DataFrame) -> DataFrame:
        """
        Join against the attribute name registry and compute node IDs.
        Converts the normalised unpivoted frame into the final FieldEvent schema.
        """
        registry = self._load_registry()
        node_id_udf = F.udf(value_node_id, StringType())

        return (
            unpivoted
            .join(registry, on="source_field", how="inner")
            .withColumn(
                "target_node_id",
                node_id_udf(F.col("canonical_name"), F.col("value")),
            )
            .select(
                F.col("entity_id").alias("source_node_id"),
                F.col("target_node_id"),
                F.col("rel_type"),
                F.col("value"),
                F.col("canonical_name").alias("node_type"),
                F.col("event_time").alias("updated_at"),
                F.lit(1.0).cast("double").alias("confidence"),
                F.lit(self.config.source_system).alias("source_system"),
                F.col("event_id").alias("source_event_id"),
            )
            .filter(F.col("value").isNotNull() & (F.col("value") != ""))
        )

    # ── CDF helper ────────────────────────────────────────────────────

    def _read_cdf(self, table: str, start_version: int | None) -> DataFrame:
        """Read Delta Change Data Feed from a Bronze table."""
        reader = (
            self.spark.read.format("delta")
            .option("readChangeData", "true")
        )
        if start_version is not None:
            reader = reader.option("startingVersion", start_version)
        else:
            reader = reader.option("startingVersion", 0)

        return (
            reader.table(table)
            .filter(F.col("_change_type").isin(["insert", "update_postimage"]))
        )
