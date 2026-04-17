-- =============================================================================
-- AAG Unity Catalog Setup
-- Run once per environment (dev / staging / prod).
-- Replace :catalog with your catalog name (e.g. c360_dev, c360_prod).
-- =============================================================================

-- Catalog
CREATE CATALOG IF NOT EXISTS :catalog
    COMMENT 'AtomicAttributeGraph — graph-native customer data platform';

-- Schemas
CREATE SCHEMA IF NOT EXISTS :catalog.bronze
    COMMENT 'Raw source tables — append-only, CDF enabled';

CREATE SCHEMA IF NOT EXISTS :catalog.graph
    COMMENT 'AAG graph tables: nodes + relationships (Silver layer)';

CREATE SCHEMA IF NOT EXISTS :catalog.gold
    COMMENT 'Materialised serving layer: resolved customer profiles and traversals';

CREATE SCHEMA IF NOT EXISTS :catalog.config
    COMMENT 'Configuration: attribute_name_registry, source_priority';

-- Enable CDF by default for all new Delta tables in this catalog
ALTER CATALOG :catalog
    SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- =============================================================================
-- graph.nodes
-- =============================================================================
CREATE TABLE IF NOT EXISTS :catalog.graph.nodes (
    node_id     STRING    NOT NULL
                COMMENT 'UUID for entity nodes; SHA-256(node_type:value) for value nodes',
    node_type   STRING    NOT NULL
                COMMENT 'customer | company | asset | email | phone | city | ...',
    value       STRING
                COMMENT 'NULL for entity nodes; raw value for attribute-value nodes',
    checksum    STRING
                COMMENT 'SHA-256(value) for value nodes; deduplication key',
    created_at  TIMESTAMP NOT NULL,
    properties  MAP<STRING, STRING>
                COMMENT 'Arbitrary entity or value metadata'
)
USING DELTA
CLUSTER BY (node_type, checksum)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'           = 'true',
    'delta.autoOptimize.optimizeWrite'     = 'true',
    'delta.autoOptimize.autoCompact'       = 'true',
    'delta.dataSkippingNumIndexedCols'     = '4'
);

-- =============================================================================
-- graph.relationships
-- =============================================================================
CREATE TABLE IF NOT EXISTS :catalog.graph.relationships (
    source_node_id  STRING    NOT NULL
                    COMMENT 'Origin node — any node type',
    target_node_id  STRING    NOT NULL
                    COMMENT 'Destination node — any node type',
    rel_type        STRING    NOT NULL
                    COMMENT 'HAS_EMAIL | HAS_PHONE | WORKS_AT | OWNS | HAS_EMAIL_CONSENT | ...',
    updated_at      TIMESTAMP NOT NULL
                    COMMENT 'Field-level event time — NOT the source record write time',
    confidence      DOUBLE    NOT NULL DEFAULT 1.0
                    COMMENT '1.0 = deterministic; <1.0 = ML-derived or inferred',
    is_current      BOOLEAN   NOT NULL,
    source_system   STRING,
    source_event_id STRING,
    properties      MAP<STRING, STRING>
)
USING DELTA
CLUSTER BY (source_node_id, rel_type)
TBLPROPERTIES (
    'delta.enableChangeDataFeed'           = 'true',
    'delta.autoOptimize.optimizeWrite'     = 'true',
    'delta.autoOptimize.autoCompact'       = 'true',
    'delta.dataSkippingNumIndexedCols'     = '4'
);

-- Bloom filter index on target_node_id for graph traversal joins
CREATE BLOOMFILTER INDEX ON TABLE :catalog.graph.relationships
    FOR COLUMNS (target_node_id OPTIONS (fpp=0.1));
