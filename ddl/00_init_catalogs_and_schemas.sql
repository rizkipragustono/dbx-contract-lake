-- =============================================================================
-- 00_init_catalogs_and_schemas.sql
-- Initializes the Medallion Architecture namespaces in Unity Catalog.
-- Catalog: map_pulse_maa_digital_prod
-- Schemas: landing, bronze, silver, gold, gold_mart, quarantine, user_management, governance
-- Aligned with MAA BigQuery Migration FSD Sections 5.2, 6.4, 6.12, 6.14
-- =============================================================================

CREATE CATALOG IF NOT EXISTS map_pulse_maa_digital_prod
COMMENT 'Target Unity Catalog for MAP Pulse MAA Digital Commerce Lakehouse';

USE CATALOG map_pulse_maa_digital_prod;

-- 1. Landing: Raw transient unmasked drops (DE and Ingestion SP only)
CREATE SCHEMA IF NOT EXISTS landing
COMMENT 'Transient unstandardized raw source drops; contains unmasked PII';

-- 2. Bronze: Source-aligned Delta tables with raw identifiers and contract metadata
CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Source-aligned Delta tables with run metadata and quality flags';

-- 3. Silver: Cleaned, deduplicated, conformed business keys, masked PII
CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Standardized enterprise business entities; PII masked, keys hashed';

-- 4. Gold: Conformed dimensional model (facts & dims); strictly populated scope columns
CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Conformed analytical dimensional facts and dimensions; contains central dq_rule table';

-- 5. Gold Mart: Aggregated BI serving layer protected by schema-level ABAC Row Filter
CREATE SCHEMA IF NOT EXISTS gold_mart
COMMENT 'BI and analytical serving layer; protected by ABAC schema-level RLS policy';

-- 6. Quarantine: Rejected records from Bronze/Silver/Gold with full original payload
CREATE SCHEMA IF NOT EXISTS quarantine
COMMENT 'Quarantined defective records with audit envelope and failure reasons';

-- 7. User Management: 5-stage RLS resolution chain and ABAC filter function
CREATE SCHEMA IF NOT EXISTS user_management
COMMENT 'Security entitlement store and RLS resolution chain';

-- 8. Governance: Central anomaly event logs, audit trails, and data quality metrics
CREATE SCHEMA IF NOT EXISTS governance
COMMENT 'Data quality anomaly event repository and governance audit store';

