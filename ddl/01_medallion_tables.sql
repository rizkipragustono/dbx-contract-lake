-- =============================================================================
-- 01_medallion_tables.sql
-- Table definitions for Medallion layers, DQ Rules, Quarantine, and Governance
-- Aligned with FSD Section 6.12 (Data Quality) and Section 6.14 (Governance)
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;

-- -----------------------------------------------------------------------------
-- 1. CENTRALIZED DATA QUALITY RULE TABLE (FSD 6.12.6)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dq_rule (
    rule_id               STRING        NOT NULL COMMENT 'Unique rule identifier, referenced by failed_rules',
    rule_name             STRING        NOT NULL COMMENT 'Descriptive rule name (e.g., business_key_not_null)',
    dimension             STRING        NOT NULL COMMENT 'Completeness / Validity / Uniqueness / Consistency / Timeliness / Accuracy',
    severity              STRING        NOT NULL COMMENT 'BLOCK / QUARANTINE / WARN',
    layer                 STRING        NOT NULL COMMENT 'Layer rule applies at: bronze, silver, gold',
    scope_table           STRING        NOT NULL COMMENT 'Target table name or wildcard *',
    scope_source_system   STRING        COMMENT 'Optional narrowing to source system family (e.g. GTECH_OMS)',
    scope_brand_code      STRING        COMMENT 'Optional narrowing to specific brand',
    scope_concept_code    STRING        COMMENT 'Optional narrowing to specific concept',
    scope_country_code    STRING        COMMENT 'Optional narrowing to specific country',
    expression            STRING        COMMENT 'Executable SQL predicate expression',
    threshold             DOUBLE        COMMENT 'Numeric threshold where rule is parameterized',
    anomaly_reason        STRING        NOT NULL COMMENT 'Human-readable failure message written to quarantine',
    is_active             BOOLEAN       NOT NULL DEFAULT TRUE COMMENT 'Toggle active state without deleting',
    valid_from            TIMESTAMP     NOT NULL COMMENT 'Rule versioning start timestamp',
    valid_to              TIMESTAMP     COMMENT 'Rule versioning end timestamp (null for current)',
    owner                 STRING        NOT NULL COMMENT 'Accountable team or role'
)
USING delta
COMMENT 'Central repository of governed data quality rules across all medallion layers';

-- -----------------------------------------------------------------------------
-- 2. CENTRALIZED ANOMALY EVENT TRACKING TABLE (FSD 6.12.9)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS governance.dq_anomaly_event (
    anomaly_id            STRING        NOT NULL COMMENT 'SHA-256(run_id || object_name || business_key_hash || rule_id)',
    run_id                STRING        NOT NULL COMMENT 'Job execution run_id',
    job_id                STRING        NOT NULL COMMENT 'Lakeflow pipeline / job identifier',
    layer                 STRING        NOT NULL COMMENT 'Medallion layer where anomaly was detected',
    object_name           STRING        NOT NULL COMMENT 'Fully qualified target table name',
    business_key_hash     STRING        NOT NULL COMMENT 'Deterministic hash identifying defective record without raw PII',
    source_system         STRING        COMMENT 'Source system code',
    brand_code            STRING        COMMENT 'Brand scope code',
    concept_code          STRING        COMMENT 'Concept scope code',
    country_code          STRING        COMMENT 'Country scope code',
    rule_id               STRING        NOT NULL COMMENT 'Rule identifier that triggered anomaly',
    rule_name             STRING        NOT NULL COMMENT 'Rule name',
    rule_type             STRING        NOT NULL COMMENT 'RULE_BASED or STATISTICAL',
    severity              STRING        NOT NULL COMMENT 'BLOCK / QUARANTINE / WARN',
    observed_value        STRING        COMMENT 'Value found during evaluation (masked if classified)',
    expected_condition    STRING        COMMENT 'Rule condition text captured at runtime',
    detected_at           TIMESTAMP     NOT NULL COMMENT 'Detection timestamp',
    disposition           STRING        NOT NULL COMMENT 'quarantined / passed_with_warning / released / discarded',
    resolved_at           TIMESTAMP     COMMENT 'Resolution timestamp (null while open)',
    resolved_by           STRING        COMMENT 'User or agent who resolved incident',
    resolution_note       STRING        COMMENT 'Audit rationale for closure'
)
USING delta
COMMENT 'Governed repository of every data quality anomaly detected across all pipelines';

-- -----------------------------------------------------------------------------
-- 3. CONFORMED BRAND X CONCEPT X COUNTRY REFERENCE TABLE
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_brand_concept_country (
    scope_key             STRING        NOT NULL COMMENT 'Composite brand_code|concept_code|country_code',
    brand_code            STRING        NOT NULL,
    brand_name            STRING,
    concept_code          STRING        NOT NULL,
    concept_name          STRING,
    country_code          STRING        NOT NULL,
    is_active             BOOLEAN       NOT NULL DEFAULT TRUE
)
USING delta
COMMENT 'Conformed reference table defining legitimate Brand x Concept x Country scope combinations';

-- -----------------------------------------------------------------------------
-- 4. LANDING: TRANSIENT RAW INGESTION TABLE
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS landing.oms_transaction_detail_raw (
    org_code                  BIGINT,
    tenant_code               BIGINT,
    domain_code               STRING,
    order_code                BIGINT,
    external_order_item_code  STRING,
    brand_code                STRING,
    brand_name                STRING,
    concept_code              STRING,
    create_time               STRING,
    quantity                  INT,
    item_price                DECIMAL(18, 2),
    paid_amount               DECIMAL(18, 2),
    order_status              STRING,
    cancel_remark             STRING,
    customer_email            STRING,
    customer_phone            STRING,
    _ingest_file_name         STRING,
    _ingest_timestamp         TIMESTAMP
)
USING delta
COMMENT 'Transient raw drop landing table for GTech OMS export files';

-- -----------------------------------------------------------------------------
-- 5. BRONZE: SOURCE-ALIGNED DELTA TABLE WITH CONTRACT METADATA (FSD 5.5)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.codex_oms_transaction_detail_codex (
    -- Source fields
    org_code                  BIGINT,
    tenant_code               BIGINT,
    domain_code               STRING,
    order_code                BIGINT,
    external_order_item_code  STRING,
    brand_code                STRING,
    brand_name                STRING,
    concept_code              STRING,
    create_time               STRING,
    quantity                  INT,
    item_price                DECIMAL(18, 2),
    paid_amount               DECIMAL(18, 2),
    order_status              STRING,
    cancel_remark             STRING,
    customer_email            STRING,
    customer_phone            STRING,
    -- Contract Metadata columns (FSD 5.5)
    run_id                    STRING        NOT NULL,
    processed_timestamp       TIMESTAMP     NOT NULL,
    source_system             STRING        NOT NULL,
    country_code              STRING        NOT NULL,
    business_key_hash         STRING        NOT NULL,
    valid_from                TIMESTAMP     NOT NULL,
    valid_to                  TIMESTAMP,
    is_current                BOOLEAN       NOT NULL,
    is_anomaly                BOOLEAN       NOT NULL,
    anomaly_reason            STRING,
    is_quarantined            BOOLEAN       NOT NULL
)
USING delta
COMMENT 'Bronze layer: Source-aligned Delta table for GTech OMS Transaction Detail';

-- Logical split views for consumption and quarantine routing (FSD 6.12.3)
CREATE OR REPLACE VIEW bronze.v_codex_oms_transaction_detail_codex_valid AS
SELECT * FROM bronze.codex_oms_transaction_detail_codex
WHERE is_quarantined = FALSE;

CREATE OR REPLACE VIEW bronze.v_codex_oms_transaction_detail_codex_invalid AS
SELECT * FROM bronze.codex_oms_transaction_detail_codex
WHERE is_quarantined = TRUE;

-- -----------------------------------------------------------------------------
-- 6. BRONZE QUARANTINE TABLE (FSD 6.12.3)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS quarantine.bronze_codex_oms_transaction_detail_codex (
    -- Original row payload preserved completely
    org_code                  BIGINT,
    tenant_code               BIGINT,
    domain_code               STRING,
    order_code                BIGINT,
    external_order_item_code  STRING,
    brand_code                STRING,
    brand_name                STRING,
    concept_code              STRING,
    create_time               STRING,
    quantity                  INT,
    item_price                DECIMAL(18, 2),
    paid_amount               DECIMAL(18, 2),
    order_status              STRING,
    cancel_remark             STRING,
    customer_email            STRING,
    customer_phone            STRING,
    -- Quarantine Envelope (FSD 6.12.3)
    quarantine_id             STRING        NOT NULL,
    source_layer              STRING        NOT NULL,
    source_table              STRING        NOT NULL,
    run_id                    STRING        NOT NULL,
    quarantined_at            TIMESTAMP     NOT NULL,
    failed_rules              ARRAY<STRING> NOT NULL,
    failed_severity           STRING        NOT NULL,
    anomaly_reason            STRING,
    business_key_hash         STRING        NOT NULL,
    source_system             STRING        NOT NULL,
    country_code              STRING        NOT NULL,
    processed_timestamp       TIMESTAMP     NOT NULL
)
USING delta
TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 90 days')
COMMENT 'Quarantined Bronze records failing DQ rules with audit envelope';

-- -----------------------------------------------------------------------------
-- 7. SILVER: STANDARDIZED BUSINESS ENTITIES & MASKED PII (FSD 6.14.3.3)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.fct_oms_order_item (
    order_code                BIGINT        NOT NULL,
    order_item_code           STRING        NOT NULL,
    order_timestamp           TIMESTAMP     NOT NULL,
    business_date             DATE          NOT NULL,
    brand_code                STRING        NOT NULL,
    concept_code              STRING        NOT NULL,
    country_code              STRING        NOT NULL,
    quantity                  INT           NOT NULL,
    item_price                DECIMAL(18, 2),
    net_paid_amount           DECIMAL(18, 2),
    order_status              STRING,
    -- Masked PII (Protected at Silver boundary)
    customer_email_hash       STRING        COMMENT 'SHA-256 hashed customer email for joining',
    customer_email_domain     STRING        COMMENT 'Domain extracted for segmentation (e.g. gmail.com)',
    customer_phone_hash       STRING        COMMENT 'SHA-256 hashed customer phone',
    -- Governance metadata
    business_key_hash         STRING        NOT NULL,
    run_id                    STRING        NOT NULL,
    processed_timestamp       TIMESTAMP     NOT NULL,
    is_anomaly                BOOLEAN       NOT NULL,
    anomaly_reason            STRING,
    is_quarantined            BOOLEAN       NOT NULL
)
USING delta
COMMENT 'Silver layer: Standardized order items with masked PII and conformed keys';

-- Silver Quarantine
CREATE TABLE IF NOT EXISTS quarantine.silver_fct_oms_order_item (
    order_code                BIGINT,
    order_item_code           STRING,
    business_key_hash         STRING,
    brand_code                STRING,
    concept_code              STRING,
    country_code              STRING,
    quantity                  INT,
    net_paid_amount           DECIMAL(18, 2),
    quarantine_id             STRING        NOT NULL,
    source_layer              STRING        NOT NULL,
    source_table              STRING        NOT NULL,
    run_id                    STRING        NOT NULL,
    quarantined_at            TIMESTAMP     NOT NULL,
    failed_rules              ARRAY<STRING> NOT NULL,
    failed_severity           STRING        NOT NULL,
    anomaly_reason            STRING,
    processed_timestamp       TIMESTAMP     NOT NULL
)
USING delta
COMMENT 'Quarantined Silver records failing business validations';

-- -----------------------------------------------------------------------------
-- 8. GOLD: CONFORMED FACT LAYER (FSD 6.14.3.2)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.fct_daily_sales (
    date_key                  INT           NOT NULL,
    order_code                BIGINT        NOT NULL,
    order_item_code           STRING        NOT NULL,
    business_date             DATE          NOT NULL,
    -- Governed Scope Columns (strictly populated on every row)
    brand_code                STRING        NOT NULL,
    concept_code              STRING        NOT NULL,
    country_code              STRING        NOT NULL,
    order_status              STRING,
    total_quantity            INT           NOT NULL,
    gross_sales_amount        DECIMAL(18, 2),
    net_sales_amount          DECIMAL(18, 2),
    -- Masked customer surrogate
    customer_surrogate_key    STRING        NOT NULL,
    business_key_hash         STRING        NOT NULL,
    processed_timestamp       TIMESTAMP     NOT NULL
)
USING delta
COMMENT 'Gold layer: Conformed daily sales facts with governed scope columns';

-- -----------------------------------------------------------------------------
-- 9. GOLD MART: BI SERVING LAYER WITH ABAC RLS SCOPE KEY (FSD 6.14.3.2)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold_mart.mart_omnichannel_sales_performance (
    business_date             DATE          NOT NULL,
    -- Governed Scope Columns (MANDATORY for RLS participation)
    brand_code                STRING        NOT NULL,
    concept_code              STRING        NOT NULL,
    country_code              STRING        NOT NULL,
    -- Runtime ABAC Contract: Composite scope column evaluated by schema-level policy
    rls_scope_key             STRING        NOT NULL COMMENT 'Composite brand_code|concept_code|country_code for ABAC RLS evaluation',
    order_status              STRING,
    total_orders              BIGINT,
    total_units_sold          BIGINT,
    gross_sales_amount        DECIMAL(18, 2),
    net_sales_amount          DECIMAL(18, 2),
    active_customers_count    BIGINT,
    processed_timestamp       TIMESTAMP     NOT NULL
)
USING delta
COMMENT 'Gold Mart layer: Aggregated BI sales performance protected by ABAC schema policy';

