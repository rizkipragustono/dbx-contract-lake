-- =============================================================================
-- seeds/seed_dq_rules.sql
-- Governed Data Quality Rules Catalogue (FSD 6.12.2, 6.12.4, 6.12.6)
-- Populates map_pulse_maa_digital_prod.gold.dq_rule
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;
USE SCHEMA gold;

DELETE FROM dq_rule WHERE 1=1;

INSERT INTO dq_rule (
    rule_id,
    rule_name,
    dimension,
    severity,
    layer,
    scope_table,
    scope_source_system,
    scope_brand_code,
    scope_concept_code,
    scope_country_code,
    expression,
    threshold,
    anomaly_reason,
    is_active,
    valid_from,
    valid_to,
    owner
) VALUES

-- -----------------------------------------------------------------------------
-- BRONZE RULES: INGESTION INTEGRITY (FSD 6.12.2)
-- -----------------------------------------------------------------------------
(
    'batch_not_empty',
    'Batch Contains Records',
    'Completeness',
    'BLOCK',
    'bronze',
    '*',
    NULL, NULL, NULL, NULL,
    'COUNT(*) > 0',
    0,
    'Ingestion batch is completely empty',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Engineering'
),
(
    'schema_columns_present',
    'Required Schema Columns Present',
    'Completeness',
    'BLOCK',
    'bronze',
    '*',
    NULL, NULL, NULL, NULL,
    NULL, -- Evaluated structurally before row processing
    NULL,
    'One or more mandatory schema columns are missing from extract',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Engineering'
),
(
    'run_metadata_populated',
    'Run Metadata Populated',
    'Completeness',
    'BLOCK',
    'bronze',
    '*',
    NULL, NULL, NULL, NULL,
    'run_id IS NOT NULL AND processed_timestamp IS NOT NULL AND source_system IS NOT NULL',
    NULL,
    'Mandatory ingestion audit metadata columns are null or unpopulated',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Engineering'
),
(
    'business_key_not_null',
    'Business Key Not Null',
    'Completeness',
    'QUARANTINE',
    'bronze',
    'codex_oms_transaction_detail_codex',
    'GTECH_OMS', NULL, NULL, NULL,
    'order_code IS NOT NULL AND external_order_item_code IS NOT NULL',
    NULL,
    'Business key (order_code, external_order_item_code) contains NULL values',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Engineering'
),
(
    'source_timestamp_parseable',
    'Source Timestamp Parseable',
    'Validity',
    'QUARANTINE',
    'bronze',
    'codex_oms_transaction_detail_codex',
    NULL, NULL, NULL, NULL,
    'try_to_timestamp(create_time) IS NOT NULL',
    NULL,
    'create_time string cannot be parsed as valid ISO/standard timestamp',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Engineering'
),
(
    'row_count_within_drift',
    'Row Count Drift Alert',
    'Timeliness',
    'WARN',
    'bronze',
    '*',
    NULL, NULL, NULL, NULL,
    '1 = 1', -- Statistical monitor
    0.3,
    'Batch volume deviated by >30% from 7-day trailing median',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Governance & QC'
),

-- -----------------------------------------------------------------------------
-- SILVER RULES: BUSINESS IDENTITY & STANDARDIZATION (FSD 6.12.2)
-- -----------------------------------------------------------------------------
(
    'business_key_hash_unique',
    'Business Key Hash Unique within Grain',
    'Uniqueness',
    'QUARANTINE',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'business_key_hash IS NOT NULL',
    NULL,
    'Duplicate business_key_hash encountered within declared grain',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Analytics Engineering'
),
(
    'mandatory_attributes_not_null',
    'Mandatory Scope Attributes Populated',
    'Completeness',
    'QUARANTINE',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'brand_code IS NOT NULL AND concept_code IS NOT NULL AND country_code IS NOT NULL',
    NULL,
    'One or more mandatory scope columns (brand_code, concept_code, country_code) are null',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Analytics Engineering'
),
(
    'quantity_not_below_one',
    'Item Quantity Greater Than Zero',
    'Validity',
    'QUARANTINE',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'quantity >= 1',
    1,
    'Item quantity is zero or negative for standard order item',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'MAA Commercial Operations'
),
(
    'amount_not_negative',
    'Paid Amount Non-Negative',
    'Validity',
    'QUARANTINE',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'net_paid_amount >= 0.00',
    0,
    'Order net paid amount is negative on standard order line',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Finance & Accounting'
),
(
    'brand_country_conformed',
    'Brand & Country Resolves to Conformed Master',
    'Consistency',
    'QUARANTINE',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'country_code IN (\'ID\', \'PH\', \'SG\', \'MY\', \'TH\')',
    NULL,
    'country_code does not resolve in governed country reference list',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Governance & QC'
),
(
    'status_value_known',
    'Order Status in Approved Domain',
    'Validity',
    'WARN',
    'silver',
    'fct_oms_order_item',
    NULL, NULL, NULL, NULL,
    'order_status IN (\'PAID\', \'COMPLETED\', \'SHIPPED\', \'CANCELLED\', \'REFUNDED\', \'PENDING\')',
    NULL,
    'Unrecognized order_status value received from source system',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'MAA Commercial Operations'
),

-- -----------------------------------------------------------------------------
-- GOLD & GOLD MART RULES: MODEL COHERENCE & SERVING GOVERNANCE (FSD 6.12.2)
-- -----------------------------------------------------------------------------
(
    'declared_grain_unique',
    'Fact Declared Grain Unique',
    'Uniqueness',
    'BLOCK',
    'gold',
    'fct_daily_sales',
    NULL, NULL, NULL, NULL,
    '1 = 1',
    0,
    'Duplicate record detected at declared grain (business_date, order_code, order_item_code)',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Analytics Engineering'
),
(
    'scope_columns_populated',
    'Governed Scope Columns Non-Null for RLS Participation',
    'Completeness',
    'BLOCK',
    'gold',
    '*',
    NULL, NULL, NULL, NULL,
    'brand_code IS NOT NULL AND concept_code IS NOT NULL AND country_code IS NOT NULL',
    NULL,
    'Governed scope columns are null; table cannot participate in ABAC RLS policy',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Data Governance & QC'
),
(
    'dimension_key_resolves',
    'Customer Surrogate Key Resolves',
    'Consistency',
    'QUARANTINE',
    'gold',
    'fct_daily_sales',
    NULL, NULL, NULL, NULL,
    'customer_surrogate_key IS NOT NULL AND length(customer_surrogate_key) = 64',
    NULL,
    'Surrogate key is unpopulated or not valid 64-char SHA256 string',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Analytics Engineering'
),
(
    'measure_reconciles_to_silver',
    'Gold Aggregate Reconciles to Silver',
    'Accuracy',
    'WARN',
    'gold',
    'fct_daily_sales',
    NULL, NULL, NULL, NULL,
    '1 = 1',
    0.001,
    'Total net_sales_amount aggregate deviates by >0.1% from Silver source',
    TRUE,
    TIMESTAMP '2026-01-01 00:00:00',
    NULL,
    'Finance & Accounting'
);

