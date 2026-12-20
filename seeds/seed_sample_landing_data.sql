-- =============================================================================
-- seeds/seed_sample_landing_data.sql
-- Ingestion Test Data: Valid and Anomaly Records for Lakehouse Simulation
-- Populates map_pulse_maa_digital_prod.landing.oms_transaction_detail_raw
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;
USE SCHEMA landing;

DELETE FROM oms_transaction_detail_raw WHERE 1=1;

INSERT INTO oms_transaction_detail_raw (
    org_code,
    tenant_code,
    domain_code,
    order_code,
    external_order_item_code,
    brand_code,
    brand_name,
    concept_code,
    create_time,
    quantity,
    item_price,
    paid_amount,
    order_status,
    cancel_remark,
    customer_email,
    customer_phone,
    _ingest_file_name,
    _ingest_timestamp
) VALUES
-- -----------------------------------------------------------------------------
-- 1. VALID RECORDS (Expected to pass Bronze, Silver, Gold, and enter Gold Mart)
-- -----------------------------------------------------------------------------
-- Converse @ Sports Station (ID)
(
    1001, 201, 'MAP_ID', 1000101, 'ITEM_001',
    'CONVERSE', 'Converse', 'SPORT_STATION',
    '2026-10-25 10:15:30', 1, 899000.00, 899000.00,
    'PAID', NULL, 'budi.santoso@gmail.com', '081234567890',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),
-- Converse @ Planet Sports Asia (ID)
(
    1001, 201, 'MAP_ID', 1000102, 'ITEM_002',
    'CONVERSE', 'Converse', 'PLANET_SPORTS',
    '2026-10-25 11:20:45', 2, 999000.00, 1998000.00,
    'COMPLETED', NULL, 'siti.aminah@yahoo.com', '081398765432',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),
-- Adidas @ Sports Station (ID)
(
    1001, 201, 'MAP_ID', 1000103, 'ITEM_003',
    'ADIDAS', 'Adidas', 'SPORT_STATION',
    '2026-10-25 14:05:12', 1, 3100000.00, 3100000.00,
    'SHIPPED', NULL, 'john.doe@gmail.com', '081122334455',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),
-- Adidas @ Planet Sports Asia (ID)
(
    1001, 201, 'MAP_ID', 1000104, 'ITEM_004',
    'ADIDAS', 'Adidas', 'PLANET_SPORTS',
    '2026-10-25 16:40:00', 1, 2500000.00, 2500000.00,
    'PAID', NULL, 'alex.tan@gmail.com', '081299887766',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),
-- Reebok @ Sports Station (ID)
(
    1001, 201, 'MAP_ID', 1000105, 'ITEM_005',
    'REEBOK', 'Reebok', 'SPORT_STATION',
    '2026-10-25 17:10:22', 1, 1299000.00, 1299000.00,
    'PAID', NULL, 'sarah.lee@gmail.com', '081511223344',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),

-- -----------------------------------------------------------------------------
-- 2. DEFECTIVE RECORDS (Crafted to trigger specific DQ Gates)
-- -----------------------------------------------------------------------------

-- Defect A: Triggers BRONZE business_key_not_null (QUARANTINE)
-- order_code IS NULL
(
    1001, 201, 'MAP_ID', NULL, 'ITEM_006',
    'CONVERSE', 'Converse', 'SPORT_STATION',
    '2026-10-25 18:00:00', 1, 799000.00, 799000.00,
    'PAID', NULL, 'corrupt.key@test.com', '081999999999',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),

-- Defect B: Triggers BRONZE source_timestamp_parseable (QUARANTINE)
-- create_time has invalid format
(
    1001, 201, 'MAP_ID', 1000107, 'ITEM_007',
    'CONVERSE', 'Converse', 'SPORT_STATION',
    'CORRUPT_TIMESTAMP_NOT_PARSEABLE', 1, 899000.00, 899000.00,
    'PAID', NULL, 'bad.time@test.com', '081888888888',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
),

-- Defect C: Passes Bronze, but triggers SILVER quantity_not_below_one & amount_not_negative (QUARANTINE)
-- quantity = -1, paid_amount = -500000.00
(
    1001, 201, 'MAP_ID', 1000108, 'ITEM_008',
    'CONVERSE', 'Converse', 'SPORT_STATION',
    '2026-10-25 19:30:00', -1, 500000.00, -500000.00,
    'PAID', 'Negative quantity defect', 'negative.test@test.com', '081777777777',
    'oms_transaction_detail_codex_20261025.csv', CURRENT_TIMESTAMP()
);

