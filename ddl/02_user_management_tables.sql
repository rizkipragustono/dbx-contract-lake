-- =============================================================================
-- 02_user_management_tables.sql
-- 5-Stage User Access Management & ABAC Resolution Schema (FSD 6.14.3.2)
-- Catalog: map_pulse_maa_digital_prod
-- Schema: user_management
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;
USE SCHEMA user_management;

-- -----------------------------------------------------------------------------
-- STAGE 1: LANDING (CURRENT STATE WRITTEN BY APPLICATION, OVERWRITTEN)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS maa_digital_landing_users_raw (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY,
    user_id               STRING        GENERATED ALWAYS AS (CONCAT('U', LPAD(CAST(id AS STRING), 6, '0'))),
    user_email            STRING        NOT NULL COMMENT 'Natural key matching Databricks account identity',
    user_name             STRING        NOT NULL COMMENT 'Display name',
    is_superuser          BOOLEAN       NOT NULL DEFAULT FALSE COMMENT 'Superusers bypass RLS evaluation',
    status                STRING        NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE / INACTIVE',
    valid_from            DATE          NOT NULL,
    valid_to              DATE          NOT NULL DEFAULT DATE '9999-12-31',
    source_system         STRING        DEFAULT 'HR_IDAM',
    created_at            TIMESTAMP     DEFAULT CURRENT_TIMESTAMP(),
    updated_at            TIMESTAMP     DEFAULT CURRENT_TIMESTAMP(),
    notes                 STRING
)
USING delta
COMMENT 'Landing layer: Mutable current user state populated by IAM';

CREATE TABLE IF NOT EXISTS maa_digital_landing_access_scope_raw (
    id                    BIGINT GENERATED ALWAYS AS IDENTITY,
    user_email            STRING        NOT NULL COMMENT 'FK to users raw',
    brand_id              STRING        NOT NULL DEFAULT 'ALL' COMMENT 'Brand code or ALL',
    concept_id            STRING        NOT NULL DEFAULT 'ALL' COMMENT 'Concept banner code or ALL',
    country_id            STRING        NOT NULL DEFAULT 'ALL' COMMENT 'Country code (e.g. ID) or ALL',
    grant_status          STRING        NOT NULL DEFAULT 'ACTIVE' COMMENT 'ACTIVE / INACTIVE',
    valid_from            DATE          NOT NULL,
    valid_to              DATE          NOT NULL DEFAULT DATE '9999-12-31',
    source_system         STRING        DEFAULT 'ACCESS_PORTAL',
    created_at            TIMESTAMP     DEFAULT CURRENT_TIMESTAMP(),
    updated_at            TIMESTAMP     DEFAULT CURRENT_TIMESTAMP(),
    notes                 STRING
)
USING delta
COMMENT 'Landing layer: Mutable current access grants populated by Access Portal';

-- -----------------------------------------------------------------------------
-- STAGE 2: CURATED SCD TYPE 2 + VALIDATION (AUDIT TRAIL & PREVENTIVE CONTROLS)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS maa_digital_curated_users_scd2 (
    user_version_key      STRING        NOT NULL COMMENT 'Surrogate version key: SHA2(user_email || effective_start_ts, 256)',
    user_id               STRING        NOT NULL,
    user_email            STRING        NOT NULL,
    user_name             STRING        NOT NULL,
    is_superuser          BOOLEAN       NOT NULL,
    status                STRING        NOT NULL,
    valid_from            DATE          NOT NULL,
    valid_to              DATE          NOT NULL,
    email_domain          STRING        NOT NULL COMMENT 'Parsed domain (e.g. map.co.id)',
    is_allowed_email_domain BOOLEAN     NOT NULL COMMENT 'Checked against corporate allowlist',
    row_hash              STRING        NOT NULL,
    effective_start_ts    TIMESTAMP     NOT NULL,
    effective_end_ts      TIMESTAMP     NOT NULL DEFAULT TIMESTAMP '9999-12-31 23:59:59',
    is_current            BOOLEAN       NOT NULL DEFAULT TRUE,
    validation_status     STRING        NOT NULL COMMENT 'VALID / REJECTED',
    validation_message    STRING
)
USING delta
COMMENT 'Curated layer: SCD Type 2 history of user identity with domain validation';

CREATE TABLE IF NOT EXISTS maa_digital_curated_access_scope_scd2 (
    access_scope_version_key STRING     NOT NULL COMMENT 'Surrogate version key',
    user_email            STRING        NOT NULL,
    brand_id              STRING        NOT NULL,
    concept_id            STRING        NOT NULL,
    country_id            STRING        NOT NULL,
    grant_status          STRING        NOT NULL,
    valid_from            DATE          NOT NULL,
    valid_to              DATE          NOT NULL,
    is_scope_valid        BOOLEAN       NOT NULL COMMENT 'TRUE if scope resolves to at least 1 real brand x concept x country',
    scope_match_count     INT           NOT NULL COMMENT 'Number of concrete grain combinations matched',
    row_hash              STRING        NOT NULL,
    effective_start_ts    TIMESTAMP     NOT NULL,
    effective_end_ts      TIMESTAMP     NOT NULL DEFAULT TIMESTAMP '9999-12-31 23:59:59',
    is_current            BOOLEAN       NOT NULL DEFAULT TRUE,
    validation_status     STRING        NOT NULL,
    validation_message    STRING
)
USING delta
COMMENT 'Curated layer: SCD Type 2 history of grants with referential validation against dim_brand_concept_country';

-- -----------------------------------------------------------------------------
-- STAGE 3: SERVING (CURRENT BUSINESS-VALID AND RUNTIME-ELIGIBLE SUBSET)
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW maa_digital_serving_users_current AS
SELECT
    user_id,
    user_email,
    user_name,
    is_superuser,
    status,
    valid_from,
    valid_to
FROM maa_digital_curated_users_scd2
WHERE is_current = TRUE
  AND status IN ('ACTIVE', 'SUPERUSER')
  AND is_allowed_email_domain = TRUE
  AND CURRENT_DATE() BETWEEN valid_from AND valid_to;

CREATE OR REPLACE VIEW maa_digital_serving_access_scope_current AS
SELECT
    s.user_email,
    s.brand_id,
    s.concept_id,
    s.country_id,
    s.grant_status,
    s.valid_from,
    s.valid_to
FROM maa_digital_curated_access_scope_scd2 s
JOIN maa_digital_serving_users_current u ON s.user_email = u.user_email
WHERE s.is_current = TRUE
  AND s.grant_status = 'ACTIVE'
  AND s.is_scope_valid = TRUE
  AND CURRENT_DATE() BETWEEN s.valid_from AND s.valid_to;

-- -----------------------------------------------------------------------------
-- STAGE 4: RESOLVED CONCRETE SCOPE (HIERARCHY EXPANDED INTO CONCRETE GRAIN)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS maa_digital_serving_user_scope_access_current (
    user_email            STRING        NOT NULL,
    brand_code            STRING        NOT NULL,
    concept_code          STRING        NOT NULL,
    country_code          STRING        NOT NULL,
    rls_scope_key         STRING        NOT NULL COMMENT 'UPPER(CONCAT_WS("|", brand_code, concept_code, country_code))',
    resolved_at           TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP()
)
USING delta
COMMENT 'Resolved layer: Concrete brand x concept x country combinations evaluated by runtime RLS';

