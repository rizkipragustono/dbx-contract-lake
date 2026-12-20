-- =============================================================================
-- 03_governance_tags_and_policies.sql
-- Unity Catalog Governed Tags, Masking Functions, RLS Function & Schema Policy
-- Aligned with FSD Section 6.14 (Governance & Access Management)
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;
USE SCHEMA user_management;

-- -----------------------------------------------------------------------------
-- 1. CLS MASKING FUNCTIONS (FSD 6.14.3.3)
-- -----------------------------------------------------------------------------

-- Email Masking: Domain-only or hashed for general users; full for pii_reader or transform SP
CREATE OR REPLACE FUNCTION fn_mask_pii_email(val STRING)
RETURNS STRING
LANGUAGE SQL
CONTAINS SQL
DETERMINISTIC
COMMENT 'Masks email addresses based on user group membership'
RETURN
    CASE
        WHEN val IS NULL THEN NULL
        -- Exempt transform SP and privileged PII readers
        WHEN is_account_group_member('corp-maa-digital-job-transform-executor')
          OR is_account_group_member('pii_reader')
          OR is_account_group_member('data_engineering_admin')
        THEN val
        -- General users see domain only if analytically required, or redacted prefix
        ELSE CONCAT('***@', COALESCE(REGEXP_EXTRACT(val, '@(.*)$', 1), 'domain.masked'))
    END;

-- Phone Masking: Return last 4 digits only or SHA-256 hash
CREATE OR REPLACE FUNCTION fn_mask_pii_phone(val STRING)
RETURNS STRING
LANGUAGE SQL
CONTAINS SQL
DETERMINISTIC
COMMENT 'Masks telephone numbers, retaining last 4 digits for operational audit'
RETURN
    CASE
        WHEN val IS NULL THEN NULL
        WHEN is_account_group_member('pii_reader')
          OR is_account_group_member('data_engineering_admin')
        THEN val
        ELSE CONCAT('***-***-', RIGHT(REGEXP_REPLACE(val, '[^0-9]', ''), 4))
    END;

-- Free-Text Masking: Redact completely beyond Silver boundary
CREATE OR REPLACE FUNCTION fn_mask_pii_freetext(val STRING)
RETURNS STRING
LANGUAGE SQL
CONTAINS SQL
DETERMINISTIC
COMMENT 'Redacts unstructured free-text fields that may carry unstructured PII'
RETURN
    CASE
        WHEN val IS NULL THEN NULL
        WHEN is_account_group_member('pii_reader') THEN val
        ELSE '[REDACTED_RESTRICTED_TEXT]'
    END;

-- -----------------------------------------------------------------------------
-- 2. RUNTIME RLS ROW FILTER FUNCTION (FSD 6.14.3.2)
-- -----------------------------------------------------------------------------
-- Evaluates fail-closed: A principal without entitlement sees empty set, not error.
CREATE OR REPLACE FUNCTION fn_maa_digital_gold_mart_row_access(scope_col STRING)
RETURNS BOOLEAN
LANGUAGE SQL
CONTAINS SQL
DETERMINISTIC
COMMENT 'ABAC Row Filter Function for Gold Mart tables based on composite scope key'
RETURN
    -- Exemption 1: Pipeline build service principals (must see full population to compute aggregates)
    -- Note: corp-maa-digital-job-bi-executor is deliberately NOT exempt!
    is_account_group_member('corp-maa-digital-job-mart-executor')
    OR is_account_group_member('corp-maa-digital-job-transform-executor')
    OR is_account_group_member('corp-maa-digital-job-ingest-executor')
    OR is_account_group_member('data_engineering_admin')
    
    -- Exemption 2: Active Superuser in Identity Path
    OR EXISTS (
        SELECT 1
        FROM map_pulse_maa_digital_prod.user_management.maa_digital_serving_users_current u
        WHERE LOWER(TRIM(u.user_email)) = LOWER(TRIM(current_user()))
          AND u.is_superuser = TRUE
    )
    
    -- Standard Users: Equality match against resolved scope concrete grain
    OR EXISTS (
        SELECT 1
        FROM map_pulse_maa_digital_prod.user_management.maa_digital_serving_user_scope_access_current s
        WHERE LOWER(TRIM(s.user_email)) = LOWER(TRIM(current_user()))
          AND UPPER(TRIM(s.rls_scope_key)) = UPPER(TRIM(COALESCE(scope_col, '')))
    );

-- -----------------------------------------------------------------------------
-- 3. SCHEMA-LEVEL ABAC ROW FILTER POLICY ON GOLD_MART (FSD 6.14.3.2)
-- -----------------------------------------------------------------------------
-- Binds automatically to any table carrying tag maa_digital_security_domain = 'gold_mart_rls'
-- Evaluates column tagged with maa_digital_rls_scope (e.g. rls_scope_key)
CREATE OR REPLACE POLICY maa_digital_gold_mart_row_filter
ON SCHEMA map_pulse_maa_digital_prod.gold_mart
ROW FILTER map_pulse_maa_digital_prod.user_management.fn_maa_digital_gold_mart_row_access
TO `account users`
FOR TABLES
WHEN has_tag_value('maa_digital_security_domain', 'gold_mart_rls')
MATCH COLUMNS
  has_tag('maa_digital_rls_scope') AS scope_col
USING COLUMNS (scope_col);

-- -----------------------------------------------------------------------------
-- 4. APPLY GOVERNED TAGS TO GOLD MART TABLE
-- -----------------------------------------------------------------------------
ALTER TABLE map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance
SET TAGS ('maa_digital_security_domain' = 'gold_mart_rls');

ALTER TABLE map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance
ALTER COLUMN rls_scope_key
SET TAGS ('maa_digital_rls_scope' = 'true');

-- -----------------------------------------------------------------------------
-- 5. SERVICE PRINCIPALS & LEAST-PRIVILEGE OBJECT GRANTS (FSD 6.14.3.2)
-- -----------------------------------------------------------------------------

-- Ingestion Executor: Writes to Landing and Bronze; resolves source secrets
GRANT USAGE ON CATALOG map_pulse_maa_digital_prod TO `corp-maa-digital-job-ingest-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.landing TO `corp-maa-digital-job-ingest-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.bronze TO `corp-maa-digital-job-ingest-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.quarantine TO `corp-maa-digital-job-ingest-executor`;
GRANT USAGE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.governance TO `corp-maa-digital-job-ingest-executor`;

-- Transformation Executor: Reads Bronze (unmasked), writes Silver & Gold
GRANT USAGE ON CATALOG map_pulse_maa_digital_prod TO `corp-maa-digital-job-transform-executor`;
GRANT USAGE, SELECT ON SCHEMA map_pulse_maa_digital_prod.bronze TO `corp-maa-digital-job-transform-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.silver TO `corp-maa-digital-job-transform-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.gold TO `corp-maa-digital-job-transform-executor`;
GRANT USAGE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.quarantine TO `corp-maa-digital-job-transform-executor`;
GRANT USAGE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.governance TO `corp-maa-digital-job-transform-executor`;

-- Mart Executor: Reads Gold, writes Gold Mart
GRANT USAGE ON CATALOG map_pulse_maa_digital_prod TO `corp-maa-digital-job-mart-executor`;
GRANT USAGE, SELECT ON SCHEMA map_pulse_maa_digital_prod.gold TO `corp-maa-digital-job-mart-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.gold_mart TO `corp-maa-digital-job-mart-executor`;

-- Governance Executor: Administers user management, tags, and policies
GRANT USAGE ON CATALOG map_pulse_maa_digital_prod TO `corp-maa-digital-job-governance-executor`;
GRANT USAGE, CREATE TABLE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.user_management TO `corp-maa-digital-job-governance-executor`;
GRANT USAGE, SELECT, MODIFY ON SCHEMA map_pulse_maa_digital_prod.governance TO `corp-maa-digital-job-governance-executor`;

-- BI Consumers & BI Executor: Reads Gold Mart only (subject to RLS Policy)
GRANT USAGE ON CATALOG map_pulse_maa_digital_prod TO `account users`;
GRANT USAGE, SELECT ON SCHEMA map_pulse_maa_digital_prod.gold_mart TO `account users`;
GRANT USAGE, SELECT ON SCHEMA map_pulse_maa_digital_prod.user_management TO `account users`;

