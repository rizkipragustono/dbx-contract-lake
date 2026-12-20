-- =============================================================================
-- seeds/seed_user_management.sql
-- Seed Data for Access Entitlements, Test Personas, and Conformed Scope Dimensions
-- Aligned with FSD Section 6.14.3.2 and Section 6.14.3.6 (Test Scenarios)
-- =============================================================================

USE CATALOG map_pulse_maa_digital_prod;

-- -----------------------------------------------------------------------------
-- 1. CONFORMED BRAND X CONCEPT X COUNTRY COMBINATIONS
-- -----------------------------------------------------------------------------
USE SCHEMA gold;
DELETE FROM dim_brand_concept_country WHERE 1=1;

INSERT INTO dim_brand_concept_country (
    scope_key,
    brand_code,
    brand_name,
    concept_code,
    concept_name,
    country_code,
    is_active
) VALUES
('CONVERSE|SPORT_STATION|ID',   'CONVERSE',    'Converse',          'SPORT_STATION', 'Sports Station',     'ID', TRUE),
('CONVERSE|PLANET_SPORTS|ID',   'CONVERSE',    'Converse',          'PLANET_SPORTS', 'Planet Sports Asia', 'ID', TRUE),
('ADIDAS|SPORT_STATION|ID',     'ADIDAS',      'Adidas',            'SPORT_STATION', 'Sports Station',     'ID', TRUE),
('ADIDAS|PLANET_SPORTS|ID',     'ADIDAS',      'Adidas',            'PLANET_SPORTS', 'Planet Sports Asia', 'ID', TRUE),
('REEBOK|SPORT_STATION|ID',     'REEBOK',      'Reebok',            'SPORT_STATION', 'Sports Station',     'ID', TRUE),
('NEW_BALANCE|FOOT_LOCKER|ID',  'NEW_BALANCE', 'New Balance',       'FOOT_LOCKER',   'Foot Locker',        'ID', TRUE),
('CONVERSE|SPORT_STATION|PH',   'CONVERSE',    'Converse',          'SPORT_STATION', 'Sports Station',     'PH', TRUE),
('ADIDAS|SPORT_STATION|PH',     'ADIDAS',      'Adidas',            'SPORT_STATION', 'Sports Station',     'PH', TRUE);

-- -----------------------------------------------------------------------------
-- 2. SEED USERS IN LANDING (FSD 6.14.3.2 Stage 1)
-- -----------------------------------------------------------------------------
USE SCHEMA user_management;
DELETE FROM maa_digital_landing_users_raw WHERE 1=1;

INSERT INTO maa_digital_landing_users_raw (
    user_email,
    user_name,
    is_superuser,
    status,
    valid_from,
    valid_to,
    source_system,
    notes
) VALUES
-- Persona 1: Superuser (Bypasses RLS)
('admin.user@map.co.id', 'MAA Cloud Platform Admin', TRUE, 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'HR_IDAM', 'Workspace Superuser'),

-- Persona 2: Country Head (Broad grant: ALL brands, ALL concepts in Indonesia)
('id.head@map.co.id', 'Country Commercial Director ID', FALSE, 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'HR_IDAM', 'Executive ID Scope'),

-- Persona 3: Specific Brand Buyer (Converse only in Sports Station Indonesia)
('converse.buyer@map.co.id', 'Converse Sports Station Buyer', FALSE, 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'HR_IDAM', 'Brand Buyer Single Scope'),

-- Persona 4: Multi-brand Banner Analyst (Planet Sports Asia, all carried brands)
('planet.analyst@map.co.id', 'Planet Sports Merchandising Analyst', FALSE, 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'HR_IDAM', 'Concept Scope Multi Brand'),

-- Persona 5: Deactivated User (Offboarding Safety Net Test)
('former.employee@map.co.id', 'Former Merchandiser', FALSE, 'INACTIVE', DATE '2025-01-01', DATE '2026-02-01', 'HR_IDAM', 'Terminated employee'),

-- Persona 6: External / Non-corporate Email (Corporate allowlist rejection test)
('external.contractor@gmail.com', 'External Freelancer', FALSE, 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'HR_IDAM', 'Non-corporate email test'),

-- Persona 7: Future-dated Manager (Validity window test)
('future.manager@map.co.id', 'Upcoming Regional Manager', FALSE, 'ACTIVE', DATE '2027-01-01', DATE '9999-12-31', 'HR_IDAM', 'Starts next calendar year');

-- -----------------------------------------------------------------------------
-- 3. SEED ACCESS SCOPES IN LANDING (FSD 6.14.3.2 Stage 1)
-- -----------------------------------------------------------------------------
DELETE FROM maa_digital_landing_access_scope_raw WHERE 1=1;

INSERT INTO maa_digital_landing_access_scope_raw (
    user_email,
    brand_id,
    concept_id,
    country_id,
    grant_status,
    valid_from,
    valid_to,
    source_system,
    notes
) VALUES
-- id.head: ALL brands, ALL concepts in ID
('id.head@map.co.id', 'ALL', 'ALL', 'ID', 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Full ID country portfolio'),

-- converse.buyer: CONVERSE in SPORT_STATION, ID only
('converse.buyer@map.co.id', 'CONVERSE', 'SPORT_STATION', 'ID', 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Targeted brand/concept grant'),

-- planet.analyst: ALL brands in PLANET_SPORTS, ID only
('planet.analyst@map.co.id', 'ALL', 'PLANET_SPORTS', 'ID', 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Banner concept grant'),

-- former.employee: grant remains active in portal, but user is INACTIVE in HR (safety net test)
('former.employee@map.co.id', 'CONVERSE', 'SPORT_STATION', 'ID', 'ACTIVE', DATE '2025-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Orphaned grant'),

-- external.contractor: grant active, but will fail corporate email domain check
('external.contractor@gmail.com', 'ALL', 'ALL', 'ID', 'ACTIVE', DATE '2026-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Untrusted domain grant'),

-- future.manager: grant effective in 2027
('future.manager@map.co.id', 'ALL', 'ALL', 'ID', 'ACTIVE', DATE '2027-01-01', DATE '9999-12-31', 'ACCESS_PORTAL', 'Future effective date grant');

