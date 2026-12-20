# Databricks UI Setup & Administration Guide

This guide walks through configuring the **MAP Pulse MAA Digital Commerce** Medallion Lakehouse, Data Quality (DQ) Quarantine Framework, and Unity Catalog ABAC Row-Level & Column-Level Governance directly within the **Databricks Workspace UI**.

---

## 1. Catalog & Schema Setup (Catalog Explorer)

1. Open your Databricks workspace and click **Catalog** in the left sidebar.
2. In the top-right corner, click **Create Catalog**.
   - **Catalog Name**: `map_pulse_maa_digital_prod`
   - **Type**: Standard (Unity Catalog)
   - **Storage Root Credential**: Select the governed cloud storage credential (e.g. AWS S3 / GCP GCS IAM bucket root).
   - Click **Create**.
3. Inside `map_pulse_maa_digital_prod`, click **Create Schema** to create the 8 governed medallion and governance schemas:
   - `landing` (Untransformed raw source drops; restricted to DE and Ingestion SP)
   - `bronze` (Source-aligned Delta tables with raw identifiers and contract metadata)
   - `silver` (Cleaned, conformed business keys, masked PII)
   - `gold` (Conformed dimensional model facts and dimensions; contains central `dq_rule`)
   - `gold_mart` (Aggregated BI serving layer protected by schema-level ABAC row filter)
   - `quarantine` (Defective records from Bronze/Silver/Gold with full original payload)
   - `user_management` (5-stage RLS resolution chain and ABAC filter function)
   - `governance` (Central anomaly event logs and DQ audit store)

---

## 2. Execute DDL and Seed Scripts (SQL Editor)

Navigate to **SQL Editor** in the left menu, select a **Serverless SQL Warehouse**, and run the SQL scripts in this exact sequence:

1. **`ddl/00_init_catalogs_and_schemas.sql`**: Verifies catalog and schema creation.
2. **`ddl/01_medallion_tables.sql`**: Creates Delta tables for Landing, Bronze, Silver, Gold, Gold Mart, Quarantine, `gold.dq_rule`, and `governance.dq_anomaly_event`.
3. **`ddl/02_user_management_tables.sql`**: Creates the 5-stage User Management schema (`landing_users_raw`, `landing_access_scope_raw`, `curated_users_scd2`, `curated_access_scope_scd2`, `serving_users_current`, `serving_access_scope_current`, and `serving_user_scope_access_current`).
4. **`seeds/seed_dq_rules.sql`**: Inserts governed DQ rules across Bronze, Silver, and Gold.
5. **`seeds/seed_user_management.sql`**: Inserts conformed Brand × Concept × Country scopes and test personas.
6. **`seeds/seed_sample_landing_data.sql`**: Inserts valid and defective records into `landing.oms_transaction_detail_raw`.
7. **`ddl/03_governance_tags_and_policies.sql`**:
   - Creates CLS masking functions (`fn_mask_pii_email`, `fn_mask_pii_phone`, `fn_mask_pii_freetext`).
   - Creates ABAC row filter function `fn_maa_digital_gold_mart_row_access`.
   - Creates the Schema-Level ABAC Policy `maa_digital_gold_mart_row_filter` on schema `gold_mart`.
   - Grants least-privilege permissions to Service Principals.

---

## 3. Governed Tags Setup in Catalog Explorer

The ABAC row filter binds dynamically based on **Governed Tags**. You can inspect or apply them in the UI:

### A. Tag the Gold Mart Table
1. Navigate to **Catalog** -> `map_pulse_maa_digital_prod` -> `gold_mart` -> `mart_omnichannel_sales_performance`.
2. Under the table name, click **Add Tag**.
   - **Key**: `maa_digital_security_domain`
   - **Value**: `gold_mart_rls`
   - Click **Save**.

### B. Tag the Composite Scope Column
1. On the same table page, click the **Columns** tab.
2. Locate the column `rls_scope_key`.
3. Click the tag icon next to `rls_scope_key`:
   - **Key**: `maa_digital_rls_scope`
   - **Value**: `true`
   - Click **Save**.

### C. Tag Restricted PII Columns (Silver Layer)
1. Navigate to `map_pulse_maa_digital_prod` -> `bronze` -> `codex_oms_transaction_detail_codex`.
2. Tag column `customer_email`: `tag: pii_email`.
3. Tag column `customer_phone`: `tag: pii_phone`.
4. Tag column `cancel_remark`: `tag: pii_freetext`.

---

## 4. Service Principals & Identity Setup

In **Admin Settings** -> **Identity and Access** -> **Service Principals**, create the 6 dedicated machine identities (FSD Section 6.14.3.2):

| Service Principal Name | Assigned Group | Layer Privilege |
|---|---|---|
| `corp-maa-digital-job-ingest-executor` | `ingest_executors` | Read Source Secrets; Write Landing & Bronze |
| `corp-maa-digital-job-transform-executor` | `transform_executors` | Read Bronze (unmasked); Write Silver & Gold |
| `corp-maa-digital-job-mart-executor` | `mart_executors` | Read Gold; Write Gold Mart |
| `corp-maa-digital-job-activation-executor` | `activation_executors` | Read Gold Mart; Destination credentials only |
| `corp-maa-digital-job-governance-executor` | `governance_executors` | Administer `user_management`, tags, policies |
| `corp-maa-digital-job-bi-executor` | `bi_executors` | Read Gold Mart (subject to RLS filter) |

---

## 5. Setting Up Lakeflow Pipelines (Delta Live Tables)

For automated streaming/batch ingestion with native Databricks expectation UI:

1. In Databricks, click **Delta Live Tables** (or **Pipelines**).
2. Click **Create Pipeline**.
3. Fill in the pipeline settings:
   - **Pipeline Name**: `maa_digital_medallion_pipeline`
   - **Product Edition**: Advanced (required for Expectations and Row-Level Quality)
   - **Pipeline Mode**: Triggered (or Continuous)
   - **Source Code**: Browse and add:
     - `c:/Users/User/Desktop/DBX_data_contract_local/jobs/bronze_ingestion_job.py`
     - `c:/Users/User/Desktop/DBX_data_contract_local/jobs/silver_standardization_job.py`
     - `c:/Users/User/Desktop/DBX_data_contract_local/jobs/gold_modeling_job.py`
     - `c:/Users/User/Desktop/DBX_data_contract_local/jobs/gold_mart_serving_job.py`
   - **Target Catalog**: `map_pulse_maa_digital_prod`
   - **Target Schema**: `bronze`
   - **Compute**: Select Serverless or Single Node cluster.
   - **Run As**: Set to `corp-maa-digital-job-transform-executor`.
4. Click **Create** and then click **Start** to run the pipeline.
5. In the pipeline DAG UI, observe:
   - Green tables: `codex_oms_transaction_detail_codex`, `fct_oms_order_item`, `fct_daily_sales`.
   - Expectations tab showing:
     - Records passing `business_key_not_null`
     - Records failing and routing to `quarantine.bronze_codex_oms_transaction_detail_codex`.

---

## 6. Databricks Multi-Task Workflow Job (Workflows UI)

The end-to-end Medallion & Governance Pipeline is deployed as a Multi-Task Workflow Job (`MAA_Digital_Medallion_And_Governance_Pipeline`, Job ID: `208799631448555`):

```
                        [Task 1: 00_init_schemas_and_seeds]
                                         │
                 ┌───────────────────────┴───────────────────────┐
                 ▼                                               ▼
[Task 2: 01_user_management_resolution]         [Task 3: 02_bronze_ingestion]
                 │                                               │
                 │                                               ▼
                 │                              [Task 4: 03_silver_standardization]
                 │                                               │
                 │                                               ▼
                 │                              [Task 5: 04_gold_modeling]
                 │                                               │
                 │                                               ▼
                 │                              [Task 6: 05_gold_mart_serving]
                 │                                               │
                 └───────────────────────┬───────────────────────┘
                                         ▼
                      [Task 7: 06_uat_governance_verification]
```

### Modular Tasks Breakdown:
1. **`00_init_schemas_and_seeds`**: Idempotently creates catalog, 8 schemas, Delta tables, reference dimensions, central DQ rules, and landing test drops.
2. **`01_user_management_resolution`**: 5-stage SCD2 resolution, corporate allowlist domain enforcement (`@map.co.id`, `@insignia.co.id`, `@mitra.co.id`), and deactivation safety net.
3. **`02_bronze_ingestion`**: Data Contract parsing, structural checks (`batch_not_empty`, `schema_columns_present`), row quality flags, and routing defects to `quarantine.bronze_*`.
4. **`03_silver_standardization`**: PII SHA-256 tokenization (CLS), domain extraction, enterprise types, Silver DQ rules, and routing defects to `quarantine.silver_*`.
5. **`04_gold_modeling`**: Conformed dimensional facts, calendar date keys (`yyyyMMdd`), customer surrogate keys, and governed scope columns.
6. **`05_gold_mart_serving`**: Daily aggregated BI metrics, composite `rls_scope_key` derivation, and Unity Catalog tag application (`maa_digital_security_domain = 'gold_mart_rls'`).
7. **`06_uat_governance_verification`**: Runs automated fail-closed UAT assertions across all 6 test personas and fails the task if any unauthorized rows leak.

### How to Trigger in UI:
1. Go to **Workflows** -> **Jobs** in the Databricks sidebar.
2. Click **`MAA_Digital_Medallion_And_Governance_Pipeline`**.
3. Click **Run now**.
4. In the run graph, click on any individual task to view its live notebook output, intermediate dataframes, and validation logs!

---

## 7. Testing & UAT Verification in Databricks SQL

Open **SQL Editor** to test the implementation across test personas using SQL user impersonation:

### Test 1: Superuser Query
```sql
-- Superuser sees full population across all brands and concepts
EXECUTE AS USER 'admin.user@map.co.id';

SELECT
    brand_code,
    concept_code,
    country_code,
    rls_scope_key,
    total_orders,
    net_sales_amount
FROM map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance;

-- Expected: 100% of rows visible (CONVERSE, ADIDAS across SPORT_STATION and PLANET_SPORTS)
```

### Test 2: Specific Brand Buyer Query
```sql
-- Converse buyer in Sports Station Indonesia
EXECUTE AS USER 'converse.buyer@map.co.id';

SELECT
    brand_code,
    concept_code,
    country_code,
    rls_scope_key,
    total_orders,
    net_sales_amount
FROM map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance;

-- Expected: ONLY rows matching 'CONVERSE|SPORT_STATION|ID' are returned.
-- Adidas and Planet Sports rows are completely invisible.
```

### Test 3: Offboarding Safety Net (Inactive User)
```sql
-- Terminated employee whose grant remained in portal
EXECUTE AS USER 'former.employee@map.co.id';

SELECT *
FROM map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance;

-- Expected: 0 rows returned (Empty result set, Fail-Closed).
```

### Test 4: Disallowed Corporate Domain
```sql
-- Non-corporate email user (gmail.com)
EXECUTE AS USER 'external.contractor@gmail.com';

SELECT *
FROM map_pulse_maa_digital_prod.gold_mart.mart_omnichannel_sales_performance;

-- Expected: 0 rows returned (Empty result set, Fail-Closed).
```

### Test 5: Inspecting Quarantine & Anomaly Events
```sql
-- Reset impersonation to admin
REVERT;

-- 1. Inspect Bronze Quarantine Envelope
SELECT
    quarantine_id,
    source_layer,
    source_table,
    failed_rules,
    anomaly_reason,
    order_code,
    create_time
FROM map_pulse_maa_digital_prod.quarantine.bronze_codex_oms_transaction_detail_codex;

-- 2. Inspect Central Anomaly Events
SELECT
    anomaly_id,
    layer,
    object_name,
    rule_id,
    severity,
    disposition,
    detected_at
FROM map_pulse_maa_digital_prod.governance.dq_anomaly_event;
```

